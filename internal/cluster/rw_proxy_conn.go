package cluster

import (
	"bufio"
	"bytes"
	"encoding/binary"
	"net"
	"strings"
	"time"
)

type proxySession struct {
	proxy         *RWProxy
	client        net.Conn
	clientBR      *bufio.Reader
	startupRaw    []byte
	primary       *proxyBackend
	replica       *proxyBackend
	inTxn         bool
	lastWriteNs   int64
	stmtReadOnly  map[string]bool
	dualStmtRaw   map[string][]byte
	stmtOnPrimary map[string]bool
	stmtOnReplica map[string]bool
	portalRO      map[string]bool
	pipe          []byte
	pipeRO        bool
	pipeHasOp     bool
	pipeBindStmts []string
	pipeParseRO   []string
}

func (p *RWProxy) serveClient(client net.Conn) {
	defer func() {
		p.mu.Lock()
		delete(p.conns, client)
		p.mu.Unlock()
		_ = client.Close()
	}()

	br := bufio.NewReaderSize(client, 64*1024)
	startupRaw, ok := readClientStartup(client, br)
	if !ok {
		return
	}

	pri, err := dialPGBackend(p.primaryAddr, -1, startupRaw, client)
	if err != nil {
		return
	}
	defer pri.close()

	ps := &proxySession{
		proxy:         p,
		client:        client,
		clientBR:      br,
		startupRaw:    startupRaw,
		primary:       pri,
		stmtReadOnly:  make(map[string]bool, 16),
		dualStmtRaw:   make(map[string][]byte, 16),
		stmtOnPrimary: make(map[string]bool, 16),
		stmtOnReplica: make(map[string]bool, 16),
		portalRO:      make(map[string]bool, 8),
		pipeRO:        true,
	}
	ps.ensureReplica()
	defer func() {
		if ps.replica != nil {
			ps.replica.close()
		}
	}()

	for {
		pkt, mtype, payload, err := readPGPacket(br)
		if err != nil {
			return
		}
		if mtype == 'X' {
			_, _ = ps.primary.conn.Write(pkt)
			if ps.replica != nil {
				_, _ = ps.replica.conn.Write(pkt)
			}
			return
		}
		if mtype == 'Q' {
			sql := strings.TrimSpace(string(bytes.TrimRight(payload, "\x00")))
			if !ps.handleSimpleQuery(pkt, sql) {
				return
			}
			continue
		}
		if !ps.handleExtendedFrame(pkt, mtype, payload) {
			return
		}
	}
}

func (ps *proxySession) handleSimpleQuery(pkt []byte, sql string) bool {
	canReplica := !ps.inTxn && isReadOnlySelectSQL(sql) && ps.stickyReady()
	if canReplica && ps.ensureReplica() {
		frames, status, err := ps.replica.execUntilReady(pkt)
		if err == nil && !isReplicaSchemaLagError(frames) {
			ps.proxy.ReplicaReads.Add(1)
			ps.inTxn = status != 'I'
			return writeAll(ps.client, frames)
		}
		if err != nil {
			ps.dropReplica()
		}
		ps.proxy.ReplicaFallback.Add(1)
	}
	frames, status, err := ps.primary.execUntilReadyStream(pkt, ps.client, ps.clientBR)
	if err != nil {
		return false
	}
	ps.proxy.PrimaryQueries.Add(1)
	ps.inTxn = status != 'I'
	if !isReadOnlySelectSQL(sql) {
		now := time.Now().UnixNano()
		ps.lastWriteNs = now
		if isDDLSQL(sql) {
			ps.proxy.lastDDLNs.Store(now)
		}
	}
	return writeAll(ps.client, frames)
}

func (ps *proxySession) handleExtendedFrame(pkt []byte, mtype byte, payload []byte) bool {
	ps.inspectExtOp(pkt, mtype, payload)
	ps.pipe = append(ps.pipe, pkt...)
	if mtype != 'S' {
		if mtype == 'H' {
			ps.pipeRO = false
		}
		return true
	}

	defer func() {
		ps.pipe = ps.pipe[:0]
		ps.pipeRO = true
		ps.pipeHasOp = false
		ps.pipeBindStmts = ps.pipeBindStmts[:0]
		ps.pipeParseRO = ps.pipeParseRO[:0]
	}()

	canReplica := ps.pipeHasOp && ps.pipeRO && !ps.inTxn && ps.stickyReady()
	if canReplica && ps.ensureReplica() {
		if ps.ensureNamedPrepared(ps.replica, ps.stmtOnReplica) {
			frames, status, err := ps.replica.execUntilReady(ps.pipe)
			if err == nil && !isReplicaSchemaLagError(frames) {
				for _, sName := range ps.pipeParseRO {
					ps.stmtOnReplica[sName] = true
				}
				ps.proxy.ReplicaReads.Add(1)
				ps.inTxn = status != 'I'
				return writeAll(ps.client, frames)
			}
			if err != nil {
				ps.dropReplica()
			}
			ps.proxy.ReplicaFallback.Add(1)
		} else {
			ps.dropReplica()
			ps.proxy.ReplicaFallback.Add(1)
		}
	}
	if !ps.ensureNamedPrepared(ps.primary, ps.stmtOnPrimary) {
		return false
	}
	frames, status, err := ps.primary.execUntilReadyStream(ps.pipe, ps.client, ps.clientBR)
	if err != nil {
		return false
	}
	for _, sName := range ps.pipeParseRO {
		ps.stmtOnPrimary[sName] = true
	}
	ps.proxy.PrimaryQueries.Add(1)
	ps.inTxn = status != 'I'
	if !ps.pipeRO {
		ps.lastWriteNs = time.Now().UnixNano()
	}
	return writeAll(ps.client, frames)
}

func (ps *proxySession) ensureNamedPrepared(be *proxyBackend, preparedMap map[string]bool) bool {
	var sync [5]byte
	sync[0] = 'S'
	binary.BigEndian.PutUint32(sync[1:5], 4)
	for _, sName := range ps.pipeBindStmts {
		if sName == "" || preparedMap[sName] {
			continue
		}
		raw := ps.dualStmtRaw[sName]
		if len(raw) == 0 {
			continue
		}
		req := make([]byte, 0, len(raw)+5)
		req = append(req, raw...)
		req = append(req, sync[:]...)
		if _, _, err := be.execUntilReady(req); err != nil {
			return false
		}
		preparedMap[sName] = true
	}
	return true
}

func (ps *proxySession) inspectExtOp(pkt []byte, mtype byte, payload []byte) {
	switch mtype {
	case 'P':
		ps.pipeHasOp = true
		sName, q, ok := readTwoCStrings(payload)
		ro := ok && isReadOnlySelectSQL(q)
		ps.stmtReadOnly[sName] = ro
		if !ro {
			ps.pipeRO = false
		} else if sName != "" {
			ps.dualStmtRaw[sName] = append([]byte(nil), pkt...)
			ps.pipeParseRO = append(ps.pipeParseRO, sName)
		}
	case 'B':
		ps.pipeHasOp = true
		pName, sName, _ := readTwoCStrings(payload)
		ro := ps.stmtReadOnly[sName]
		ps.portalRO[pName] = ro
		if !ro {
			ps.pipeRO = false
		}
		if sName != "" {
			ps.pipeBindStmts = append(ps.pipeBindStmts, sName)
		}
	case 'E':
		ps.pipeHasOp = true
		idx := bytes.IndexByte(payload, 0)
		if idx >= 0 && !ps.portalRO[string(payload[:idx])] {
			ps.pipeRO = false
		}
	case 'C':
		if len(payload) >= 2 && payload[0] == 'S' {
			if idx := bytes.IndexByte(payload[1:], 0); idx >= 0 {
				name := string(payload[1 : 1+idx])
				delete(ps.stmtReadOnly, name)
				delete(ps.dualStmtRaw, name)
				delete(ps.stmtOnPrimary, name)
				delete(ps.stmtOnReplica, name)
			}
		}
	}
}

func (ps *proxySession) stickyReady() bool {
	win := ps.proxy.stickyMs.Load()
	if win <= 0 {
		return true
	}
	now := time.Now().UnixNano()
	if ps.lastWriteNs > 0 && now-ps.lastWriteNs < win*int64(time.Millisecond) {
		return false
	}
	ddlNs := ps.proxy.lastDDLNs.Load()
	return ddlNs == 0 || now-ddlNs >= win*int64(time.Millisecond)
}

func (ps *proxySession) ensureReplica() bool {
	if ps.replica != nil && !ps.replica.failed {
		return true
	}
	idx, addr := ps.proxy.pickReplica()
	if addr == "" {
		return false
	}
	r, err := dialPGBackend(addr, idx, ps.startupRaw, nil)
	if err != nil {
		ps.proxy.healthy[idx].Store(false)
		return false
	}
	ps.replica = r
	clear(ps.stmtOnReplica)
	return true
}

func (ps *proxySession) dropReplica() {
	if ps.replica != nil {
		if ps.replica.idx >= 0 {
			ps.proxy.healthy[ps.replica.idx].Store(false)
		}
		ps.replica.close()
		ps.replica = nil
		clear(ps.stmtOnReplica)
	}
}
