package cluster

import (
	"bufio"
	"encoding/binary"
	"fmt"
	"io"
	"net"
	"sync"
	"time"

	"gosql/internal/storage"
)

// ShardServer listens for cluster coordinator RPC requests and drives local SQL and 2PC execution.
type ShardServer struct {
	addr     string
	backend  ShardBackend
	clock    *storage.Clock
	listener net.Listener
	mu       sync.Mutex
	conns    map[net.Conn]struct{}
	closed   bool
}

// NewShardServer initializes a shard node RPC server over TCP and enables HLC mode on clock.
func NewShardServer(addr string, backend ShardBackend, clock *storage.Clock) *ShardServer {
	if clock != nil {
		clock.EnableHLC()
	}
	return &ShardServer{
		addr:    addr,
		backend: backend,
		clock:   clock,
		conns:   make(map[net.Conn]struct{}),
	}
}

// Start begins accepting coordinator RPC connections.
func (s *ShardServer) Start() error {
	ln, err := net.Listen("tcp", s.addr)
	if err != nil {
		return fmt.Errorf("shard listen %s: %w", s.addr, err)
	}
	s.mu.Lock()
	s.listener = ln
	s.mu.Unlock()
	go func() {
		for {
			c, err := ln.Accept()
			if err != nil {
				s.mu.Lock()
				closed := s.closed
				s.mu.Unlock()
				if closed {
					return
				}
				continue
			}
			go s.serveConn(c)
		}
	}()
	return nil
}

// Addr returns the shard server listening address.
func (s *ShardServer) Addr() string {
	s.mu.Lock()
	defer s.mu.Unlock()
	if s.listener != nil {
		return s.listener.Addr().String()
	}
	return s.addr
}

// Stop closes the shard RPC listener and active connections.
func (s *ShardServer) Stop() error {
	s.mu.Lock()
	if s.closed {
		s.mu.Unlock()
		return nil
	}
	s.closed = true
	ln := s.listener
	for c := range s.conns {
		_ = c.Close()
	}
	clear(s.conns)
	s.mu.Unlock()
	if ln != nil {
		return ln.Close()
	}
	return nil
}

func (s *ShardServer) serveConn(conn net.Conn) {
	if tc, ok := conn.(*net.TCPConn); ok {
		_ = tc.SetNoDelay(true)
	}
	s.mu.Lock()
	if s.closed {
		s.mu.Unlock()
		_ = conn.Close()
		return
	}
	s.conns[conn] = struct{}{}
	s.mu.Unlock()
	defer func() {
		s.mu.Lock()
		delete(s.conns, conn)
		s.mu.Unlock()
		_ = conn.Close()
	}()

	var magic [4]byte
	if _, err := io.ReadFull(conn, magic[:]); err != nil || string(magic[:]) != shardRPCMagic {
		return
	}
	br := bufio.NewReaderSize(conn, 64*1024)
	bw := bufio.NewWriterSize(conn, 64*1024)
	respBuf := make([]byte, 0, 512)

	for {
		op, reqHLC, payload, err := readRPCFrame(br)
		if err != nil {
			return
		}
		if s.clock != nil && reqHLC > 0 {
			s.clock.ObserveHLC(reqHLC)
		}
		res := s.dispatchRPC(op, reqHLC, payload)
		if s.clock != nil {
			res.HLC = s.clock.Now()
		}
		respBuf = encodeShardResultInto(respBuf[:0], res)
		if err := writeRPCFrame(bw, op, res.HLC, respBuf); err != nil {
			return
		}
		if err := bw.Flush(); err != nil {
			return
		}
	}
}

func (s *ShardServer) dispatchRPC(op uint8, reqHLC uint64, pay []byte) ShardResult {
	pos := 0
	switch op {
	case shardOpExecSQL:
		db, ok1 := readLPString(pay, &pos)
		sqlStr, ok2 := readLPString(pay, &pos)
		if !ok1 || !ok2 {
			return ShardResult{ErrStr: "malformed ExecSQL payload", SQLState: "08P01"}
		}
		res, err := s.backend.ExecuteSQL(db, sqlStr, reqHLC)
		if err != nil && res.ErrStr == "" {
			res.ErrStr = err.Error()
		}
		return res
	case shardOpPrepare2P:
		txnID, ok1 := readLPString(pay, &pos)
		db, ok2 := readLPString(pay, &pos)
		if !ok1 || !ok2 || pos+4 > len(pay) {
			return ShardResult{ErrStr: "malformed Prepare2PC payload", SQLState: "08P01"}
		}
		cnt := int(binary.BigEndian.Uint32(pay[pos : pos+4]))
		pos += 4
		stmts := make([]string, cnt)
		for i := 0; i < cnt; i++ {
			st, ok := readLPString(pay, &pos)
			if !ok {
				return ShardResult{ErrStr: "truncated Prepare2PC stmt", SQLState: "08P01"}
			}
			stmts[i] = st
		}
		prepHLC, err := s.backend.PrepareSQL(txnID, db, stmts, reqHLC)
		if err != nil {
			return ShardResult{ErrStr: err.Error(), SQLState: classifyErrState(err)}
		}
		return ShardResult{Tag: "PREPARED", HLC: prepHLC}
	case shardOpCommit2PC:
		txnID, ok := readLPString(pay, &pos)
		if !ok {
			return ShardResult{ErrStr: "malformed Commit2PC", SQLState: "08P01"}
		}
		if err := s.backend.Commit2PC(txnID, reqHLC); err != nil {
			return ShardResult{ErrStr: err.Error(), SQLState: "XX000"}
		}
		return ShardResult{Tag: "COMMIT"}
	case shardOpAbort2PC:
		txnID, ok := readLPString(pay, &pos)
		if !ok {
			return ShardResult{ErrStr: "malformed Abort2PC", SQLState: "08P01"}
		}
		if err := s.backend.Abort2PC(txnID); err != nil {
			return ShardResult{ErrStr: err.Error(), SQLState: "XX000"}
		}
		return ShardResult{Tag: "ROLLBACK"}
	case shardOpSyncCat:
		if err := s.backend.ApplyCatalogBytes(pay); err != nil {
			return ShardResult{ErrStr: err.Error(), SQLState: "XX000"}
		}
		return ShardResult{Tag: "SYNCED"}
	case shardOpGetCat:
		data, err := s.backend.GetCatalogBytes()
		if err != nil {
			return ShardResult{ErrStr: err.Error(), SQLState: "XX000"}
		}
		return ShardResult{Rows: [][]any{{data}}, Tag: "CAT"}
	default:
		return ShardResult{ErrStr: "unknown shard RPC op", SQLState: "0A000"}
	}
}

type pooledShardConn struct {
	conn net.Conn
	br   *bufio.Reader
	bw   *bufio.Writer
}

type shardConnPool struct {
	mu    sync.RWMutex
	pools map[string]chan *pooledShardConn
}

func newShardConnPool() *shardConnPool {
	return &shardConnPool{pools: make(map[string]chan *pooledShardConn)}
}

func (p *shardConnPool) getPool(addr string) chan *pooledShardConn {
	p.mu.RLock()
	ch := p.pools[addr]
	p.mu.RUnlock()
	if ch != nil {
		return ch
	}
	p.mu.Lock()
	ch = p.pools[addr]
	if ch == nil {
		ch = make(chan *pooledShardConn, 16)
		p.pools[addr] = ch
	}
	p.mu.Unlock()
	return ch
}

func (p *shardConnPool) call(addr string, op uint8, hlc uint64, payload []byte) (ShardResult, error) {
	ch := p.getPool(addr)
	for attempt := 0; attempt < 2; attempt++ {
		var pc *pooledShardConn
		select {
		case pc = <-ch:
		default:
			conn, err := net.DialTimeout("tcp", addr, 2*time.Second)
			if err != nil {
				return ShardResult{}, err
			}
			if tc, ok := conn.(*net.TCPConn); ok {
				_ = tc.SetNoDelay(true)
			}
			if _, err := conn.Write([]byte(shardRPCMagic)); err != nil {
				_ = conn.Close()
				return ShardResult{}, err
			}
			pc = &pooledShardConn{conn: conn, br: bufio.NewReaderSize(conn, 64*1024), bw: bufio.NewWriterSize(conn, 64*1024)}
		}
		_ = pc.conn.SetDeadline(time.Now().Add(30 * time.Second))
		if err := writeRPCFrame(pc.bw, op, hlc, payload); err != nil || pc.bw.Flush() != nil {
			_ = pc.conn.Close()
			continue
		}
		_, respHLC, respPay, err := readRPCFrame(pc.br)
		if err != nil {
			_ = pc.conn.Close()
			continue
		}
		_ = pc.conn.SetDeadline(time.Time{})
		select {
		case ch <- pc:
		default:
			_ = pc.conn.Close()
		}
		return decodeShardResult(respPay, respHLC)
	}
	return ShardResult{}, fmt.Errorf("shard RPC %s failed after retry", addr)
}

func (p *shardConnPool) closeAll() {
	p.mu.Lock()
	for _, ch := range p.pools {
		close(ch)
		for pc := range ch {
			_ = pc.conn.Close()
		}
	}
	clear(p.pools)
	p.mu.Unlock()
}
