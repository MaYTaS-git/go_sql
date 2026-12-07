package cluster

import (
	"net"
	"strings"
	"sync"
	"sync/atomic"
	"time"
)

// RWProxy routes read-only SELECT queries across healthy read replicas while sending writes and transactions to Primary.
type RWProxy struct {
	listenAddr  string
	primaryAddr string
	replicas    []string
	healthy     []atomic.Bool
	rr          atomic.Uint64
	stickyMs    atomic.Int64

	listener net.Listener
	mu       sync.Mutex
	conns    map[net.Conn]struct{}
	stopCh   chan struct{}
	closed   bool

	// Telemetry counters for observability and verification.
	ReplicaReads    atomic.Uint64
	PrimaryQueries  atomic.Uint64
	ReplicaFallback atomic.Uint64
	lastDDLNs       atomic.Int64
}

// NewRWProxy creates a PostgreSQL wire read/write split proxy in front of a primary and zero or more replicas.
func NewRWProxy(listenAddr, primaryAddr string, replicaAddrs []string) *RWProxy {
	p := &RWProxy{
		listenAddr:  listenAddr,
		primaryAddr: primaryAddr,
		replicas:    append([]string(nil), replicaAddrs...),
		healthy:     make([]atomic.Bool, len(replicaAddrs)),
		conns:       make(map[net.Conn]struct{}),
		stopCh:      make(chan struct{}),
	}
	for i := range p.healthy {
		p.healthy[i].Store(true)
	}
	return p
}

// SetStickyWriteWindow configures how long (in milliseconds) reads stick to Primary after a client write (0 disables).
func (p *RWProxy) SetStickyWriteWindow(ms int64) {
	p.stickyMs.Store(ms)
}

// Start begins accepting PostgreSQL client connections and monitoring replica health.
func (p *RWProxy) Start() error {
	ln, err := net.Listen("tcp", p.listenAddr)
	if err != nil {
		return err
	}
	p.mu.Lock()
	p.listener = ln
	p.mu.Unlock()

	p.probeReplicasOnce()
	go p.healthLoop()
	go p.acceptLoop(ln)
	return nil
}

// Addr returns the proxy's listening address.
func (p *RWProxy) Addr() string {
	p.mu.Lock()
	defer p.mu.Unlock()
	if p.listener != nil {
		return p.listener.Addr().String()
	}
	return p.listenAddr
}

// Stop shuts down the read/write split proxy and closes active client connections.
func (p *RWProxy) Stop() error {
	p.mu.Lock()
	if p.closed {
		p.mu.Unlock()
		return nil
	}
	p.closed = true
	close(p.stopCh)
	ln := p.listener
	for c := range p.conns {
		_ = c.Close()
	}
	clear(p.conns)
	p.mu.Unlock()
	if ln != nil {
		return ln.Close()
	}
	return nil
}

func (p *RWProxy) acceptLoop(ln net.Listener) {
	for {
		c, err := ln.Accept()
		if err != nil {
			p.mu.Lock()
			closed := p.closed
			p.mu.Unlock()
			if closed {
				return
			}
			continue
		}
		p.mu.Lock()
		if p.closed {
			p.mu.Unlock()
			_ = c.Close()
			return
		}
		p.conns[c] = struct{}{}
		p.mu.Unlock()
		go p.serveClient(c)
	}
}

func (p *RWProxy) healthLoop() {
	t := time.NewTicker(500 * time.Millisecond)
	defer t.Stop()
	for {
		select {
		case <-p.stopCh:
			return
		case <-t.C:
			p.probeReplicasOnce()
		}
	}
}

func (p *RWProxy) probeReplicasOnce() {
	for i, addr := range p.replicas {
		c, err := net.DialTimeout("tcp", addr, 300*time.Millisecond)
		if err == nil {
			_ = c.Close()
			p.healthy[i].Store(true)
		} else {
			p.healthy[i].Store(false)
		}
	}
}

func (p *RWProxy) pickReplica() (int, string) {
	n := len(p.replicas)
	if n == 0 {
		return -1, ""
	}
	start := int(p.rr.Add(1) - 1)
	for off := 0; off < n; off++ {
		idx := (start + off) % n
		if p.healthy[idx].Load() {
			return idx, p.replicas[idx]
		}
	}
	return -1, ""
}

func isDDLSQL(sql string) bool {
	tok := strings.ToUpper(firstSQLToken(trimLeadingComments(sql)))
	return tok == "CREATE" || tok == "ALTER" || tok == "DROP" || tok == "TRUNCATE"
}

func isReadOnlySelectSQL(sql string) bool {
	s := trimLeadingComments(sql)
	if s == "" {
		return false
	}
	first := firstSQLToken(s)
	if !strings.EqualFold(first, "SELECT") && !strings.EqualFold(first, "WITH") {
		return false
	}
	// Reject multi-statement batches and SELECT ... FOR UPDATE / mutating DML inside CTEs.
	inSingle := false
	hasStmtSemi := false
	for i := 0; i < len(s); i++ {
		ch := s[i]
		if ch == '\'' {
			inSingle = !inSingle
			continue
		}
		if inSingle {
			continue
		}
		if ch == ';' {
			if strings.TrimSpace(s[i+1:]) != "" {
				return false
			}
			hasStmtSemi = true
			break
		}
	}
	_ = hasStmtSemi
	upper := strings.ToUpper(s)
	for _, kw := range []string{"INSERT", "UPDATE", "DELETE", "CREATE", "DROP", "ALTER", "TRUNCATE", "COPY", "FOR "} {
		if containsWordOutsideQuotes(upper, kw) {
			return false
		}
	}
	return true
}

func trimLeadingComments(s string) string {
	for {
		s = strings.TrimSpace(s)
		if strings.HasPrefix(s, "--") {
			if nl := strings.IndexByte(s, '\n'); nl >= 0 {
				s = s[nl+1:]
				continue
			}
			return ""
		}
		if strings.HasPrefix(s, "/*") {
			if end := strings.Index(s[2:], "*/"); end >= 0 {
				s = s[2+end+2:]
				continue
			}
			return ""
		}
		return s
	}
}

func firstSQLToken(s string) string {
	i := 0
	for i < len(s) && ((s[i] >= 'a' && s[i] <= 'z') || (s[i] >= 'A' && s[i] <= 'Z') || s[i] == '_') {
		i++
	}
	return s[:i]
}

func containsWordOutsideQuotes(upper, kw string) bool {
	inSingle := false
	for i := 0; i <= len(upper)-len(kw); i++ {
		if upper[i] == '\'' {
			inSingle = !inSingle
			continue
		}
		if inSingle {
			continue
		}
		if strings.HasPrefix(upper[i:], kw) {
			leftOK := i == 0 || !isIdentChar(upper[i-1])
			rightIdx := i + len(kw)
			rightOK := kw[len(kw)-1] == ' ' || rightIdx >= len(upper) || !isIdentChar(upper[rightIdx])
			if leftOK && rightOK {
				return true
			}
		}
	}
	return false
}

func isIdentChar(b byte) bool {
	return (b >= 'A' && b <= 'Z') || (b >= '0' && b <= '9') || b == '_'
}
