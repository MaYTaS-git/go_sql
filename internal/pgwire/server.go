package pgwire

import (
	"context"
	"crypto/tls"
	"fmt"
	"io"
	"net"
	"os"
	"strconv"
	"strings"
	"sync"
	"sync/atomic"
	"time"

	"gosql/internal/catalog"
	"gosql/internal/cluster"
	"gosql/internal/config"
	"gosql/internal/storage"
)

type cancelTarget struct {
	secret int32
	cancel context.CancelFunc
}

// Server coordinates the pgwire TCP listener and client connections.
type Server struct {
	cfg      *config.Config
	catalog  *catalog.Catalog
	engine   *storage.Engine
	clock    *storage.Clock
	tlsCfg   *tls.Config
	listener net.Listener
	conns    map[net.Conn]struct{}
	cancels  map[int32]cancelTarget
	nextPID  atomic.Int32
	coord    *cluster.Coordinator
	mu       sync.Mutex
	cancelMu sync.Mutex
	closed   bool
}

// NewServer initializes a new pgwire server instance.
func NewServer(cfg *config.Config, cat *catalog.Catalog, engine *storage.Engine, clock *storage.Clock) *Server {
	s := &Server{
		cfg:     cfg,
		catalog: cat,
		engine:  engine,
		clock:   clock,
		conns:   make(map[net.Conn]struct{}),
		cancels: make(map[int32]cancelTarget),
	}
	s.nextPID.Store(1000)
	if cfg != nil && cfg.TLSEnabled && cfg.TLSCertFile != "" && cfg.TLSKeyFile != "" {
		if cert, err := tls.LoadX509KeyPair(cfg.TLSCertFile, cfg.TLSKeyFile); err == nil {
			s.tlsCfg = &tls.Config{Certificates: []tls.Certificate{cert}, MinVersion: tls.VersionTLS12}
		}
	}
	return s
}

func (s *Server) registerSessionCancel(pid, secret int32, cancel context.CancelFunc) {
	s.cancelMu.Lock()
	s.cancels[pid] = cancelTarget{secret: secret, cancel: cancel}
	s.cancelMu.Unlock()
}

func (s *Server) unregisterSessionCancel(pid int32) {
	s.cancelMu.Lock()
	delete(s.cancels, pid)
	s.cancelMu.Unlock()
}

func (s *Server) triggerCancel(pid, secret int32) {
	s.cancelMu.Lock()
	tgt, ok := s.cancels[pid]
	s.cancelMu.Unlock()
	if ok && tgt.secret == secret && tgt.cancel != nil {
		tgt.cancel()
	}
}

// Start begins accepting PostgreSQL client connections (TCP or unix:// socket).
func (s *Server) Start() error {
	var listener net.Listener
	var err error
	if strings.HasPrefix(s.cfg.Host, "unix://") {
		sockPath := strings.TrimPrefix(s.cfg.Host, "unix://")
		_ = os.Remove(sockPath)
		listener, err = net.Listen("unix", sockPath)
		if err != nil {
			return fmt.Errorf("failed to listen on unix socket %s: %w", sockPath, err)
		}
	} else {
		addr := net.JoinHostPort(s.cfg.Host, strconv.Itoa(s.cfg.Port))
		listener, err = net.Listen("tcp", addr)
		if err != nil {
			return fmt.Errorf("failed to listen on %s: %w", addr, err)
		}
	}

	s.mu.Lock()
	s.listener = listener
	s.mu.Unlock()

	go s.acceptLoop()
	return nil
}

func (s *Server) acceptLoop() {
	for {
		conn, err := s.listener.Accept()
		if err != nil {
			s.mu.Lock()
			closed := s.closed
			s.mu.Unlock()
			if closed {
				return
			}
			continue
		}

		s.mu.Lock()
		maxConns := 1000
		if s.cfg != nil && s.cfg.MaxConnections > 0 {
			maxConns = s.cfg.MaxConnections
		}
		if len(s.conns) >= maxConns {
			s.mu.Unlock()
			go rejectMaxConnections(conn)
			continue
		}
		s.conns[conn] = struct{}{}
		s.mu.Unlock()

		if tc, ok := conn.(*net.TCPConn); ok {
			_ = tc.SetNoDelay(true)
			_ = tc.SetReadBuffer(64 * 1024)
			_ = tc.SetWriteBuffer(64 * 1024)
		}

		go func(c net.Conn) {
			defer func() {
				s.mu.Lock()
				delete(s.conns, c)
				s.mu.Unlock()
			}()
			handleConnectionWithServer(c, s)
		}(conn)
	}
}

// Stop gracefully shuts down the pgwire server and closes active connections.
func (s *Server) Stop() error {
	s.mu.Lock()
	if s.closed {
		s.mu.Unlock()
		return nil
	}
	s.closed = true

	var err error
	if s.listener != nil {
		err = s.listener.Close()
	}
	for c := range s.conns {
		_ = c.Close()
	}
	s.conns = make(map[net.Conn]struct{})
	s.mu.Unlock()
	return err
}

// Addr returns the server's network listener address.
func (s *Server) Addr() net.Addr {
	s.mu.Lock()
	defer s.mu.Unlock()
	if s.listener != nil {
		return s.listener.Addr()
	}
	return nil
}

func rejectMaxConnections(conn net.Conn) {
	defer conn.Close()
	_ = conn.SetDeadline(time.Now().Add(2 * time.Second))
	var hdr [8]byte
	if _, err := io.ReadFull(conn, hdr[:]); err == nil {
		if int(hdr[4])<<24|int(hdr[5])<<16|int(hdr[6])<<8|int(hdr[7]) == MsgSSLRequest {
			_, _ = conn.Write([]byte{'N'})
		}
	}
	_ = WriteErrorResponse(conn, "FATAL", "53300", "sorry, too many clients already")
}
