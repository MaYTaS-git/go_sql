package pgwire

import (
	"fmt"
	"net"
	"sync"

	"gosql/internal/catalog"
	"gosql/internal/config"
	"gosql/internal/storage"
)

// Server coordinates the pgwire TCP listener and client connections.
type Server struct {
	cfg      *config.Config
	catalog  *catalog.Catalog
	engine   *storage.Engine
	clock    *storage.Clock
	listener net.Listener
	conns    map[net.Conn]struct{}
	mu       sync.Mutex
	closed   bool
}

// NewServer initializes a new pgwire server instance.
func NewServer(cfg *config.Config, cat *catalog.Catalog, engine *storage.Engine, clock *storage.Clock) *Server {
	return &Server{
		cfg:     cfg,
		catalog: cat,
		engine:  engine,
		clock:   clock,
		conns:   make(map[net.Conn]struct{}),
	}
}

// Start begins accepting PostgreSQL client connections.
func (s *Server) Start() error {
	addr := fmt.Sprintf("%s:%d", s.cfg.Host, s.cfg.Port)
	listener, err := net.Listen("tcp", addr)
	if err != nil {
		return fmt.Errorf("failed to listen on %s: %w", addr, err)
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
		if len(s.conns) >= s.cfg.MaxConnections {
			s.mu.Unlock()
			_ = conn.Close()
			continue
		}
		s.conns[conn] = struct{}{}
		s.mu.Unlock()

		go func(c net.Conn) {
			defer func() {
				s.mu.Lock()
				delete(s.conns, c)
				s.mu.Unlock()
			}()
			HandleConnection(c, s.catalog, s.engine, s.clock, s.cfg)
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
