package cluster

import (
	"bufio"
	"encoding/binary"
	"fmt"
	"net"
	"sync"
	"sync/atomic"
	"time"

	"gosql/internal/storage"
)

const (
	replMagic          = "GSR2"
	replFrameCDC       = byte(0)
	replFrameSnapBegin = byte(1)
	replFrameSnapKV    = byte(2)
	replFrameSnapEnd   = byte(3)
)

// ReplicationServer streams durable WAL CDC entries and snapshots from a primary engine over TCP.
type ReplicationServer struct {
	addr     string
	engine   *storage.Engine
	listener net.Listener
	mu       sync.Mutex
	conns    map[net.Conn]struct{}
	stopCh   chan struct{}
	closed   bool
}

// NewReplicationServer initializes a binary WAL replication stream listener.
func NewReplicationServer(addr string, engine *storage.Engine) *ReplicationServer {
	engine.EnableCDC(65536)
	return &ReplicationServer{
		addr:   addr,
		engine: engine,
		conns:  make(map[net.Conn]struct{}),
		stopCh: make(chan struct{}),
	}
}

// Start begins listening for follower replica streams.
func (s *ReplicationServer) Start() error {
	ln, err := net.Listen("tcp", s.addr)
	if err != nil {
		return fmt.Errorf("replication listen %s: %w", s.addr, err)
	}
	s.mu.Lock()
	s.listener = ln
	s.mu.Unlock()

	go func() {
		for {
			conn, err := ln.Accept()
			if err != nil {
				s.mu.Lock()
				closed := s.closed
				s.mu.Unlock()
				if closed {
					return
				}
				continue
			}
			go s.serveReplica(conn)
		}
	}()
	return nil
}

// Addr returns the listening TCP address.
func (s *ReplicationServer) Addr() string {
	s.mu.Lock()
	defer s.mu.Unlock()
	if s.listener != nil {
		return s.listener.Addr().String()
	}
	return s.addr
}

// Stop shuts down the replication server and closes active follower sockets.
func (s *ReplicationServer) Stop() error {
	s.mu.Lock()
	if s.closed {
		s.mu.Unlock()
		return nil
	}
	s.closed = true
	close(s.stopCh)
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

// ReplicaFollower connects to a primary ReplicationServer and atomically replays WAL/snapshots locally.
type ReplicaFollower struct {
	leaderAddr string
	engine     *storage.Engine
	clock      *storage.Clock
	stopCh     chan struct{}
	doneCh     chan struct{}
	mu         sync.Mutex
	activeConn net.Conn
	lastSeq    atomic.Uint64
	synced     atomic.Bool
}

// StartReplicaFollower spawns a background WAL consumer applying primary commits into engine.
func StartReplicaFollower(leaderAddr string, engine *storage.Engine, clock *storage.Clock) *ReplicaFollower {
	engine.SetReadOnlyReplica(true)
	rf := &ReplicaFollower{
		leaderAddr: leaderAddr,
		engine:     engine,
		clock:      clock,
		stopCh:     make(chan struct{}),
		doneCh:     make(chan struct{}),
	}
	rf.lastSeq.Store(engine.ReplicaAppliedSeq())
	go rf.run()
	return rf
}

// LastAppliedSeq returns the highest replication sequence durably persisted by this follower.
func (rf *ReplicaFollower) LastAppliedSeq() uint64 {
	return rf.lastSeq.Load()
}

// Stop stops the background replica stream and closes any active socket cleanly.
func (rf *ReplicaFollower) Stop() {
	rf.mu.Lock()
	select {
	case <-rf.stopCh:
	default:
		close(rf.stopCh)
	}
	c := rf.activeConn
	rf.mu.Unlock()
	if c != nil {
		_ = c.Close()
	}
	<-rf.doneCh
}

func (rf *ReplicaFollower) run() {
	defer close(rf.doneCh)
	for {
		select {
		case <-rf.stopCh:
			return
		default:
		}
		conn, err := net.DialTimeout("tcp", rf.leaderAddr, 2*time.Second)
		if err != nil {
			select {
			case <-rf.stopCh:
				return
			case <-time.After(100 * time.Millisecond):
			}
			continue
		}
		rf.mu.Lock()
		select {
		case <-rf.stopCh:
			rf.mu.Unlock()
			_ = conn.Close()
			return
		default:
			rf.activeConn = conn
		}
		rf.mu.Unlock()

		rf.streamConn(conn)

		rf.mu.Lock()
		rf.activeConn = nil
		rf.mu.Unlock()
		_ = conn.Close()

		select {
		case <-rf.stopCh:
			return
		case <-time.After(50 * time.Millisecond):
		}
	}
}

func (rf *ReplicaFollower) streamConn(conn net.Conn) {
	var hs [12]byte
	copy(hs[:4], replMagic)
	binary.BigEndian.PutUint64(hs[4:12], rf.lastSeq.Load())
	if _, err := conn.Write(hs[:]); err != nil {
		return
	}
	br := bufio.NewReaderSize(conn, 512*1024)
	batch := make([]storage.CDCEntry, 0, 256)

	for {
		tag, err := br.ReadByte()
		if err != nil {
			return
		}
		switch tag {
		case replFrameSnapBegin:
			if err := rf.recvSnapshot(br); err != nil {
				return
			}
		case replFrameCDC:
			entry, err := readCDCFrameBody(br)
			if err != nil {
				return
			}
			batch = append(batch[:0], entry)
			for len(batch) < 2048 && br.Buffered() > 0 {
				nextTag, perr := br.ReadByte()
				if perr != nil || nextTag != replFrameCDC {
					if perr == nil {
						_ = br.UnreadByte()
					}
					break
				}
				more, merr := readCDCFrameBody(br)
				if merr != nil {
					return
				}
				batch = append(batch, more)
			}
			if err := rf.engine.ApplyReplicatedBatch(batch, rf.clock); err != nil {
				return
			}
			rf.lastSeq.Store(batch[len(batch)-1].Seq)
			rf.synced.Store(true)
		default:
			return
		}
	}
}
