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

// ReplicationServer streams committed CDC mutations from a primary engine over TCP.
type ReplicationServer struct {
	addr     string
	engine   *storage.Engine
	listener net.Listener
	mu       sync.Mutex
	closed   bool
}

// NewReplicationServer initializes a binary WAL CDC replication stream listener.
func NewReplicationServer(addr string, engine *storage.Engine) *ReplicationServer {
	engine.EnableCDC(65536)
	return &ReplicationServer{
		addr:   addr,
		engine: engine,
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

// Stop shuts down the replication server.
func (s *ReplicationServer) Stop() error {
	s.mu.Lock()
	s.closed = true
	ln := s.listener
	s.mu.Unlock()
	if ln != nil {
		return ln.Close()
	}
	return nil
}

func (s *ReplicationServer) serveReplica(conn net.Conn) {
	defer conn.Close()
	var hdr [8]byte
	if _, err := io.ReadFull(conn, hdr[:]); err != nil {
		return
	}
	seq := binary.BigEndian.Uint64(hdr[:])
	bw := bufio.NewWriterSize(conn, 64*1024)

	for {
		s.mu.Lock()
		closed := s.closed
		s.mu.Unlock()
		if closed {
			return
		}
		entries := s.engine.ReadCDC(seq, 256)
		if len(entries) == 0 {
			time.Sleep(5 * time.Millisecond)
			continue
		}
		for _, e := range entries {
			if err := writeCDCFrame(bw, e); err != nil {
				return
			}
			seq = e.Seq
		}
		if err := bw.Flush(); err != nil {
			return
		}
	}
}

// ReplicaFollower connects to a primary ReplicationServer and replays committed WAL mutations locally.
type ReplicaFollower struct {
	leaderAddr string
	engine     *storage.Engine
	clock      *storage.Clock
	stopCh     chan struct{}
	lastSeq    uint64
}

// StartReplicaFollower spawns a background WAL consumer applying primary commits into engine.
func StartReplicaFollower(leaderAddr string, engine *storage.Engine, clock *storage.Clock) *ReplicaFollower {
	rf := &ReplicaFollower{
		leaderAddr: leaderAddr,
		engine:     engine,
		clock:      clock,
		stopCh:     make(chan struct{}),
	}
	go rf.run()
	return rf
}

// Stop stops the background replica stream.
func (rf *ReplicaFollower) Stop() {
	select {
	case <-rf.stopCh:
	default:
		close(rf.stopCh)
	}
}

func (rf *ReplicaFollower) run() {
	for {
		select {
		case <-rf.stopCh:
			return
		default:
		}
		conn, err := net.DialTimeout("tcp", rf.leaderAddr, 2*time.Second)
		if err != nil {
			time.Sleep(100 * time.Millisecond)
			continue
		}
		var req [8]byte
		binary.BigEndian.PutUint64(req[:], rf.lastSeq)
		if _, err := conn.Write(req[:]); err == nil {
			br := bufio.NewReaderSize(conn, 64*1024)
			for {
				select {
				case <-rf.stopCh:
					_ = conn.Close()
					return
				default:
				}
				entry, err := readCDCFrame(br)
				if err != nil {
					break
				}
				if err := rf.engine.ApplyReplicatedEntry(entry, rf.clock); err == nil {
					rf.lastSeq = entry.Seq
				}
			}
		}
		_ = conn.Close()
		time.Sleep(50 * time.Millisecond)
	}
}

func writeCDCFrame(w io.Writer, e storage.CDCEntry) error {
	var head [29]byte
	binary.BigEndian.PutUint64(head[0:8], e.Seq)
	binary.BigEndian.PutUint32(head[8:12], e.TableID)
	binary.BigEndian.PutUint64(head[12:20], e.CommitTS)
	if e.IsDelete {
		head[20] = 1
	}
	binary.BigEndian.PutUint32(head[21:25], uint32(len(e.PKBytes)))
	binary.BigEndian.PutUint32(head[25:29], uint32(len(e.Payload)))
	if _, err := w.Write(head[:]); err != nil {
		return err
	}
	if len(e.PKBytes) > 0 {
		if _, err := w.Write(e.PKBytes); err != nil {
			return err
		}
	}
	if len(e.Payload) > 0 {
		if _, err := w.Write(e.Payload); err != nil {
			return err
		}
	}
	return nil
}

func readCDCFrame(r io.Reader) (storage.CDCEntry, error) {
	var head [29]byte
	if _, err := io.ReadFull(r, head[:]); err != nil {
		return storage.CDCEntry{}, err
	}
	pkLen := binary.BigEndian.Uint32(head[21:25])
	plLen := binary.BigEndian.Uint32(head[25:29])
	pk := make([]byte, pkLen)
	if pkLen > 0 {
		if _, err := io.ReadFull(r, pk); err != nil {
			return storage.CDCEntry{}, err
		}
	}
	pl := make([]byte, plLen)
	if plLen > 0 {
		if _, err := io.ReadFull(r, pl); err != nil {
			return storage.CDCEntry{}, err
		}
	}
	return storage.CDCEntry{
		Seq:      binary.BigEndian.Uint64(head[0:8]),
		TableID:  binary.BigEndian.Uint32(head[8:12]),
		CommitTS: binary.BigEndian.Uint64(head[12:20]),
		IsDelete: head[20] == 1,
		PKBytes:  pk,
		Payload:  pl,
	}, nil
}
