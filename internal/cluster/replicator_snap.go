package cluster

import (
	"bufio"
	"encoding/binary"
	"fmt"
	"io"
	"net"
	"time"

	"gosql/internal/storage"
)

func (s *ReplicationServer) serveReplica(conn net.Conn) {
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

	var hs [12]byte
	if _, err := io.ReadFull(conn, hs[:]); err != nil {
		return
	}
	if string(hs[:4]) != replMagic {
		return
	}
	seq := binary.BigEndian.Uint64(hs[4:12])
	bw := bufio.NewWriterSize(conn, 64*1024)

	for {
		waitCh := s.engine.CDCWaitChan()
		entries, gap := s.engine.ReadCDCChecked(seq, 2048)
		if gap {
			snapSeq, err := s.sendSnapshot(bw)
			if err != nil {
				return
			}
			seq = snapSeq
			continue
		}
		if len(entries) == 0 {
			select {
			case <-s.stopCh:
				return
			case <-waitCh:
			case <-time.After(100 * time.Millisecond):
			}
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

func (s *ReplicationServer) sendSnapshot(bw *bufio.Writer) (uint64, error) {
	if err := bw.WriteByte(replFrameSnapBegin); err != nil {
		return 0, err
	}
	var head [9]byte
	head[0] = replFrameSnapKV
	snapSeq, err := s.engine.ExportSnapshot(256, func(pairs [][2][]byte) error {
		for _, kv := range pairs {
			binary.BigEndian.PutUint32(head[1:5], uint32(len(kv[0])))
			binary.BigEndian.PutUint32(head[5:9], uint32(len(kv[1])))
			if _, err := bw.Write(head[:]); err != nil {
				return err
			}
			if _, err := bw.Write(kv[0]); err != nil {
				return err
			}
			if _, err := bw.Write(kv[1]); err != nil {
				return err
			}
		}
		return bw.Flush()
	})
	if err != nil {
		return 0, err
	}
	var end [9]byte
	end[0] = replFrameSnapEnd
	binary.BigEndian.PutUint64(end[1:9], snapSeq)
	if _, err := bw.Write(end[:]); err != nil {
		return 0, err
	}
	return snapSeq, bw.Flush()
}

func (rf *ReplicaFollower) recvSnapshot(br *bufio.Reader) error {
	if err := rf.engine.ResetForSnapshot(); err != nil {
		return err
	}
	var pairs [][2][]byte
	for {
		tag, err := br.ReadByte()
		if err != nil {
			return err
		}
		switch tag {
		case replFrameSnapKV:
			var lens [8]byte
			if _, err := io.ReadFull(br, lens[:]); err != nil {
				return err
			}
			kLen := int(binary.BigEndian.Uint32(lens[0:4]))
			vLen := int(binary.BigEndian.Uint32(lens[4:8]))
			k := make([]byte, kLen)
			if kLen > 0 {
				if _, err := io.ReadFull(br, k); err != nil {
					return err
				}
			}
			v := make([]byte, vLen)
			if vLen > 0 {
				if _, err := io.ReadFull(br, v); err != nil {
					return err
				}
			}
			pairs = append(pairs, [2][]byte{k, v})
			if len(pairs) >= 256 {
				if err := rf.engine.ApplySnapshotChunk(pairs, rf.clock); err != nil {
					return err
				}
				pairs = pairs[:0]
			}
		case replFrameSnapEnd:
			var seqB [8]byte
			if _, err := io.ReadFull(br, seqB[:]); err != nil {
				return err
			}
			if len(pairs) > 0 {
				if err := rf.engine.ApplySnapshotChunk(pairs, rf.clock); err != nil {
					return err
				}
			}
			snapSeq := binary.BigEndian.Uint64(seqB[:])
			if err := rf.engine.FinalizeSnapshot(snapSeq); err != nil {
				return err
			}
			rf.lastSeq.Store(snapSeq)
			rf.synced.Store(true)
			return nil
		default:
			return fmt.Errorf("unexpected snapshot frame tag: %d", tag)
		}
	}
}

func writeCDCFrame(w io.Writer, e storage.CDCEntry) error {
	var head [31]byte
	head[0] = replFrameCDC
	binary.BigEndian.PutUint64(head[1:9], e.Seq)
	binary.BigEndian.PutUint32(head[9:13], e.TableID)
	binary.BigEndian.PutUint64(head[13:21], e.CommitTS)
	head[21] = e.Op
	if e.IsDelete {
		head[22] = 1
	}
	binary.BigEndian.PutUint32(head[23:27], uint32(len(e.PKBytes)))
	binary.BigEndian.PutUint32(head[27:31], uint32(len(e.Payload)))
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

func readCDCFrameBody(r io.Reader) (storage.CDCEntry, error) {
	var head [30]byte
	if _, err := io.ReadFull(r, head[:]); err != nil {
		return storage.CDCEntry{}, err
	}
	pkLen := binary.BigEndian.Uint32(head[22:26])
	plLen := binary.BigEndian.Uint32(head[26:30])
	pk := make([]byte, pkLen)
	if pkLen > 0 {
		if _, err := io.ReadFull(r, pk); err != nil {
			return storage.CDCEntry{}, err
		}
	}
	var pl []byte
	if plLen > 0 {
		pl = make([]byte, plLen)
		if _, err := io.ReadFull(r, pl); err != nil {
			return storage.CDCEntry{}, err
		}
	}
	return storage.CDCEntry{
		Seq:      binary.BigEndian.Uint64(head[0:8]),
		TableID:  binary.BigEndian.Uint32(head[8:12]),
		CommitTS: binary.BigEndian.Uint64(head[12:20]),
		Op:       head[20],
		IsDelete: head[21] == 1,
		PKBytes:  pk,
		Payload:  pl,
	}, nil
}
