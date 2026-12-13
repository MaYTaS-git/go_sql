package storage

import (
	"bytes"
	"encoding/binary"
	"time"

	"github.com/cockroachdb/pebble"
)

func encodeColHeaderKey(dst []byte, tableID uint32) []byte {
	dst = append(dst[:0], 'c')
	dst = binary.BigEndian.AppendUint32(dst, tableID)
	return append(dst, 0)
}

func encodeColChunkKey(dst []byte, tableID uint32, chunkIdx uint32) []byte {
	dst = append(dst[:0], 'c')
	dst = binary.BigEndian.AppendUint32(dst, tableID)
	dst = append(dst, 1)
	return binary.BigEndian.AppendUint32(dst, chunkIdx)
}

func encodeColChunkPrefix(dst []byte, tableID uint32) []byte {
	dst = append(dst[:0], 'c')
	dst = binary.BigEndian.AppendUint32(dst, tableID)
	return append(dst, 1)
}

func (e *Engine) restoreColSnapsOnOpen() {
	if e.isMem || e.db == nil {
		return
	}
	iter, err := e.db.NewIter(&pebble.IterOptions{
		LowerBound: []byte{'c'},
		UpperBound: []byte{'d'},
	})
	if err != nil {
		return
	}
	defer iter.Close()

	for iter.First(); iter.Valid(); {
		k := iter.Key()
		if len(k) >= 5 && k[0] == 'c' && (len(k) != 6 || k[5] != 0) {
			// Skip orphaned chunks/dirty markers straight to next table header.
			tid := binary.BigEndian.Uint32(k[1:5])
			var nextHdr [6]byte
			nextHdr[0] = 'c'
			binary.BigEndian.PutUint32(nextHdr[1:5], tid+1)
			nextHdr[5] = 0
			iter.SeekGE(nextHdr[:])
			continue
		}
		if len(k) != 6 || k[0] != 'c' || k[5] != 0 {
			iter.Next()
			continue
		}
		tid := binary.BigEndian.Uint32(k[1:5])
		val := iter.Value()
		if len(val) >= 20 {
			seq := binary.BigEndian.Uint64(val[4:12])
			maxTS := binary.BigEndian.Uint64(val[12:20])
			var dk [8]byte
			if _, cl, derr := e.db.Get(encodeColDirtyKey(dk[:0], tid)); derr == pebble.ErrNotFound {
				ts := e.getTableState(tid)
				ts.commitSeq.Store(seq)
				ts.maxTS.Store(maxTS)
				ts.colSaved.Store(true)
			} else if derr == nil && cl != nil {
				_ = cl.Close()
			}
		}
		// Jump past all chunk/dirty keys of tid to the next tableID.
		var nextHdr [6]byte
		nextHdr[0] = 'c'
		binary.BigEndian.PutUint32(nextHdr[1:5], tid+1)
		nextHdr[5] = 0
		iter.SeekGE(nextHdr[:])
	}
}

// WriteColSnapshot persists pre-built columnar blocks to Pebble iff no table write raced with expectedSeq.
func (e *Engine) WriteColSnapshot(tableID uint32, expectedSeq uint64, header []byte, chunks [][]byte) bool {
	if e.isMem || e.db == nil || len(chunks) == 0 || len(header) < 20 {
		return false
	}
	ts := e.getTableState(tableID)
	e.colPersistMu.Lock()
	defer e.colPersistMu.Unlock()

	e.mu.RLock()
	defer e.mu.RUnlock()
	if e.closed {
		return false
	}

	intentStart := ts.intentSeq.Load()
	if ts.commitSeq.Load() != expectedSeq {
		return false
	}
	ts.colSaved.Store(true)
	if ts.commitSeq.Load() != expectedSeq || ts.intentSeq.Load() != intentStart {
		ts.colSaved.Store(false)
		return false
	}

	b := e.db.NewBatch()
	var hk [6]byte
	var ckPrefix [6]byte
	var ckUpper [6]byte
	pref := encodeColChunkPrefix(ckPrefix[:0], tableID)
	copy(ckUpper[:], pref)
	ckUpper[5] = 2
	_ = b.DeleteRange(pref, ckUpper[:6], nil)
	_ = b.Set(encodeColHeaderKey(hk[:0], tableID), header, nil)

	var ck [12]byte
	for ci, data := range chunks {
		_ = b.Set(encodeColChunkKey(ck[:0], tableID, uint32(ci)), data, nil)
	}
	err := b.Commit(pebble.NoSync)
	_ = b.Close()
	if err != nil {
		ts.colSaved.Store(false)
		return false
	}

	var dk [8]byte
	if ts.commitSeq.Load() != expectedSeq || ts.intentSeq.Load() != intentStart {
		_ = e.db.Set(encodeColDirtyKey(dk[:0], tableID), []byte{1}, pebble.NoSync)
		return false
	}

	_ = e.db.Delete(encodeColDirtyKey(dk[:0], tableID), pebble.NoSync)

	// Linearizability guard: if any writer slipped in during Delete(dirty), re-mark dirty immediately.
	if ts.commitSeq.Load() != expectedSeq || ts.intentSeq.Load() != intentStart {
		_ = e.db.Set(encodeColDirtyKey(dk[:0], tableID), []byte{1}, pebble.NoSync)
		return false
	}
	return true
}

// ReadColSnapshot reads persisted clean columnar blocks for tableID if present and not dirty.
func (e *Engine) ReadColSnapshot(tableID uint32) ([]byte, [][]byte, bool) {
	if e.isMem || e.db == nil {
		return nil, nil, false
	}
	ts := e.findTableState(tableID)
	if ts == nil || !ts.colSaved.Load() {
		return nil, nil, false
	}
	e.mu.RLock()
	defer e.mu.RUnlock()
	if e.closed {
		return nil, nil, false
	}

	var dk [8]byte
	if _, cl, err := e.db.Get(encodeColDirtyKey(dk[:0], tableID)); err != pebble.ErrNotFound {
		if err == nil && cl != nil {
			_ = cl.Close()
		}
		return nil, nil, false
	}

	var hk [6]byte
	hdrRaw, hCl, err := e.db.Get(encodeColHeaderKey(hk[:0], tableID))
	if err != nil {
		return nil, nil, false
	}
	hdr := bytes.Clone(hdrRaw)
	if hCl != nil {
		_ = hCl.Close()
	}
	if len(hdr) < 20 {
		return nil, nil, false
	}

	var prefBuf [6]byte
	var upBuf [6]byte
	pref := encodeColChunkPrefix(prefBuf[:0], tableID)
	copy(upBuf[:], pref)
	upBuf[5] = 2
	iter, err := e.db.NewIter(&pebble.IterOptions{LowerBound: pref, UpperBound: upBuf[:6]})
	if err != nil {
		return nil, nil, false
	}
	defer iter.Close()

	var chunks [][]byte
	for iter.First(); iter.Valid(); iter.Next() {
		chunks = append(chunks, bytes.Clone(iter.Value()))
	}
	if len(chunks) == 0 {
		return nil, nil, false
	}
	return hdr, chunks, true
}

// NewClockFromEngine creates a clock guaranteed to advance beyond persisted timestamps after restart.
func NewClockFromEngine(eng *Engine) *Clock {
	c := NewClock()
	maxSeen := eng.maxSeenTS.Load()
	for i := range eng.tblFast {
		if ts := eng.tblFast[i].Load(); ts != nil {
			if m := ts.maxTS.Load(); m > maxSeen {
				maxSeen = m
			}
		}
	}
	if eng.hasTblOver.Load() {
		eng.tblOverMu.RLock()
		for _, ts := range eng.tblOver {
			if m := ts.maxTS.Load(); m > maxSeen {
				maxSeen = m
			}
		}
		eng.tblOverMu.RUnlock()
	}
	now := uint64(time.Now().UnixNano())
	if maxSeen >= now {
		c.AdvanceTo(maxSeen)
	}
	return c
}
