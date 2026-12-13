package storage

import (
	"bytes"
	"encoding/binary"
	"fmt"

	"github.com/cockroachdb/pebble"
)

// ExportSnapshot streams a consistent point-in-time Pebble snapshot of table rows, indexes, and /meta/ keys.
func (e *Engine) ExportSnapshot(chunkPairs int, emit func(pairs [][2][]byte) error) (uint64, error) {
	if chunkPairs <= 0 {
		chunkPairs = 256
	}
	var snapSeq uint64
	if e.cdc != nil {
		e.cdc.mu.Lock()
		snapSeq = e.cdc.nextSeq.Load()
		e.mu.RLock()
		if e.closed || e.db == nil {
			e.mu.RUnlock()
			e.cdc.mu.Unlock()
			return 0, fmt.Errorf("storage engine is closed")
		}
		snap := e.db.NewSnapshot()
		e.mu.RUnlock()
		e.cdc.mu.Unlock()
		defer snap.Close()
		return snapSeq, streamSnapshotPrefixes(snap, chunkPairs, emit)
	}
	e.mu.RLock()
	if e.closed || e.db == nil {
		e.mu.RUnlock()
		return 0, fmt.Errorf("storage engine is closed")
	}
	snap := e.db.NewSnapshot()
	e.mu.RUnlock()
	defer snap.Close()
	return 0, streamSnapshotPrefixes(snap, chunkPairs, emit)
}

func streamSnapshotPrefixes(snap *pebble.Snapshot, chunkPairs int, emit func([][2][]byte) error) error {
	ranges := [][2][]byte{
		{[]byte{'t'}, []byte{'u'}},
		{[]byte{'i'}, []byte{'j'}},
		{[]byte("/meta/"), []byte("/meta0")},
	}
	buf := make([][2][]byte, 0, chunkPairs)
	for _, rg := range ranges {
		iter, err := snap.NewIter(&pebble.IterOptions{LowerBound: rg[0], UpperBound: rg[1]})
		if err != nil {
			return err
		}
		for iter.First(); iter.Valid(); iter.Next() {
			buf = append(buf, [2][]byte{bytes.Clone(iter.Key()), bytes.Clone(iter.Value())})
			if len(buf) >= chunkPairs {
				if err := emit(buf); err != nil {
					_ = iter.Close()
					return err
				}
				buf = buf[:0]
			}
		}
		_ = iter.Close()
	}
	if len(buf) > 0 {
		return emit(buf)
	}
	return nil
}

// ResetForSnapshot clears all table rows, index keys, and metadata prior to loading a primary snapshot.
func (e *Engine) ResetForSnapshot() error {
	e.mu.RLock()
	if e.closed || e.db == nil {
		e.mu.RUnlock()
		return fmt.Errorf("storage engine is closed")
	}
	b := e.db.NewBatch()
	_ = b.DeleteRange([]byte{'t'}, []byte{'u'}, nil)
	_ = b.DeleteRange([]byte{'i'}, []byte{'j'}, nil)
	_ = b.DeleteRange([]byte("/meta/"), []byte("/meta0"), nil)
	_ = b.Delete(replAppliedSeqKey, nil)
	opts := pebble.NoSync
	if e.syncWAL.Load() {
		opts = pebble.Sync
	}
	err := b.Commit(opts)
	_ = b.Close()
	e.mu.RUnlock()
	return err
}

// ApplySnapshotChunk writes one snapshot batch of key-value pairs into the local storage engine.
func (e *Engine) ApplySnapshotChunk(pairs [][2][]byte, clock *Clock) error {
	if len(pairs) == 0 {
		return nil
	}
	e.mu.RLock()
	if e.closed || e.db == nil {
		e.mu.RUnlock()
		return fmt.Errorf("storage engine is closed")
	}
	b := e.db.NewBatch()
	var maxTS uint64
	var lastTID uint32
	var lastMaxTS uint64
	for _, kv := range pairs {
		k := kv[0]
		_ = b.Set(k, kv[1], nil)
		if len(k) >= 13 && (k[0] == 't' || k[0] == 'i') {
			ts := ^binary.BigEndian.Uint64(k[len(k)-8:])
			if ts > maxTS {
				maxTS = ts
			}
			tid := binary.BigEndian.Uint32(k[1:5])
			if tid == lastTID {
				if ts > lastMaxTS {
					lastMaxTS = ts
				}
			} else {
				if lastTID != 0 {
					e.noteTableWrite(lastTID, lastMaxTS)
				}
				lastTID = tid
				lastMaxTS = ts
			}
		}
	}
	if lastTID != 0 {
		e.noteTableWrite(lastTID, lastMaxTS)
	}
	err := b.Commit(pebble.NoSync)
	_ = b.Close()
	e.mu.RUnlock()
	if clock != nil && maxTS > 0 {
		clock.AdvanceTo(maxTS)
	}
	return err
}

// FinalizeSnapshot persists snapSeq, invalidates local caches, and fires the catalog reload hook.
func (e *Engine) FinalizeSnapshot(snapSeq uint64) error {
	var seqBuf [8]byte
	binary.BigEndian.PutUint64(seqBuf[:], snapSeq)
	if err := e.Set(replAppliedSeqKey, seqBuf[:]); err != nil {
		return err
	}
	if e.rowCache != nil {
		e.rowCache.Clear()
	}
	e.bumpAllTableEpochs()
	e.notifyReplHook(0, true)
	return nil
}

func (e *Engine) bumpAllTableEpochs() {
	for i := range e.tblFast {
		if ts := e.tblFast[i].Load(); ts != nil {
			ts.epoch.Add(1)
			ts.pkGuard.Store(nil)
			ts.commitSeq.Add(1)
		}
	}
	if e.hasTblOver.Load() {
		e.tblOverMu.RLock()
		for _, ts := range e.tblOver {
			ts.epoch.Add(1)
			ts.pkGuard.Store(nil)
			ts.commitSeq.Add(1)
		}
		e.tblOverMu.RUnlock()
	}
}
