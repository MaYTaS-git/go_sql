package storage

import (
	"fmt"
	"sync"
	"time"

	"github.com/cockroachdb/pebble"
)

type gcRequest struct {
	key    []byte
	val    []byte
	keyBuf [80]byte
	valBuf [256]byte
	batch  *pebble.Batch
	done   chan error
}

var gcReqPool = sync.Pool{
	New: func() any {
		return &gcRequest{
			done: make(chan error, 1),
		}
	},
}

// SetGroupCommitUs updates the WAL group commit coalescing window in microseconds.
func (e *Engine) SetGroupCommitUs(us int) {
	if us < 0 {
		us = 0
	}
	e.groupCommitUs.Store(int64(us))
}

// GroupCommitUs returns the configured WAL group commit window in microseconds.
func (e *Engine) GroupCommitUs() int {
	return int(e.groupCommitUs.Load())
}

// TableVersion returns the atomic commit counter and highest committed timestamp for tableID.
func (e *Engine) TableVersion(tableID uint32) (commitSeq uint64, maxTS uint64) {
	if ts := e.findTableState(tableID); ts != nil {
		return ts.commitSeq.Load(), ts.maxTS.Load()
	}
	return 0, 0
}

func (e *Engine) noteTableWrite(tableID uint32, commitTS uint64) uint64 {
	ts := e.getTableState(tableID)
	if commitTS > 0 {
		for {
			cur := ts.maxTS.Load()
			if cur >= commitTS || ts.maxTS.CompareAndSwap(cur, commitTS) {
				break
			}
		}
		for {
			cur := e.maxSeenTS.Load()
			if cur >= commitTS || e.maxSeenTS.CompareAndSwap(cur, commitTS) {
				break
			}
		}
	}
	return ts.commitSeq.Add(1)
}

func (e *Engine) commitSingleKey(key, val []byte) error {
	if !e.syncWAL.Load() || e.groupCommitUs.Load() <= 0 {
		return e.Set(key, val)
	}
	req := gcReqPool.Get().(*gcRequest)
	req.batch = nil
	req.key = append(req.keyBuf[:0], key...)
	req.val = append(req.valBuf[:0], val...)
	e.enqueueGroupCommit(req)
	err := <-req.done
	req.key = nil
	req.val = nil
	gcReqPool.Put(req)
	return err
}

// ApplyBatch commits a write batch to storage atomically, coalescing WAL syncs when enabled.
func (e *Engine) ApplyBatch(b *pebble.Batch) error {
	if !e.syncWAL.Load() {
		e.mu.RLock()
		defer e.mu.RUnlock()
		if e.closed {
			return fmt.Errorf("storage engine is closed")
		}
		return b.Commit(pebble.NoSync)
	}
	if e.groupCommitUs.Load() <= 0 {
		e.mu.RLock()
		defer e.mu.RUnlock()
		if e.closed {
			return fmt.Errorf("storage engine is closed")
		}
		return b.Commit(pebble.Sync)
	}
	req := gcReqPool.Get().(*gcRequest)
	req.batch = b
	req.key = nil
	req.val = nil
	e.enqueueGroupCommit(req)
	err := <-req.done
	req.batch = nil
	gcReqPool.Put(req)
	return err
}

func (e *Engine) enqueueGroupCommit(req *gcRequest) {
	e.gcMu.Lock()
	e.gcPending = append(e.gcPending, req)
	if e.gcActive {
		e.gcMu.Unlock()
		return
	}
	e.gcActive = true
	e.gcMu.Unlock()

	for {
		us := e.groupCommitUs.Load()
		e.gcMu.Lock()
		nPend := len(e.gcPending)
		wasContended := e.gcLastBatch > 1
		e.gcMu.Unlock()

		// On >=1ms windows, sleep briefly when contended; for sub-ms windows pipeline back-to-back without OS timer stalls.
		if us >= 1000 && (wasContended || nPend > 1) {
			wait := time.Duration(us) * time.Microsecond
			if wait > 2*time.Millisecond {
				wait = 2 * time.Millisecond
			}
			time.Sleep(wait)
		}

		e.gcMu.Lock()
		reqs := e.gcPending
		if len(reqs) == 0 {
			e.gcLastBatch = 0
			e.gcActive = false
			e.gcMu.Unlock()
			return
		}
		e.gcPending = e.gcFlushBuf[:0]
		e.gcLastBatch = len(reqs)
		e.gcMu.Unlock()

		err := e.flushGroupBatch(reqs)
		for _, r := range reqs {
			r.done <- err
		}
		clear(reqs)
		e.gcMu.Lock()
		e.gcFlushBuf = reqs
		e.gcMu.Unlock()
	}
}

func (e *Engine) flushGroupBatch(reqs []*gcRequest) error {
	e.mu.RLock()
	defer e.mu.RUnlock()
	if e.closed {
		return fmt.Errorf("storage engine is closed")
	}

	if len(reqs) == 1 {
		if reqs[0].batch != nil {
			return reqs[0].batch.Commit(pebble.Sync)
		}
		return e.db.Set(reqs[0].key, reqs[0].val, pebble.Sync)
	}

	merged := e.db.NewBatch()
	defer merged.Close()

	for _, r := range reqs {
		if r.batch != nil {
			reader := r.batch.Reader()
			for {
				kind, ukey, val, ok, err := reader.Next()
				if err != nil {
					return err
				}
				if !ok {
					break
				}
				switch kind {
				case pebble.InternalKeyKindSet:
					_ = merged.Set(ukey, val, nil)
				case pebble.InternalKeyKindDelete:
					_ = merged.Delete(ukey, nil)
				case pebble.InternalKeyKindRangeDelete:
					_ = merged.DeleteRange(ukey, val, nil)
				}
			}
		} else {
			_ = merged.Set(r.key, r.val, nil)
		}
	}
	return merged.Commit(pebble.Sync)
}
