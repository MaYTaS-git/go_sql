package storage

import (
	"fmt"
	"sync"
	"sync/atomic"
)

const (
	numLockStripes = 2048
	stripeMask     = numLockStripes - 1
)

type paddedStripe struct {
	mu sync.Mutex
	seq atomic.Uint64
	_  [48]byte
}

type tableState struct {
	id      uint32
	epoch   atomic.Uint32
	pkGuard atomic.Pointer[pkTableGuard]
	_       [48]byte // isolate read-mostly metadata from write-hot sequence/timestamp counters

	commitSeq atomic.Uint64
	maxTS     atomic.Uint64
	intentSeq atomic.Uint64
	colSaved  atomic.Bool
	_         [39]byte
}

func (ts *tableState) noteWrite(commitTS uint64) uint64 {
	if commitTS > 0 {
		for {
			cur := ts.maxTS.Load()
			if cur >= commitTS || ts.maxTS.CompareAndSwap(cur, commitTS) {
				break
			}
		}
	}
	return ts.commitSeq.Add(1)
}

func (e *Engine) getTableState(tableID uint32) *tableState {
	slot := tableID & 4095
	if p := e.tblFast[slot].Load(); p != nil && p.id == tableID {
		return p
	}
	e.tblOverMu.Lock()
	defer e.tblOverMu.Unlock()
	if p := e.tblFast[slot].Load(); p != nil && p.id == tableID {
		return p
	}
	if e.tblOver != nil {
		if p, ok := e.tblOver[tableID]; ok {
			return p
		}
	}
	ts := &tableState{id: tableID}
	if !e.tblFast[slot].CompareAndSwap(nil, ts) {
		if e.tblOver == nil {
			e.tblOver = make(map[uint32]*tableState)
		}
		e.tblOver[tableID] = ts
		e.hasTblOver.Store(true)
	}
	return ts
}

func (e *Engine) findTableState(tableID uint32) *tableState {
	slot := tableID & 4095
	if p := e.tblFast[slot].Load(); p != nil && p.id == tableID {
		return p
	}
	if !e.hasTblOver.Load() {
		return nil
	}
	e.tblOverMu.RLock()
	p := e.tblOver[tableID]
	e.tblOverMu.RUnlock()
	return p
}

func (e *Engine) getTableEpoch(tableID uint32) uint32 {
	if p := e.findTableState(tableID); p != nil {
		return p.epoch.Load()
	}
	return 0
}

func (e *Engine) registerExplicitRead(txID, readTS uint64) {
	if e == nil || txID == 0 {
		return
	}
	e.expMu.Lock()
	if e.expReads == nil {
		e.expReads = make(map[uint64]uint64, 16)
	}
	e.expReads[txID] = readTS
	e.expMu.Unlock()
}

func (e *Engine) unregisterExplicitRead(txID uint64) {
	if e == nil || txID == 0 {
		return
	}
	e.expMu.Lock()
	delete(e.expReads, txID)
	e.expMu.Unlock()
}

func (e *Engine) oldestExplicitReadTS() (uint64, bool) {
	if e == nil {
		return 0, false
	}
	e.expMu.Lock()
	defer e.expMu.Unlock()
	var minTS uint64
	found := false
	for _, ts := range e.expReads {
		if !found || ts < minTS {
			minTS = ts
			found = true
		}
	}
	return minTS, found
}

// ID returns a process-unique monotonic identifier for this Engine instance.
func (e *Engine) ID() uint64 {
	return e.id
}

// SetSyncWAL updates synchronous WAL flushing mode at runtime.
func (e *Engine) SetSyncWAL(enabled bool) {
	e.syncWAL.Store(enabled)
}

// SyncWAL returns the active synchronous WAL flushing setting.
func (e *Engine) SyncWAL() bool {
	return e.syncWAL.Load()
}

// SetReadOnlyReplica marks this engine as a read-only replication follower or writable primary.
func (e *Engine) SetReadOnlyReplica(enabled bool) {
	e.readOnlyReplica.Store(enabled)
}

// IsReadOnlyReplica returns true if local client SQL writes should be rejected.
func (e *Engine) IsReadOnlyReplica() bool {
	return e != nil && e.readOnlyReplica.Load()
}

// SetReplicaApplyHook registers a callback invoked after replicated DDL/meta or table range changes commit.
func (e *Engine) SetReplicaApplyHook(fn func(tableID uint32, isDDL bool)) {
	if e == nil {
		return
	}
	if fn == nil {
		e.replHook.Store(nil)
		return
	}
	e.replHook.Store(&fn)
}

func (e *Engine) notifyReplHook(tableID uint32, isDDL bool) {
	if fnPtr := e.replHook.Load(); fnPtr != nil && *fnPtr != nil {
		(*fnPtr)(tableID, isDDL)
	}
}

func (e *Engine) lockStripe(idx uint32) {
	e.stripes[idx&stripeMask].mu.Lock()
}

func (e *Engine) unlockStripe(idx uint32) {
	e.stripes[idx&stripeMask].mu.Unlock()
}

// CompactAll triggers full LSM compaction across the keyspace.
func (e *Engine) CompactAll() error {
	e.mu.RLock()
	defer e.mu.RUnlock()
	if e.closed {
		return fmt.Errorf("storage engine is closed")
	}
	return e.db.Compact([]byte{0x00}, []byte{0xFF}, true)
}

// Flush flushes active memtables to SSTables on disk.
func (e *Engine) Flush() error {
	e.mu.RLock()
	defer e.mu.RUnlock()
	if e.closed {
		return fmt.Errorf("storage engine is closed")
	}
	return e.db.Flush()
}
