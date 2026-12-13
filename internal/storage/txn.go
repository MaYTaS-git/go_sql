package storage

import (
	"bytes"
	"sync"
)

// PendingRow represents an uncommitted primary row write or delete buffered in a transaction.
type PendingRow struct {
	TableID  uint32
	PKBytes  []byte
	Payload  []byte
	IsDelete bool
}

type PendingIndexOp struct {
	TableID      uint32
	IndexID      uint32
	IndexedBytes []byte
	PKBytes      []byte
	IsDelete     bool
}

type pendingIndexOp = PendingIndexOp

type undoEntry struct {
	isIndex   bool
	key       string
	hadPrev   bool
	prevRow   PendingRow
	prevIndex pendingIndexOp
}

type savepointMark struct {
	name    string
	undoPos int
}

// Txn represents an ACID transaction with Snapshot Isolation, Read-Your-Own-Writes, and Savepoints.
type Txn struct {
	ID           uint64
	ReadTS       uint64
	CommitTS     uint64
	engine       *Engine
	clock        *Clock
	isReadOnly   bool
	isActive     bool
	explicit     bool
	hasSingle    bool
	singleRow    PendingRow
	singlePKBuf  [64]byte
	singleValBuf [256]byte
	slabPage           []byte
	pendingRows        map[string]PendingRow
	pendingIdx         map[string]pendingIndexOp
	pendingIdxVal      map[string]map[string]bool
	pendingIdxValDirty bool
	undoLog            []undoEntry
	savepoints   []savepointMark
	mu           sync.Mutex
}

// NewTxn starts a new transaction with snapshot isolation.
func NewTxn(engine *Engine, clock *Clock, readOnly bool) *Txn {
	var ts uint64
	if readOnly {
		ts = clock.Last()
	} else {
		ts = clock.Now()
	}
	return &Txn{
		ID:         ts,
		ReadTS:     ts,
		engine:     engine,
		clock:      clock,
		isReadOnly: readOnly,
		isActive:   true,
	}
}

// SetReadTS overrides the transaction snapshot timestamp (used by distributed HLC queries/2PC).
func (tx *Txn) SetReadTS(ts uint64) {
	tx.mu.Lock()
	tx.ReadTS = ts
	tx.mu.Unlock()
}

// SetExplicit marks whether this transaction was explicitly started via BEGIN.
func (tx *Txn) SetExplicit(explicit bool) {
	tx.mu.Lock()
	tx.explicit = explicit
	if explicit && tx.hasSingle {
		tx.promoteSingleLocked()
	}
	active := tx.isActive
	tx.mu.Unlock()
	if explicit && active && tx.engine != nil {
		tx.engine.registerExplicitRead(tx.ID, tx.ReadTS)
	} else if !explicit && tx.engine != nil {
		tx.engine.unregisterExplicitRead(tx.ID)
	}
}

// HasPendingWrites returns true if this transaction has buffered uncommitted mutations.
func (tx *Txn) HasPendingWrites() bool {
	tx.mu.Lock()
	has := tx.hasSingle || len(tx.pendingRows) > 0
	tx.mu.Unlock()
	return has
}

// PendingTableRows returns buffered uncommitted rows for a given tableID keyed by string(pkBytes).
func (tx *Txn) PendingTableRows(tableID uint32) map[string]PendingRow {
	tx.mu.Lock()
	defer tx.mu.Unlock()
	if !tx.hasSingle && len(tx.pendingRows) == 0 {
		return nil
	}
	res := make(map[string]PendingRow)
	if tx.hasSingle && tx.singleRow.TableID == tableID {
		res[string(tx.singleRow.PKBytes)] = tx.singleRow
	}
	for _, r := range tx.pendingRows {
		if r.TableID == tableID {
			res[string(r.PKBytes)] = r
		}
	}
	if len(res) == 0 {
		return nil
	}
	return res
}

// SnapshotPendingRows clones uncommitted row mutations matching keep(tableID).
func (tx *Txn) SnapshotPendingRows(keep func(tableID uint32) bool) []PendingRow {
	if tx == nil || keep == nil {
		return nil
	}
	tx.mu.Lock()
	defer tx.mu.Unlock()
	if !tx.isActive {
		return nil
	}
	var out []PendingRow
	if tx.hasSingle && keep(tx.singleRow.TableID) {
		out = append(out, PendingRow{
			TableID:  tx.singleRow.TableID,
			PKBytes:  bytes.Clone(tx.singleRow.PKBytes),
			Payload:  bytes.Clone(tx.singleRow.Payload),
			IsDelete: tx.singleRow.IsDelete,
		})
	}
	for _, r := range tx.pendingRows {
		if keep(r.TableID) {
			out = append(out, PendingRow{
				TableID:  r.TableID,
				PKBytes:  bytes.Clone(r.PKBytes),
				Payload:  bytes.Clone(r.Payload),
				IsDelete: r.IsDelete,
			})
		}
	}
	return out
}

func (tx *Txn) promoteSingleLocked() {
	if !tx.hasSingle {
		return
	}
	if tx.pendingRows == nil {
		tx.pendingRows = make(map[string]PendingRow, 4)
	}
	pkCopy := tx.cloneIntoSlab(tx.singleRow.PKBytes)
	plCopy := tx.cloneIntoSlab(tx.singleRow.Payload)
	var keyBuf [64]byte
	mapKey := string(EncodeRowPrefixInto(keyBuf[:0], tx.singleRow.TableID, pkCopy))
	tx.pendingRows[mapKey] = PendingRow{
		TableID:  tx.singleRow.TableID,
		PKBytes:  pkCopy,
		Payload:  plCopy,
		IsDelete: tx.singleRow.IsDelete,
	}
	tx.hasSingle = false
	tx.singleRow = PendingRow{}
}

// Rollback cancels the transaction and discards any uncommitted writes.
func (tx *Txn) Rollback() error {
	tx.mu.Lock()
	if !tx.isActive {
		tx.mu.Unlock()
		return nil
	}
	tx.isActive = false
	tx.hasSingle = false
	tx.singleRow = PendingRow{}
	tx.pendingRows = nil
	tx.slabPage = nil
	tx.pendingIdx = nil
	tx.pendingIdxVal = nil
	tx.pendingIdxValDirty = false
	tx.undoLog = nil
	tx.savepoints = nil
	wasExp := tx.explicit
	tx.mu.Unlock()
	if wasExp && tx.engine != nil {
		tx.engine.unregisterExplicitRead(tx.ID)
	}
	return nil
}
