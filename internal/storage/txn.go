package storage

import (
	"bytes"
	"fmt"
	"sync"

	"github.com/cockroachdb/pebble"
)

// PendingRow represents an uncommitted primary row write or delete buffered in a transaction.
type PendingRow struct {
	TableID  uint32
	PKBytes  []byte
	Payload  []byte
	IsDelete bool
}

type pendingIndexOp struct {
	TableID      uint32
	IndexID      uint32
	IndexedBytes []byte
	PKBytes      []byte
	IsDelete     bool
}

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
	ID          uint64
	ReadTS      uint64
	CommitTS    uint64
	engine      *Engine
	clock       *Clock
	isReadOnly  bool
	isActive    bool
	explicit    bool
	pendingRows map[string]PendingRow
	pendingIdx  map[string]pendingIndexOp
	undoLog     []undoEntry
	savepoints  []savepointMark
	mu          sync.Mutex
}

// NewTxn starts a new transaction with snapshot isolation.
func NewTxn(engine *Engine, clock *Clock, readOnly bool) *Txn {
	ts := clock.Now()
	return &Txn{
		ID:         ts,
		ReadTS:     ts,
		engine:     engine,
		clock:      clock,
		isReadOnly: readOnly,
		isActive:   true,
	}
}

// SetExplicit marks whether this transaction was explicitly started via BEGIN.
func (tx *Txn) SetExplicit(explicit bool) {
	tx.mu.Lock()
	tx.explicit = explicit
	tx.mu.Unlock()
}

// HasPendingWrites returns true if this transaction has buffered uncommitted mutations.
func (tx *Txn) HasPendingWrites() bool {
	tx.mu.Lock()
	defer tx.mu.Unlock()
	return len(tx.pendingRows) > 0
}

// PendingTableRows returns buffered uncommitted rows for a given tableID keyed by string(pkBytes).
func (tx *Txn) PendingTableRows(tableID uint32) map[string]PendingRow {
	tx.mu.Lock()
	defer tx.mu.Unlock()
	if len(tx.pendingRows) == 0 {
		return nil
	}
	res := make(map[string]PendingRow)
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

// PutRow buffers a row write inside the transaction (stamped with CommitTS upon Commit).
func (tx *Txn) PutRow(tableID uint32, pkBytes []byte, values []any) error {
	payload := EncodeRowPayload(values)
	return tx.PutRawRow(tableID, pkBytes, payload)
}

// PutRawRow buffers a pre-encoded row payload inside the transaction.
func (tx *Txn) PutRawRow(tableID uint32, pkBytes, payload []byte) error {
	tx.mu.Lock()
	defer tx.mu.Unlock()

	if !tx.isActive {
		return fmt.Errorf("transaction is not active")
	}
	if tx.isReadOnly {
		return fmt.Errorf("cannot write in read-only transaction")
	}
	if tx.pendingRows == nil {
		tx.pendingRows = make(map[string]PendingRow, 4)
	}

	pkCopy := bytes.Clone(pkBytes)
	plCopy := bytes.Clone(payload)
	mapKey := string(EncodeRowPrefix(tableID, pkCopy))

	prev, hadPrev := tx.pendingRows[mapKey]
	if tx.explicit {
		tx.undoLog = append(tx.undoLog, undoEntry{
			key:     mapKey,
			hadPrev: hadPrev,
			prevRow: prev,
		})
	}

	tx.pendingRows[mapKey] = PendingRow{
		TableID:  tableID,
		PKBytes:  pkCopy,
		Payload:  plCopy,
		IsDelete: false,
	}
	return nil
}

// DeleteRow buffers a tombstone for the given primary key.
func (tx *Txn) DeleteRow(tableID uint32, pkBytes []byte) error {
	tx.mu.Lock()
	defer tx.mu.Unlock()

	if !tx.isActive {
		return fmt.Errorf("transaction is not active")
	}
	if tx.isReadOnly {
		return fmt.Errorf("cannot write in read-only transaction")
	}
	if tx.pendingRows == nil {
		tx.pendingRows = make(map[string]PendingRow, 4)
	}

	pkCopy := bytes.Clone(pkBytes)
	mapKey := string(EncodeRowPrefix(tableID, pkCopy))

	prev, hadPrev := tx.pendingRows[mapKey]
	if tx.explicit {
		tx.undoLog = append(tx.undoLog, undoEntry{
			key:     mapKey,
			hadPrev: hadPrev,
			prevRow: prev,
		})
	}

	tx.pendingRows[mapKey] = PendingRow{
		TableID:  tableID,
		PKBytes:  pkCopy,
		IsDelete: true,
	}
	return nil
}

// PutIndexEntry buffers a secondary index entry write.
func (tx *Txn) PutIndexEntry(tableID, indexID uint32, indexedBytes, pkBytes []byte) error {
	return tx.recordIndexOp(tableID, indexID, indexedBytes, pkBytes, false)
}

// DeleteIndexEntry buffers a secondary index tombstone.
func (tx *Txn) DeleteIndexEntry(tableID, indexID uint32, indexedBytes, pkBytes []byte) error {
	return tx.recordIndexOp(tableID, indexID, indexedBytes, pkBytes, true)
}

func (tx *Txn) recordIndexOp(tableID, indexID uint32, indexedBytes, pkBytes []byte, isDel bool) error {
	tx.mu.Lock()
	defer tx.mu.Unlock()

	if !tx.isActive {
		return fmt.Errorf("transaction is not active")
	}
	if tx.isReadOnly {
		return fmt.Errorf("cannot write in read-only transaction")
	}
	if tx.pendingIdx == nil {
		tx.pendingIdx = make(map[string]pendingIndexOp, 4)
	}

	idxKey := EncodeIndexKey(tableID, indexID, indexedBytes, pkBytes, 0)
	mapKey := string(idxKey[:len(idxKey)-8])
	prev, hadPrev := tx.pendingIdx[mapKey]
	if tx.explicit {
		tx.undoLog = append(tx.undoLog, undoEntry{
			isIndex:   true,
			key:       mapKey,
			hadPrev:   hadPrev,
			prevIndex: prev,
		})
	}

	tx.pendingIdx[mapKey] = pendingIndexOp{
		TableID:      tableID,
		IndexID:      indexID,
		IndexedBytes: bytes.Clone(indexedBytes),
		PKBytes:      bytes.Clone(pkBytes),
		IsDelete:     isDel,
	}
	return nil
}

// GetRawRow retrieves the raw visible row payload for a primary key without decoding into []any.
func (tx *Txn) GetRawRow(tableID uint32, pkBytes []byte) ([]byte, bool, error) {
	tx.mu.Lock()
	if !tx.isActive {
		tx.mu.Unlock()
		return nil, false, fmt.Errorf("transaction is not active")
	}

	var prefixBuf [64]byte
	prefix := EncodeRowPrefixInto(prefixBuf[:0], tableID, pkBytes)

	if len(tx.pendingRows) > 0 {
		if pend, ok := tx.pendingRows[string(prefix)]; ok {
			tx.mu.Unlock()
			if pend.IsDelete {
				return nil, false, nil
			}
			return pend.Payload, true, nil
		}
	}
	readTS := tx.ReadTS
	tx.mu.Unlock()

	upper := PrefixUpperBound(prefix)
	iter, err := tx.engine.NewIter(&pebble.IterOptions{
		LowerBound: prefix,
		UpperBound: upper,
	})
	if err != nil {
		return nil, false, err
	}
	defer iter.Close()

	var seekBuf [72]byte
	seekKey := EncodeTableRowKeyInto(seekBuf[:0], tableID, pkBytes, readTS)
	if !iter.SeekGE(seekKey) {
		return nil, false, nil
	}

	val := iter.Value()
	if len(val) == 1 && val[0] == TagTombstone {
		return nil, false, nil
	}
	return bytes.Clone(val), true, nil
}

// GetRow retrieves the visible row version for a specific primary key.
func (tx *Txn) GetRow(tableID uint32, pkBytes []byte) ([]any, error) {
	raw, found, err := tx.GetRawRow(tableID, pkBytes)
	if err != nil || !found {
		return nil, err
	}
	return DecodeRowPayload(raw)
}

// Rollback cancels the transaction and discards any uncommitted writes.
func (tx *Txn) Rollback() error {
	tx.mu.Lock()
	defer tx.mu.Unlock()

	if !tx.isActive {
		return nil
	}
	tx.isActive = false
	tx.pendingRows = nil
	tx.pendingIdx = nil
	tx.undoLog = nil
	tx.savepoints = nil
	return nil
}
