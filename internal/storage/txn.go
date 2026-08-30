package storage

import (
	"bytes"
	"fmt"
	"sync"

	"github.com/cockroachdb/pebble"
)

// Txn represents an ACID transaction with Snapshot Isolation.
type Txn struct {
	ID         uint64
	ReadTS     uint64
	CommitTS   uint64
	engine     *Engine
	clock      *Clock
	batch      *pebble.Batch
	isReadOnly bool
	isActive   bool
	mu         sync.Mutex
}

// NewTxn starts a new transaction with snapshot isolation.
func NewTxn(engine *Engine, clock *Clock, readOnly bool) *Txn {
	ts := clock.Now()
	var batch *pebble.Batch
	if !readOnly {
		batch = engine.NewBatch()
	}
	return &Txn{
		ID:         ts,
		ReadTS:     ts,
		engine:     engine,
		clock:      clock,
		batch:      batch,
		isReadOnly: readOnly,
		isActive:   true,
	}
}

// PutRow writes a new row version to the transaction write batch.
func (tx *Txn) PutRow(tableID uint32, pkBytes []byte, values []any) error {
	tx.mu.Lock()
	defer tx.mu.Unlock()

	if !tx.isActive {
		return fmt.Errorf("transaction is not active")
	}
	if tx.isReadOnly {
		return fmt.Errorf("cannot write in read-only transaction")
	}

	payload := EncodeRowPayload(values)
	key := EncodeTableRowKey(tableID, pkBytes, tx.ReadTS)

	return tx.batch.Set(key, payload, nil)
}

// DeleteRow records a tombstone for the given primary key.
func (tx *Txn) DeleteRow(tableID uint32, pkBytes []byte) error {
	tx.mu.Lock()
	defer tx.mu.Unlock()

	if !tx.isActive {
		return fmt.Errorf("transaction is not active")
	}
	if tx.isReadOnly {
		return fmt.Errorf("cannot write in read-only transaction")
	}

	key := EncodeTableRowKey(tableID, pkBytes, tx.ReadTS)
	return tx.batch.Set(key, TombstoneValue, nil)
}

// GetRow retrieves the visible row version for a specific primary key.
func (tx *Txn) GetRow(tableID uint32, pkBytes []byte) ([]any, error) {
	tx.mu.Lock()
	defer tx.mu.Unlock()

	if !tx.isActive {
		return nil, fmt.Errorf("transaction is not active")
	}

	prefix := EncodeRowPrefix(tableID, pkBytes)
	iterOpts := &pebble.IterOptions{
		LowerBound: prefix,
		UpperBound: append(bytes.Clone(prefix), 0xFF),
	}

	var iter *pebble.Iterator
	var err error
	if tx.batch != nil {
		iter, err = tx.batch.NewIter(iterOpts)
	} else {
		iter, err = tx.engine.NewIter(iterOpts)
	}
	if err != nil {
		return nil, err
	}
	defer iter.Close()

	for iter.First(); iter.Valid(); iter.Next() {
		key := iter.Key()
		ts, err := ExtractTimestampFromKey(key)
		if err != nil {
			continue
		}
		if IsVisible(ts, tx.ReadTS) {
			val := iter.Value()
			if len(val) == 1 && val[0] == TagTombstone {
				return nil, nil // Deleted
			}
			return DecodeRowPayload(val)
		}
	}

	return nil, nil // Not found
}

// Commit finalizes the transaction and persists changes atomically.
func (tx *Txn) Commit() error {
	tx.mu.Lock()
	defer tx.mu.Unlock()

	if !tx.isActive {
		return fmt.Errorf("transaction is not active")
	}
	tx.isActive = false

	if tx.isReadOnly || tx.batch == nil {
		return nil
	}

	tx.CommitTS = tx.clock.Now()
	err := tx.engine.ApplyBatch(tx.batch)
	_ = tx.batch.Close()
	return err
}

// Rollback cancels the transaction and discards any uncommitted writes.
func (tx *Txn) Rollback() error {
	tx.mu.Lock()
	defer tx.mu.Unlock()

	if !tx.isActive {
		return nil
	}
	tx.isActive = false

	if tx.batch != nil {
		return tx.batch.Close()
	}
	return nil
}
