package storage

import (
	"fmt"
	"slices"
	"strings"

	"github.com/cockroachdb/pebble"
)

// Savepoint creates a named rollback point within an explicit transaction.
func (tx *Txn) Savepoint(name string) error {
	tx.mu.Lock()
	defer tx.mu.Unlock()
	if !tx.isActive {
		return fmt.Errorf("transaction is not active")
	}
	tx.savepoints = append(tx.savepoints, savepointMark{
		name:    strings.ToLower(name),
		undoPos: len(tx.undoLog),
	})
	return nil
}

// RollbackTo restores buffered transaction state back to the named savepoint.
func (tx *Txn) RollbackTo(name string) error {
	tx.mu.Lock()
	defer tx.mu.Unlock()
	if !tx.isActive {
		return fmt.Errorf("transaction is not active")
	}
	target := strings.ToLower(name)
	spIdx := -1
	for i := len(tx.savepoints) - 1; i >= 0; i-- {
		if tx.savepoints[i].name == target {
			spIdx = i
			break
		}
	}
	if spIdx < 0 {
		return fmt.Errorf("savepoint %q does not exist", name)
	}

	markPos := tx.savepoints[spIdx].undoPos
	for i := len(tx.undoLog) - 1; i >= markPos; i-- {
		u := tx.undoLog[i]
		if u.isIndex {
			if u.hadPrev {
				tx.pendingIdx[u.key] = u.prevIndex
			} else {
				delete(tx.pendingIdx, u.key)
			}
		} else {
			if u.hadPrev {
				tx.pendingRows[u.key] = u.prevRow
			} else {
				delete(tx.pendingRows, u.key)
			}
		}
	}
	tx.undoLog = tx.undoLog[:markPos]
	tx.savepoints = tx.savepoints[:spIdx+1]
	return nil
}

// ReleaseSavepoint removes a savepoint and any savepoints created after it.
func (tx *Txn) ReleaseSavepoint(name string) error {
	tx.mu.Lock()
	defer tx.mu.Unlock()
	if !tx.isActive {
		return fmt.Errorf("transaction is not active")
	}
	target := strings.ToLower(name)
	for i := len(tx.savepoints) - 1; i >= 0; i-- {
		if tx.savepoints[i].name == target {
			tx.savepoints = tx.savepoints[:i]
			return nil
		}
	}
	return fmt.Errorf("savepoint %q does not exist", name)
}

// Commit validates write-write conflicts, stamps CommitTS, and persists changes atomically.
func (tx *Txn) Commit() error {
	tx.mu.Lock()
	defer tx.mu.Unlock()

	if !tx.isActive {
		return fmt.Errorf("transaction is not active")
	}
	tx.isActive = false

	if tx.isReadOnly || (len(tx.pendingRows) == 0 && len(tx.pendingIdx) == 0) {
		return nil
	}

	stripes := tx.collectStripesLocked()
	for _, s := range stripes {
		tx.engine.lockStripe(s)
	}
	defer func() {
		for i := len(stripes) - 1; i >= 0; i-- {
			tx.engine.unlockStripe(stripes[i])
		}
	}()

	if tx.explicit {
		for _, r := range tx.pendingRows {
			prefix := EncodeRowPrefix(r.TableID, r.PKBytes)
			latestTS, hasVer, err := tx.latestKeyTS(prefix)
			if err != nil {
				return err
			}
			if hasVer && latestTS > tx.ReadTS {
				return ErrSerializationConflict
			}
		}
	}

	commitTS := tx.clock.Now()
	tx.CommitTS = commitTS

	batch := tx.engine.NewBatch()
	if batch == nil {
		return fmt.Errorf("storage engine is closed")
	}
	defer batch.Close()

	var keyBuf [72]byte
	for _, r := range tx.pendingRows {
		k := EncodeTableRowKeyInto(keyBuf[:0], r.TableID, r.PKBytes, commitTS)
		if r.IsDelete {
			if err := batch.Set(k, TombstoneValue, nil); err != nil {
				return err
			}
		} else {
			if err := batch.Set(k, r.Payload, nil); err != nil {
				return err
			}
		}
	}

	for _, idx := range tx.pendingIdx {
		k := EncodeIndexKey(idx.TableID, idx.IndexID, idx.IndexedBytes, idx.PKBytes, commitTS)
		if idx.IsDelete {
			if err := batch.Set(k, TombstoneValue, nil); err != nil {
				return err
			}
		} else {
			if err := batch.Set(k, nil, nil); err != nil {
				return err
			}
		}
	}

	return tx.engine.ApplyBatch(batch)
}

func (tx *Txn) collectStripesLocked() []uint32 {
	stripes := make([]uint32, 0, len(tx.pendingRows))
	for k := range tx.pendingRows {
		var h uint32 = 2166136261
		for i := 0; i < len(k); i++ {
			h ^= uint32(k[i])
			h *= 16777619
		}
		stripes = append(stripes, h&1023)
	}
	slices.Sort(stripes)
	return slices.Compact(stripes)
}

func (tx *Txn) latestKeyTS(prefix []byte) (uint64, bool, error) {
	iter, err := tx.engine.NewIter(&pebble.IterOptions{
		LowerBound: prefix,
		UpperBound: PrefixUpperBound(prefix),
	})
	if err != nil {
		return 0, false, err
	}
	defer iter.Close()
	if !iter.First() {
		return 0, false, nil
	}
	ts, err := ExtractTimestampFromKey(iter.Key())
	if err != nil {
		return 0, false, nil
	}
	return ts, true, nil
}
