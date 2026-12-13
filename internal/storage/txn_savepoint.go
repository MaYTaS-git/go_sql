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
			tx.pendingIdxValDirty = true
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
	if tx.explicit && tx.engine != nil {
		tx.engine.unregisterExplicitRead(tx.ID)
	}
	if !tx.isReadOnly && (tx.hasSingle || len(tx.pendingRows) > 0 || len(tx.pendingIdx) > 0) && tx.engine.IsReadOnlyReplica() {
		return ErrReadOnlyReplica
	}

	// Fast-Path: Single-row autocommit non-indexed write bypasses map iteration, stripe slice, and NewBatch.
	if !tx.explicit && tx.hasSingle && len(tx.pendingRows) == 0 && len(tx.pendingIdx) == 0 {
		r := tx.singleRow
		s := StripeForKey(r.TableID, r.PKBytes)
		tx.engine.lockStripe(s)
		tx.engine.stripes[s].seq.Add(1)
		tx.engine.markColSnapDirty(r.TableID)
		var singleGuard *pkTableGuard
		if !r.IsDelete {
			singleGuard = tx.engine.getPKGuard(r.TableID)
		}

		commitTS := tx.clock.Now()
		tx.CommitTS = commitTS

		var keyBuf [72]byte
		k := EncodeTableRowKeyInto(keyBuf[:0], r.TableID, r.PKBytes, commitTS)
		val := r.Payload
		if r.IsDelete {
			val = TombstoneValue
		}
		var err error
		if r.IsDelete {
			err = tx.engine.commitSingleKey(k, TombstoneValue)
		} else {
			err = tx.engine.commitSingleKey(k, r.Payload)
		}
		if err == nil {
			epoch := tx.engine.getTableEpoch(r.TableID)
			tx.engine.rowCache.Put(r.TableID, r.PKBytes, commitTS, epoch, val, r.IsDelete, false)
			if singleGuard != nil && !r.IsDelete {
				singleGuard.observeKey(r.PKBytes)
			}
			tx.engine.noteTableWrite(r.TableID, commitTS)
			tx.engine.recordCDC(r.TableID, r.PKBytes, val, r.IsDelete, commitTS)
		}
		tx.engine.stripes[s].seq.Add(1)
		tx.engine.unlockStripe(s)
		tx.hasSingle = false
		return err
	}

	if tx.hasSingle {
		tx.promoteSingleLocked()
	}
	if tx.isReadOnly || (len(tx.pendingRows) == 0 && len(tx.pendingIdx) == 0) {
		return nil
	}

	stripes := tx.collectStripesLocked()
	for _, s := range stripes {
		tx.engine.lockStripe(s)
		tx.engine.stripes[s].seq.Add(1)
	}
	defer func() {
		for i := len(stripes) - 1; i >= 0; i-- {
			tx.engine.stripes[stripes[i]].seq.Add(1)
			tx.engine.unlockStripe(stripes[i])
		}
	}()

	if err := tx.checkWriteConflictsLocked(); err != nil {
		return err
	}

	var guards [8]*pkTableGuard
	for _, r := range tx.pendingRows {
		if !r.IsDelete {
			idx := int(r.TableID & 7)
			if guards[idx] == nil || guards[idx].tableID != r.TableID {
				guards[idx] = tx.engine.getPKGuard(r.TableID)
			}
		}
	}

	commitTS := tx.clock.Now()
	tx.CommitTS = commitTS

	batch := tx.engine.NewBatchWithSize(len(tx.pendingRows)*72 + len(tx.pendingIdx)*64 + 64)
	if batch == nil {
		return fmt.Errorf("storage engine is closed")
	}
	defer batch.Close()

	var keyBuf [96]byte
	var seenTids [8]uint32
	nSeen := 0
	var extraSeen map[uint32]struct{}
	markSeen := func(tid uint32) bool {
		for i := 0; i < nSeen; i++ {
			if seenTids[i] == tid {
				return false
			}
		}
		if nSeen < len(seenTids) {
			seenTids[nSeen] = tid
			nSeen++
			return true
		}
		if extraSeen == nil {
			extraSeen = make(map[uint32]struct{}, 4)
		}
		if _, dup := extraSeen[tid]; dup {
			return false
		}
		extraSeen[tid] = struct{}{}
		return true
	}

	for _, r := range tx.pendingRows {
		if markSeen(r.TableID) {
			tx.engine.markColSnapDirtyInBatch(r.TableID, batch)
		}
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
		k := EncodeIndexKeyInto(keyBuf[:0], idx.TableID, idx.IndexID, idx.IndexedBytes, idx.PKBytes, commitTS)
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

	if err := tx.engine.ApplyBatch(batch); err != nil {
		return err
	}

	for _, r := range tx.pendingRows {
		epoch := tx.engine.getTableEpoch(r.TableID)
		tx.engine.rowCache.Put(r.TableID, r.PKBytes, commitTS, epoch, r.Payload, r.IsDelete, false)
		if !r.IsDelete {
			if g := guards[r.TableID&7]; g != nil && g.tableID == r.TableID {
				g.observeKey(r.PKBytes)
			} else if g := tx.engine.getPKGuard(r.TableID); g != nil {
				g.observeKey(r.PKBytes)
			}
		}
	}
	for i := 0; i < nSeen; i++ {
		tx.engine.noteTableWrite(seenTids[i], commitTS)
	}
	for tid := range extraSeen {
		tx.engine.noteTableWrite(tid, commitTS)
	}
	tx.engine.recordCDCTxnBatch(tx.pendingRows, tx.pendingIdx, commitTS)
	return nil
}

func (tx *Txn) collectStripesLocked() []uint32 {
	stripes := make([]uint32, 0, len(tx.pendingRows))
	for _, r := range tx.pendingRows {
		stripes = append(stripes, StripeForKey(r.TableID, r.PKBytes))
	}
	slices.Sort(stripes)
	return slices.Compact(stripes)
}

func (tx *Txn) latestKeyTS(prefix []byte) (uint64, bool, error) {
	var upperBuf [64]byte
	iter, err := tx.engine.NewIter(&pebble.IterOptions{
		LowerBound: prefix,
		UpperBound: PrefixUpperBoundInto(upperBuf[:0], prefix),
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
