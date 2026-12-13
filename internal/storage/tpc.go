package storage

import (
	"bytes"
	"encoding/binary"
	"fmt"
	"slices"
)

// ExportPreparedMutations validates write-write conflicts without committing and returns staged rows/indexes.
func (tx *Txn) ExportPreparedMutations() ([]PendingRow, []PendingIndexOp, error) {
	tx.mu.Lock()
	defer tx.mu.Unlock()
	if !tx.isActive {
		return nil, nil, fmt.Errorf("transaction is not active")
	}
	if tx.hasSingle {
		tx.promoteSingleLocked()
	}
	if err := tx.checkWriteConflictsLocked(); err != nil {
		return nil, nil, err
	}
	rows := make([]PendingRow, 0, len(tx.pendingRows))
	for _, r := range tx.pendingRows {
		rows = append(rows, r)
	}
	idxs := make([]PendingIndexOp, 0, len(tx.pendingIdx))
	for _, idx := range tx.pendingIdx {
		idxs = append(idxs, idx)
	}
	return rows, idxs, nil
}

func encodePrepareIntentKey(txnID string) []byte {
	k := make([]byte, 0, 2+len(txnID))
	k = append(k, 'p', 0x00)
	return append(k, txnID...)
}

func tpcRowLockKey(tableID uint32, pk []byte) string {
	var buf [64]byte
	k := binary.BigEndian.AppendUint32(buf[:0], tableID)
	k = append(k, ':')
	k = append(k, pk...)
	return string(k)
}

// Prepare2PC acquires tentative key locks, persists a durable 'p' prepare intent, and returns prepared HLC.
func (e *Engine) Prepare2PC(txnID string, clock *Clock, rows []PendingRow, idxs []PendingIndexOp) (uint64, error) {
	if e.IsReadOnlyReplica() {
		return 0, ErrReadOnlyReplica
	}
	if len(rows) > 0 {
		var shardStack [8]uint8
		shards := shardStack[:0]
		var lkStack [8]string
		lockKeys := lkStack[:0]
		for _, r := range rows {
			shards = append(shards, uint8(StripeForKey(r.TableID, r.PKBytes)&63))
			lockKeys = append(lockKeys, tpcRowLockKey(r.TableID, r.PKBytes))
		}
		slices.Sort(shards)
		shards = slices.Compact(shards)
		for _, si := range shards {
			e.tpcShards[si].mu.Lock()
			if e.tpcShards[si].m == nil {
				e.tpcShards[si].m = make(map[string]string, 16)
			}
		}
		conflict := false
		for i, r := range rows {
			si := StripeForKey(r.TableID, r.PKBytes) & 63
			if holder, busy := e.tpcShards[si].m[lockKeys[i]]; busy && holder != txnID {
				conflict = true
				break
			}
		}
		if !conflict {
			for i, r := range rows {
				si := StripeForKey(r.TableID, r.PKBytes) & 63
				e.tpcShards[si].m[lockKeys[i]] = txnID
			}
		}
		for i := len(shards) - 1; i >= 0; i-- {
			e.tpcShards[shards[i]].mu.Unlock()
		}
		if conflict {
			return 0, ErrSerializationConflict
		}
	}

	prepHLC := clock.Now()
	intentData := marshal2PCIntent(rows, idxs)
	if err := e.Set(encodePrepareIntentKey(txnID), intentData); err != nil {
		e.release2PCLocks(txnID, rows)
		return 0, err
	}
	return prepHLC, nil
}

// Commit2PC materializes a prepared 2PC transaction at commitHLC, updates caches/CDC, and removes intent.
func (e *Engine) Commit2PC(txnID string, commitHLC uint64, clock *Clock) error {
	_, err := e.Commit2PCTables(txnID, commitHLC, clock)
	return err
}

// Commit2PCTables materializes a prepared 2PC transaction at commitHLC and returns the sorted touched table IDs.
func (e *Engine) Commit2PCTables(txnID string, commitHLC uint64, clock *Clock) ([]uint32, error) {
	key := encodePrepareIntentKey(txnID)
	raw, cl, err := e.Get(key)
	if err != nil {
		return nil, err
	}
	data := bytes.Clone(raw)
	if cl != nil {
		_ = cl.Close()
	}
	rows, idxs, err := unmarshal2PCIntent(data)
	if err != nil {
		return nil, err
	}

	clock.AdvanceTo(commitHLC)
	stripes := make([]uint32, 0, len(rows))
	for _, r := range rows {
		stripes = append(stripes, StripeForKey(r.TableID, r.PKBytes))
	}
	slices.Sort(stripes)
	stripes = slices.Compact(stripes)
	for _, s := range stripes {
		e.lockStripe(s)
		e.stripes[s].seq.Add(1)
	}
	defer func() {
		for i := len(stripes) - 1; i >= 0; i-- {
			e.stripes[stripes[i]].seq.Add(1)
			e.unlockStripe(stripes[i])
		}
	}()

	batch := e.NewBatchWithSize(len(rows)*72 + len(idxs)*64 + 64)
	if batch == nil {
		return nil, fmt.Errorf("storage engine is closed")
	}
	defer batch.Close()

	var keyBuf [96]byte
	tables := make([]uint32, 0, len(rows))
	var lastDirtyTID uint32
	for _, r := range rows {
		tables = append(tables, r.TableID)
		if r.TableID != lastDirtyTID {
			e.markColSnapDirtyInBatch(r.TableID, batch)
			lastDirtyTID = r.TableID
		}
		k := EncodeTableRowKeyInto(keyBuf[:0], r.TableID, r.PKBytes, commitHLC)
		if r.IsDelete {
			_ = batch.Set(k, TombstoneValue, nil)
		} else {
			_ = batch.Set(k, r.Payload, nil)
		}
	}
	for _, idx := range idxs {
		k := EncodeIndexKeyInto(keyBuf[:0], idx.TableID, idx.IndexID, idx.IndexedBytes, idx.PKBytes, commitHLC)
		if idx.IsDelete {
			_ = batch.Set(k, TombstoneValue, nil)
		} else {
			_ = batch.Set(k, nil, nil)
		}
	}
	_ = batch.Delete(key, nil)

	if err := e.ApplyBatch(batch); err != nil {
		return nil, err
	}
	for _, r := range rows {
		epoch := e.getTableEpoch(r.TableID)
		val := r.Payload
		if r.IsDelete {
			val = TombstoneValue
		}
		e.rowCache.Put(r.TableID, r.PKBytes, commitHLC, epoch, val, r.IsDelete, false)
		if g := e.getPKGuard(r.TableID); g != nil && !r.IsDelete {
			g.observeKey(r.PKBytes)
		}
		e.noteTableWrite(r.TableID, commitHLC)
	}
	if e.cdc != nil {
		e.recordCDCSliceBatch(rows, idxs, commitHLC)
	}
	e.release2PCLocks(txnID, rows)
	slices.Sort(tables)
	return slices.Compact(tables), nil
}

// Abort2PC discards a prepared 2PC transaction intent and releases tentative locks.
func (e *Engine) Abort2PC(txnID string) error {
	key := encodePrepareIntentKey(txnID)
	raw, cl, err := e.Get(key)
	var rows []PendingRow
	if err == nil {
		rows, _, _ = unmarshal2PCIntent(raw)
		if cl != nil {
			_ = cl.Close()
		}
	}
	_ = e.Delete(key)
	e.release2PCLocks(txnID, rows)
	return nil
}

func (e *Engine) release2PCLocks(txnID string, rows []PendingRow) {
	if len(rows) == 0 {
		for si := range e.tpcShards {
			s := &e.tpcShards[si]
			s.mu.Lock()
			for k, h := range s.m {
				if h == txnID {
					delete(s.m, k)
				}
			}
			s.mu.Unlock()
		}
		return
	}
	for _, r := range rows {
		si := StripeForKey(r.TableID, r.PKBytes) & 63
		lk := tpcRowLockKey(r.TableID, r.PKBytes)
		s := &e.tpcShards[si]
		s.mu.Lock()
		if s.m[lk] == txnID {
			delete(s.m, lk)
		}
		s.mu.Unlock()
	}
}
