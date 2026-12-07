package storage

import "github.com/cockroachdb/pebble"

const (
	rowCacheShards     = 256
	rowCacheWays       = 4
	maxCachedPayloadSz = 2048
)

// ExistsRow checks whether a visible (non-tombstone) row exists at readTS without copying payload bytes.
func (e *Engine) ExistsRow(tableID uint32, pkBytes []byte, readTS uint64) (bool, error) {
	epoch := e.getTableEpoch(tableID)
	if found, hit := e.rowCache.Contains(tableID, pkBytes, readTS, epoch); hit {
		return found, nil
	}
	_, found, err := e.scanRowAndCache(tableID, pkBytes, readTS, epoch, nil, false)
	return found, err
}

// GetRawRowInto retrieves the visible row payload at readTS using the MVCC point cache when possible.
func (e *Engine) GetRawRowInto(tableID uint32, pkBytes []byte, readTS uint64, dst []byte) ([]byte, bool, error) {
	epoch := e.getTableEpoch(tableID)
	if out, found, hit := e.rowCache.Get(tableID, pkBytes, readTS, epoch, dst); hit {
		return out, found, nil
	}
	return e.scanRowAndCache(tableID, pkBytes, readTS, epoch, dst, true)
}

func (e *Engine) scanRowAndCache(tableID uint32, pkBytes []byte, readTS uint64, epoch uint32, dst []byte, copyVal bool) ([]byte, bool, error) {
	s := StripeForKey(tableID, pkBytes)
	seq1 := e.stripes[s].seq.Load()

	var prefixBuf [64]byte
	var upperBuf [64]byte
	var seekBuf [72]byte
	prefix := EncodeRowPrefixInto(prefixBuf[:0], tableID, pkBytes)
	upper := PrefixUpperBoundInto(upperBuf[:0], prefix)

	iter, err := e.NewIter(&pebble.IterOptions{
		LowerBound: prefix,
		UpperBound: upper,
	})
	if err != nil {
		return nil, false, err
	}
	defer iter.Close()

	seekKey := EncodeTableRowKeyInto(seekBuf[:0], tableID, pkBytes, readTS)
	if !iter.SeekGE(seekKey) {
		if seq1&1 == 0 && e.stripes[s].seq.Load() == seq1 && !iter.First() {
			e.rowCache.Put(tableID, pkBytes, 0, epoch, nil, true, true)
		}
		return nil, false, nil
	}

	val := iter.Value()
	recTS, tsErr := ExtractTimestampFromKey(iter.Key())
	isTombstone := len(val) == 1 && val[0] == TagTombstone
	if tsErr == nil && seq1&1 == 0 && e.stripes[s].seq.Load() == seq1 {
		e.rowCache.Put(tableID, pkBytes, recTS, epoch, val, isTombstone, true)
	}
	if isTombstone {
		return nil, false, nil
	}
	if !copyVal {
		return nil, true, nil
	}
	return append(dst[:0], val...), true, nil
}

// PutCommittedRow atomically commits a single non-indexed row directly to Pebble and updates rowCache.
func (e *Engine) PutCommittedRow(tableID uint32, pkBytes, payload []byte, clock *Clock) error {
	if e.IsReadOnlyReplica() {
		return ErrReadOnlyReplica
	}
	guard := e.getPKGuard(tableID)
	s := StripeForKey(tableID, pkBytes)
	e.lockStripe(s)
	_, _, err := e.writeCommittedRowLocked(s, tableID, pkBytes, payload, false, clock, guard)
	e.unlockStripe(s)
	return err
}

// PutCommittedRowIfAbsent atomically checks primary key non-existence and commits a new row under the stripe lock.
func (e *Engine) PutCommittedRowIfAbsent(tableID uint32, pkBytes, payload []byte, clock *Clock) error {
	_, _, _, err := e.PutCommittedRowIfAbsentVer(tableID, pkBytes, payload, clock)
	return err
}

// PutCommittedRowIfAbsentVer atomically checks PK non-existence, commits under stripe lock, and returns (prevSeq, newSeq, commitTS, err).
func (e *Engine) PutCommittedRowIfAbsentVer(tableID uint32, pkBytes, payload []byte, clock *Clock) (uint64, uint64, uint64, error) {
	if e.IsReadOnlyReplica() {
		return 0, 0, 0, ErrReadOnlyReplica
	}
	guard := e.getPKGuard(tableID)
	s := StripeForKey(tableID, pkBytes)
	e.lockStripe(s)
	if guard == nil || !guard.isGuaranteedAbsent(pkBytes) {
		if found, err := e.ExistsRow(tableID, pkBytes, clock.Last()); err != nil {
			e.unlockStripe(s)
			return 0, 0, 0, err
		} else if found {
			e.unlockStripe(s)
			return 0, 0, 0, ErrDuplicateKey
		}
	}
	newSeq, ts, err := e.writeCommittedRowLocked(s, tableID, pkBytes, payload, false, clock, guard)
	e.unlockStripe(s)
	if err != nil {
		return 0, 0, 0, err
	}
	return newSeq - 1, newSeq, ts, nil
}

// DeleteCommittedRowIfExists atomically checks primary key existence and commits a tombstone under the stripe lock.
func (e *Engine) DeleteCommittedRowIfExists(tableID uint32, pkBytes []byte, clock *Clock) (bool, error) {
	if e.IsReadOnlyReplica() {
		return false, ErrReadOnlyReplica
	}
	s := StripeForKey(tableID, pkBytes)
	e.lockStripe(s)
	if found, err := e.ExistsRow(tableID, pkBytes, clock.Last()); err != nil {
		e.unlockStripe(s)
		return false, err
	} else if !found {
		e.unlockStripe(s)
		return false, nil
	}
	_, _, err := e.writeCommittedRowLocked(s, tableID, pkBytes, TombstoneValue, true, clock, nil)
	e.unlockStripe(s)
	return err == nil, err
}

func (e *Engine) writeCommittedRowLocked(s uint32, tableID uint32, pkBytes, val []byte, deleted bool, clock *Clock, guard *pkTableGuard) (uint64, uint64, error) {
	e.stripes[s].seq.Add(1)
	e.markColSnapDirty(tableID)
	commitTS := clock.Now()
	var keyBuf [72]byte
	k := EncodeTableRowKeyInto(keyBuf[:0], tableID, pkBytes, commitTS)
	err := e.commitSingleKey(k, val)
	var newSeq uint64
	if err == nil {
		epoch := e.getTableEpoch(tableID)
		e.rowCache.Put(tableID, pkBytes, commitTS, epoch, val, deleted, false)
		if guard != nil && !deleted {
			guard.observeKey(pkBytes)
		}
		newSeq = e.noteTableWrite(tableID, commitTS)
		e.recordCDC(tableID, pkBytes, val, deleted, commitTS)
	}
	e.stripes[s].seq.Add(1)
	return newSeq, commitTS, err
}
