package storage

const (
	rowCacheShards     = 256
	rowCacheWays       = 4
	maxCachedPayloadSz = 2048
)

// ExistsRow checks whether a visible (non-tombstone) row exists at readTS without copying payload bytes.
func (e *Engine) ExistsRow(tableID uint32, pkBytes []byte, readTS uint64) (bool, error) {
	epoch := e.getTableEpoch(tableID)
	return e.existsRowWithEpoch(tableID, pkBytes, epoch, readTS, true)
}

func (e *Engine) existsRowWithEpoch(tableID uint32, pkBytes []byte, epoch uint32, readTS uint64, fillCache bool) (bool, error) {
	if found, hit := e.rowCache.Contains(tableID, pkBytes, readTS, epoch); hit {
		return found, nil
	}
	_, found, err := e.scanRowAndCache(tableID, pkBytes, readTS, epoch, nil, false, fillCache)
	return found, err
}

// GetRawRowInto retrieves the visible row payload at readTS using the MVCC point cache when possible.
func (e *Engine) GetRawRowInto(tableID uint32, pkBytes []byte, readTS uint64, dst []byte) ([]byte, bool, error) {
	epoch := e.getTableEpoch(tableID)
	if out, found, hit := e.rowCache.Get(tableID, pkBytes, readTS, epoch, dst); hit {
		return out, found, nil
	}
	return e.scanRowAndCache(tableID, pkBytes, readTS, epoch, dst, true, true)
}

func (e *Engine) scanRowAndCache(tableID uint32, pkBytes []byte, readTS uint64, epoch uint32, dst []byte, copyVal, fillCache bool) ([]byte, bool, error) {
	s := StripeForKey(tableID, pkBytes)
	seq1 := e.stripes[s].seq.Load()

	sc := iterScratchPool.Get().(*iterScratch)
	var prefix, upper []byte
	if 6+len(pkBytes) <= len(sc.loBuf) {
		prefix = EncodeRowPrefixInto(sc.loBuf[:0], tableID, pkBytes)
		upper = PrefixUpperBoundInto(sc.hiBuf[:0], prefix)
	} else {
		prefix = EncodeRowPrefix(tableID, pkBytes)
		upper = PrefixUpperBound(prefix)
	}
	sc.opts.LowerBound = prefix
	sc.opts.UpperBound = upper

	iter, err := e.NewIter(&sc.opts)
	if err != nil {
		sc.release()
		return nil, false, err
	}

	if !iter.First() {
		_ = iter.Close()
		sc.release()
		if fillCache && seq1&1 == 0 && e.stripes[s].seq.Load() == seq1 {
			e.rowCache.Put(tableID, pkBytes, 0, epoch, nil, true, true)
		}
		return nil, false, nil
	}

	recTS, tsErr := ExtractTimestampFromKey(iter.Key())
	if tsErr != nil || !IsVisible(recTS, readTS) {
		var seekKey []byte
		if 14+len(pkBytes) <= len(sc.seekBuf) {
			seekKey = EncodeTableRowKeyInto(sc.seekBuf[:0], tableID, pkBytes, readTS)
		} else {
			seekKey = EncodeTableRowKey(tableID, pkBytes, readTS)
		}
		if !iter.SeekGE(seekKey) {
			_ = iter.Close()
			sc.release()
			return nil, false, nil
		}
		recTS, tsErr = ExtractTimestampFromKey(iter.Key())
	}

	val := iter.Value()
	isTombstone := len(val) == 1 && val[0] == TagTombstone
	if fillCache && tsErr == nil && seq1&1 == 0 && e.stripes[s].seq.Load() == seq1 {
		e.rowCache.Put(tableID, pkBytes, recTS, epoch, val, isTombstone, true)
	}
	if isTombstone {
		_ = iter.Close()
		sc.release()
		return nil, false, nil
	}
	var out []byte
	if copyVal {
		out = append(dst[:0], val...)
	}
	_ = iter.Close()
	sc.release()
	if !copyVal {
		return nil, true, nil
	}
	return out, true, nil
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
	ts := e.getTableState(tableID)
	guard := e.getPKGuardState(ts)
	epoch := ts.epoch.Load()
	s := StripeForKey(tableID, pkBytes)
	e.lockStripe(s)
	if guard == nil || !guard.isGuaranteedAbsent(pkBytes) {
		if found, err := e.existsRowWithEpoch(tableID, pkBytes, epoch, clock.Last(), false); err != nil {
			e.unlockStripe(s)
			return 0, 0, 0, err
		} else if found {
			e.unlockStripe(s)
			return 0, 0, 0, ErrDuplicateKey
		}
	}
	newSeq, commitTS, err := e.writeCommittedRowLockedState(s, ts, pkBytes, payload, false, clock, guard)
	e.unlockStripe(s)
	if err != nil {
		return 0, 0, 0, err
	}
	return newSeq - 1, newSeq, commitTS, nil
}

// DeleteCommittedRowIfExists atomically checks primary key existence and commits a tombstone under the stripe lock.
func (e *Engine) DeleteCommittedRowIfExists(tableID uint32, pkBytes []byte, clock *Clock) (bool, error) {
	if e.IsReadOnlyReplica() {
		return false, ErrReadOnlyReplica
	}
	ts := e.getTableState(tableID)
	epoch := ts.epoch.Load()
	s := StripeForKey(tableID, pkBytes)
	e.lockStripe(s)
	if found, err := e.existsRowWithEpoch(tableID, pkBytes, epoch, clock.Last(), false); err != nil {
		e.unlockStripe(s)
		return false, err
	} else if !found {
		e.unlockStripe(s)
		return false, nil
	}
	_, _, err := e.writeCommittedRowLockedState(s, ts, pkBytes, TombstoneValue, true, clock, nil)
	e.unlockStripe(s)
	return err == nil, err
}

func (e *Engine) writeCommittedRowLocked(s uint32, tableID uint32, pkBytes, val []byte, deleted bool, clock *Clock, guard *pkTableGuard) (uint64, uint64, error) {
	return e.writeCommittedRowLockedState(s, e.getTableState(tableID), pkBytes, val, deleted, clock, guard)
}

func (e *Engine) writeCommittedRowLockedState(s uint32, ts *tableState, pkBytes, val []byte, deleted bool, clock *Clock, guard *pkTableGuard) (uint64, uint64, error) {
	e.stripes[s].seq.Add(1)
	e.markColSnapDirtyState(ts)
	commitTS := clock.Now()
	var keyBuf [72]byte
	var k []byte
	if 14+len(pkBytes) <= len(keyBuf) {
		k = EncodeTableRowKeyInto(keyBuf[:0], ts.id, pkBytes, commitTS)
	} else {
		k = EncodeTableRowKey(ts.id, pkBytes, commitTS)
	}
	err := e.commitSingleKey(k, val)
	var newSeq uint64
	if err == nil {
		epoch := ts.epoch.Load()
		e.rowCache.Put(ts.id, pkBytes, commitTS, epoch, val, deleted, false)
		if guard != nil && !deleted {
			guard.observeKey(pkBytes)
		}
		newSeq = ts.noteWrite(commitTS)
		e.recordCDC(ts.id, pkBytes, val, deleted, commitTS)
	}
	e.stripes[s].seq.Add(1)
	return newSeq, commitTS, err
}
