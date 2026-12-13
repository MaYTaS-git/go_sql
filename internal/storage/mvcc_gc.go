package storage

import (
	"bytes"
	"time"

	"github.com/cockroachdb/pebble"
)

// SafeGCWatermark returns a timestamp safe for MVCC version pruning without affecting active snapshots.
func (e *Engine) SafeGCWatermark(clock *Clock, retention time.Duration) uint64 {
	if e == nil || clock == nil {
		return 0
	}
	now := clock.Last()
	retNs := uint64(retention)
	var wm uint64
	if now > retNs {
		wm = now - retNs
	}
	if minExp, ok := e.oldestExplicitReadTS(); ok && (wm == 0 || minExp <= wm) {
		if minExp > 0 {
			wm = minExp - 1
		} else {
			wm = 0
		}
	}
	return wm
}

// VacuumTableMVCC deletes superseded primary row and secondary index MVCC keys strictly older than safeTS.
func (e *Engine) VacuumTableMVCC(tableID uint32, safeTS uint64, batchCap int) (int, error) {
	if e == nil || safeTS == 0 {
		return 0, nil
	}
	if batchCap <= 0 {
		batchCap = 4096
	}
	d1, err := e.vacuumPrefixMVCC(EncodeTablePrefix(tableID), EncodeTableUpperBound(tableID), false, safeTS, batchCap)
	if err != nil {
		return d1, err
	}
	d2, err := e.vacuumPrefixMVCC(EncodeIndexTablePrefix(tableID), EncodeIndexTableUpperBound(tableID), true, safeTS, batchCap)
	return d1 + d2, err
}

func (e *Engine) vacuumPrefixMVCC(lower, upper []byte, isIndex bool, safeTS uint64, batchCap int) (int, error) {
	iter, err := e.NewIter(&pebble.IterOptions{LowerBound: lower, UpperBound: upper})
	if err != nil {
		return 0, err
	}
	var delArena []byte
	var delLens []int
	var curKey []byte
	var sawKeptAtSafe bool

	for iter.First(); iter.Valid(); iter.Next() {
		ik := iter.Key()
		if len(ik) < 14 {
			continue
		}
		ts, tErr := ExtractTimestampFromKey(ik)
		if tErr != nil || ts > safeTS {
			continue
		}
		var base []byte
		if isIndex {
			if len(ik) <= 8 {
				continue
			}
			base = ik[:len(ik)-8]
		} else {
			base = ik[6 : len(ik)-8]
		}
		if !bytes.Equal(curKey, base) {
			curKey = append(curKey[:0], base...)
			val := iter.Value()
			if len(val) == 1 && val[0] == TagTombstone {
				sawKeptAtSafe = false
				delArena = append(delArena, ik...)
				delLens = append(delLens, len(ik))
			} else {
				sawKeptAtSafe = true
				continue
			}
		} else if !sawKeptAtSafe {
			// Prior visible version at safeTS was a tombstone: remove older versions too.
			delArena = append(delArena, ik...)
			delLens = append(delLens, len(ik))
		} else {
			// Strictly older superseded version below an already-retained <= safeTS version.
			delArena = append(delArena, ik...)
			delLens = append(delLens, len(ik))
		}
		if len(delLens) >= batchCap {
			break
		}
	}
	_ = iter.Close()
	if len(delLens) == 0 {
		return 0, nil
	}
	b := e.NewBatchWithSize(len(delArena) + len(delLens)*8)
	if b == nil {
		return 0, nil
	}
	defer b.Close()
	off := 0
	for _, kl := range delLens {
		if err := b.Delete(delArena[off:off+kl], nil); err != nil {
			return 0, err
		}
		off += kl
	}
	if err := e.ApplyBatch(b); err != nil {
		return 0, err
	}
	return len(delLens), nil
}
