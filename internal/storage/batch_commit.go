package storage

import (
	"bytes"
	"encoding/binary"
	"fmt"
	"math/bits"
	"slices"

	"github.com/cockroachdb/pebble"
	"gosql/pkg/logger"
)

type pebbleLogger struct{}

func (l *pebbleLogger) Infof(format string, args ...any) {
	logger.Debug("Pebble: "+format, args...)
}

func (l *pebbleLogger) Fatalf(format string, args ...any) {
	logger.Error("Pebble Fatal: "+format, args...)
}

// BatchRow represents a pre-encoded row mutation for direct batch commit without Txn staging overhead.
type BatchRow struct {
	PKBytes  []byte
	Payload  []byte
	IsDelete bool
}

// IsInMemory reports whether this engine instance uses a volatile memory VFS without persistent disk WAL.
func (e *Engine) IsInMemory() bool {
	return e.isMem
}

// CommitDirectBatch validates absence (when checkAbsent), acquires stripe locks via stack bitset,
// applies all rows in one Pebble batch, populates rowCache & CDC, and returns (prevSeq, newSeq, commitTS, err).
func (e *Engine) CommitDirectBatch(tableID uint32, rows []BatchRow, checkAbsent bool, clock *Clock) (uint64, uint64, uint64, error) {
	if len(rows) == 0 {
		seq, ts := e.TableVersion(tableID)
		return seq, seq, ts, nil
	}

	var stripeMask [16]uint64
	for i := range rows {
		s := StripeForKey(tableID, rows[i].PKBytes)
		stripeMask[s>>6] |= uint64(1) << (s & 63)
	}

	for w := 0; w < len(stripeMask); w++ {
		m := stripeMask[w]
		for m != 0 {
			b := bits.TrailingZeros64(m)
			s := uint32(w*64 + b)
			e.lockStripe(s)
			e.stripeSeq[s].Add(1)
			m &= m - 1
		}
	}
	unlockAll := func() {
		for w := len(stripeMask) - 1; w >= 0; w-- {
			m := stripeMask[w]
			for m != 0 {
				b := bits.Len64(m) - 1
				s := uint32(w*64 + b)
				e.stripeSeq[s].Add(1)
				e.unlockStripe(s)
				m &^= uint64(1) << b
			}
		}
	}

	guard := e.getPKGuard(tableID)
	if checkAbsent {
		if err := e.checkBatchAbsentLocked(tableID, rows, clock.Last(), guard); err != nil {
			unlockAll()
			return 0, 0, 0, err
		}
	}

	commitTS := clock.Now()
	batch := e.NewBatch()
	if batch == nil {
		unlockAll()
		return 0, 0, 0, fmt.Errorf("storage engine is closed")
	}
	defer batch.Close()

	var keyBuf [72]byte
	for i := range rows {
		r := &rows[i]
		k := EncodeTableRowKeyInto(keyBuf[:0], tableID, r.PKBytes, commitTS)
		val := r.Payload
		if r.IsDelete {
			val = TombstoneValue
		}
		if err := batch.Set(k, val, nil); err != nil {
			unlockAll()
			return 0, 0, 0, err
		}
	}
	e.markColSnapDirtyInBatch(tableID, batch)

	if err := e.ApplyBatch(batch); err != nil {
		unlockAll()
		return 0, 0, 0, err
	}

	epoch := e.tableEpoch[tableID&4095].Load()
	for i := range rows {
		r := &rows[i]
		val := r.Payload
		if r.IsDelete {
			val = TombstoneValue
		}
		e.rowCache.Put(tableID, r.PKBytes, commitTS, epoch, val, r.IsDelete, false)
		e.recordCDC(tableID, r.PKBytes, val, r.IsDelete, commitTS)
		if guard != nil {
			guard.observeKey(r.PKBytes)
		}
	}
	newSeq := e.noteTableWrite(tableID, commitTS)
	unlockAll()
	return newSeq - 1, newSeq, commitTS, nil
}

func (e *Engine) checkBatchAbsentLocked(tableID uint32, rows []BatchRow, readTS uint64, guard *pkTableGuard) error {
	if guard != nil && guard.all8BatchStrictAscAbsent(rows) {
		return nil
	}
	epoch := e.tableEpoch[tableID&4095].Load()
	var missStack [64]int
	missIdx := missStack[:0]
	for i := range rows {
		pk := rows[i].PKBytes
		if guard != nil && guard.isGuaranteedAbsent(pk) {
			continue
		}
		found, hit := e.rowCache.Contains(tableID, pk, readTS, epoch)
		if hit {
			if found {
				return ErrDuplicateKey
			}
			continue
		}
		missIdx = append(missIdx, i)
	}
	if len(missIdx) == 0 {
		// Verify intra-batch uniqueness when all keys bypassed Pebble via guard.
		if len(rows) > 1 && guard != nil && guard.tracked.Load() {
			if err := checkBatchUniqueOnly(rows); err != nil {
				return err
			}
		}
		return nil
	}
	if len(missIdx) > 1 {
		slices.SortFunc(missIdx, func(a, b int) int {
			return bytes.Compare(rows[a].PKBytes, rows[b].PKBytes)
		})
		for k := 1; k < len(missIdx); k++ {
			if bytes.Equal(rows[missIdx[k-1]].PKBytes, rows[missIdx[k]].PKBytes) {
				return ErrDuplicateKey
			}
		}
	}

	var prefBuf [6]byte
	var upBuf [6]byte
	prefBuf[0] = 't'
	binary.BigEndian.PutUint32(prefBuf[1:5], tableID)
	upBuf[0] = 't'
	binary.BigEndian.PutUint32(upBuf[1:5], tableID)
	upBuf[5] = 1
	iter, err := e.NewIter(&pebble.IterOptions{LowerBound: prefBuf[:5], UpperBound: upBuf[:6]})
	if err != nil {
		return err
	}
	defer iter.Close()

	if !iter.First() {
		return nil
	}

	var seekBuf [72]byte
	for _, idx := range missIdx {
		pk := rows[idx].PKBytes
		seekKey := EncodeRowPrefixInto(seekBuf[:0], tableID, pk)
		if !iter.SeekGE(seekKey) {
			return nil
		}
		for iter.Valid() {
			key := iter.Key()
			if len(key) < 14 {
				iter.Next()
				continue
			}
			kpk := key[6 : len(key)-8]
			if !bytes.Equal(kpk, pk) {
				break
			}
			ts, tsErr := ExtractTimestampFromKey(key)
			if tsErr != nil || !IsVisible(ts, readTS) {
				iter.Next()
				continue
			}
			val := iter.Value()
			if len(val) == 1 && val[0] == TagTombstone {
				break
			}
			return ErrDuplicateKey
		}
	}
	return nil
}

func encodeColDirtyKey(dst []byte, tableID uint32) []byte {
	dst = append(dst[:0], 'c')
	dst = binary.BigEndian.AppendUint32(dst, tableID)
	return append(dst, 2)
}

func (e *Engine) markColSnapDirtyInBatch(tableID uint32, b *pebble.Batch) {
	idx := tableID & 4095
	e.tableIntentSeq[idx].Add(1)
	if e.isMem || b == nil {
		return
	}
	w := idx >> 6
	bit := uint64(1) << (idx & 63)
	if (e.colSavedBits[w].Load() & bit) != 0 {
		e.colSavedBits[w].And(^bit)
		var dk [8]byte
		_ = b.Set(encodeColDirtyKey(dk[:0], tableID), []byte{1}, nil)
	}
}

func (e *Engine) markColSnapDirty(tableID uint32) {
	idx := tableID & 4095
	e.tableIntentSeq[idx].Add(1)
	if e.isMem {
		return
	}
	w := idx >> 6
	bit := uint64(1) << (idx & 63)
	if (e.colSavedBits[w].Load() & bit) != 0 {
		e.colSavedBits[w].And(^bit)
		var dk [8]byte
		_ = e.Set(encodeColDirtyKey(dk[:0], tableID), []byte{1})
	}
}
