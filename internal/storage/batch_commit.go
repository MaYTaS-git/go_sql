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
	if e.IsReadOnlyReplica() {
		return 0, 0, 0, ErrReadOnlyReplica
	}
	if len(rows) == 0 {
		seq, ts := e.TableVersion(tableID)
		return seq, seq, ts, nil
	}

	var stripeMask [32]uint64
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
			e.stripes[s].seq.Add(1)
			m &= m - 1
		}
	}
	unlockAll := func() {
		for w := len(stripeMask) - 1; w >= 0; w-- {
			m := stripeMask[w]
			for m != 0 {
				b := bits.Len64(m) - 1
				s := uint32(w*64 + b)
				e.stripes[s].seq.Add(1)
				e.unlockStripe(s)
				m &^= uint64(1) << b
			}
		}
	}

	ts := e.getTableState(tableID)
	guard := e.getPKGuardState(ts)
	if checkAbsent {
		if err := e.checkBatchAbsentLocked(ts, rows, clock.Last(), guard); err != nil {
			unlockAll()
			return 0, 0, 0, err
		}
	}

	commitTS := clock.Now()
	estSz := 32
	for i := range rows {
		vLen := len(TombstoneValue)
		if !rows[i].IsDelete {
			vLen = len(rows[i].Payload)
		}
		estSz += 18 + len(rows[i].PKBytes) + vLen
	}
	batch := e.NewBatchWithSize(estSz)
	if batch == nil {
		unlockAll()
		return 0, 0, 0, fmt.Errorf("storage engine is closed")
	}
	defer batch.Close()

	for i := range rows {
		r := &rows[i]
		val := r.Payload
		if r.IsDelete {
			val = TombstoneValue
		}
		op := batch.SetDeferred(14+len(r.PKBytes), len(val))
		EncodeTableRowKeyInto(op.Key[:0], tableID, r.PKBytes, commitTS)
		copy(op.Value, val)
		if err := op.Finish(); err != nil {
			unlockAll()
			return 0, 0, 0, err
		}
	}
	e.markColSnapDirtyInBatchState(ts, batch)

	if err := e.ApplyBatch(batch); err != nil {
		unlockAll()
		return 0, 0, 0, err
	}

	epoch := ts.epoch.Load()
	e.rowCache.PutBatch(tableID, commitTS, epoch, rows)
	if guard != nil {
		guard.observeBatch(rows)
	}
	e.recordCDCRowBatch(tableID, rows, commitTS)
	newSeq := ts.noteWrite(commitTS)
	unlockAll()
	return newSeq - 1, newSeq, commitTS, nil
}

func (e *Engine) checkBatchAbsentLocked(ts *tableState, rows []BatchRow, readTS uint64, guard *pkTableGuard) error {
	if guard != nil && guard.all8BatchStrictAscAbsent(rows) {
		return nil
	}
	tableID := ts.id
	epoch := ts.epoch.Load()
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
		if len(rows) > 1 && guard != nil && guard.tracked.Load() {
			if err := checkBatchUniqueOnly(rows); err != nil {
				return err
			}
		}
		return nil
	}
	if len(missIdx) < len(rows) && len(rows) > 1 {
		if err := checkBatchUniqueOnly(rows); err != nil {
			return err
		}
	}
	if len(missIdx) > 1 {
		sorted := true
		for k := 1; k < len(missIdx); k++ {
			c := bytes.Compare(rows[missIdx[k-1]].PKBytes, rows[missIdx[k]].PKBytes)
			if c == 0 {
				return ErrDuplicateKey
			}
			if c > 0 {
				sorted = false
				break
			}
		}
		if !sorted {
			slices.SortFunc(missIdx, func(a, b int) int {
				return bytes.Compare(rows[a].PKBytes, rows[b].PKBytes)
			})
			for k := 1; k < len(missIdx); k++ {
				if bytes.Equal(rows[missIdx[k-1]].PKBytes, rows[missIdx[k]].PKBytes) {
					return ErrDuplicateKey
				}
			}
		}
	}

	minPK := rows[missIdx[0]].PKBytes
	maxPK := rows[missIdx[len(missIdx)-1]].PKBytes
	sc := iterScratchPool.Get().(*iterScratch)
	var lo, hi []byte
	if 6+len(minPK) <= len(sc.loBuf) {
		lo = EncodeRowPrefixInto(sc.loBuf[:0], tableID, minPK)
	} else {
		lo = EncodeRowPrefix(tableID, minPK)
	}
	if 6+len(maxPK) <= len(sc.hiBuf) {
		hiPref := EncodeRowPrefixInto(sc.hiBuf[:0], tableID, maxPK)
		hi = PrefixUpperBoundInto(sc.hiBuf[len(hiPref):len(hiPref)], hiPref)
		if hi == nil {
			hi = EncodeTableUpperBound(tableID)
		}
	} else {
		hi = PrefixUpperBound(EncodeRowPrefix(tableID, maxPK))
		if hi == nil {
			hi = EncodeTableUpperBound(tableID)
		}
	}
	sc.opts.LowerBound = lo
	sc.opts.UpperBound = hi
	iter, err := e.NewIter(&sc.opts)
	if err != nil {
		sc.release()
		return err
	}
	defer func() {
		_ = iter.Close()
		sc.release()
	}()

	for _, idx := range missIdx {
		pk := rows[idx].PKBytes
		var seekKey []byte
		if 6+len(pk) <= len(sc.seekBuf) {
			seekKey = EncodeRowPrefixInto(sc.seekBuf[:0], tableID, pk)
		} else {
			seekKey = EncodeRowPrefix(tableID, pk)
		}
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
			tsVal, tsErr := ExtractTimestampFromKey(key)
			if tsErr != nil || !IsVisible(tsVal, readTS) {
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
	e.markColSnapDirtyInBatchState(e.getTableState(tableID), b)
}

func (e *Engine) markColSnapDirtyInBatchState(ts *tableState, b *pebble.Batch) {
	ts.intentSeq.Add(1)
	if e.isMem || b == nil {
		return
	}
	if ts.colSaved.Load() && ts.colSaved.Swap(false) {
		var dk [8]byte
		_ = b.Set(encodeColDirtyKey(dk[:0], ts.id), []byte{1}, nil)
	}
}

func (e *Engine) markColSnapDirty(tableID uint32) {
	e.markColSnapDirtyState(e.getTableState(tableID))
}

func (e *Engine) markColSnapDirtyState(ts *tableState) {
	ts.intentSeq.Add(1)
	if e.isMem {
		return
	}
	if ts.colSaved.Load() && ts.colSaved.Swap(false) {
		var dk [8]byte
		_ = e.Set(encodeColDirtyKey(dk[:0], ts.id), []byte{1})
	}
}
