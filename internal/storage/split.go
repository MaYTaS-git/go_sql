package storage

import (
	"bytes"
	"encoding/binary"
	"sort"

	"github.com/cockroachdb/pebble"
)

// FindTableSplitKeys computes sorted, non-overlapping MVCC-safe split boundaries
// inside [prefix, upper) for parallel morsel table scans.
// Every boundary falls on a strict primary-key prefix boundary so MVCC versions of
// the same key never split across two workers.
func (e *Engine) FindTableSplitKeys(prefix, upper []byte, targetSplits int) [][]byte {
	if targetSplits < 2 || len(prefix) < 6 {
		return nil
	}

	var candidates [][]byte
	e.mu.RLock()
	closed := e.closed
	db := e.db
	e.mu.RUnlock()
	if closed || db == nil {
		return nil
	}

	// Fast metadata-only split extraction across SSTable boundaries.
	if levels, err := db.SSTables(); err == nil {
		for _, lvl := range levels {
			for _, tbl := range lvl {
				uk := tbl.Largest.UserKey
				if len(uk) > len(prefix)+8 && bytes.Compare(uk, prefix) > 0 && bytes.Compare(uk, upper) < 0 {
					pkPrefix := uk[:len(uk)-8]
					bound := PrefixUpperBound(pkPrefix)
					if len(bound) > 0 && bytes.Compare(bound, prefix) > 0 && bytes.Compare(bound, upper) < 0 {
						candidates = append(candidates, bound)
					}
				}
			}
		}
	}

	if len(candidates) >= targetSplits-1 {
		return pickEvenBoundaries(candidates, targetSplits)
	}

	// Fallback for MemTable / pure in-memory engines: compute O(1) int64 PK interpolation splits.
	iter, err := e.NewIter(&pebble.IterOptions{LowerBound: prefix, UpperBound: upper})
	if err != nil {
		return nil
	}
	defer iter.Close()

	if !iter.First() {
		return nil
	}
	firstKey := bytes.Clone(iter.Key())
	if !iter.Last() {
		return nil
	}
	lastKey := bytes.Clone(iter.Key())

	if len(firstKey) == len(prefix)+8+8 && len(lastKey) == len(prefix)+8+8 {
		minU := binary.BigEndian.Uint64(firstKey[len(prefix) : len(prefix)+8])
		maxU := binary.BigEndian.Uint64(lastKey[len(prefix) : len(prefix)+8])
		if maxU > minU && maxU-minU >= uint64(targetSplits*64) {
			step := (maxU - minU) / uint64(targetSplits)
			splits := make([][]byte, 0, targetSplits-1)
			for i := 1; i < targetSplits; i++ {
				midU := minU + step*uint64(i)
				b := make([]byte, len(prefix)+8)
				copy(b, prefix)
				binary.BigEndian.PutUint64(b[len(prefix):], midU)
				if bytes.Compare(b, prefix) > 0 && bytes.Compare(b, upper) < 0 {
					splits = append(splits, b)
				}
			}
			if len(splits) > 0 {
				return splits
			}
		}
	}
	return splitByByteProbing(iter, prefix, upper, firstKey, lastKey, targetSplits)
}

func splitByByteProbing(iter *pebble.Iterator, prefix, upper, firstKey, lastKey []byte, targetSplits int) [][]byte {
	if len(firstKey) <= len(prefix)+8 || len(lastKey) <= len(prefix)+8 {
		return nil
	}
	firstPK := firstKey[len(prefix) : len(firstKey)-8]
	lastPK := lastKey[len(prefix) : len(lastKey)-8]
	minLen := len(firstPK)
	if len(lastPK) < minLen {
		minLen = len(lastPK)
	}
	diff := 0
	for diff < minLen && firstPK[diff] == lastPK[diff] {
		diff++
	}
	readWin := func(pk []byte) uint64 {
		var buf [8]byte
		for j := 0; j < 8 && diff+j < len(pk); j++ {
			buf[j] = pk[diff+j]
		}
		return binary.BigEndian.Uint64(buf[:])
	}
	loW, hiW := readWin(firstPK), readWin(lastPK)
	if hiW <= loW {
		return nil
	}
	step := (hiW - loW) / uint64(targetSplits)
	if step == 0 {
		return nil
	}
	probe := make([]byte, len(prefix)+diff+8)
	copy(probe, prefix)
	copy(probe[len(prefix):], firstPK[:diff])

	var out [][]byte
	for i := 1; i < targetSplits; i++ {
		w := loW + step*uint64(i)
		binary.BigEndian.PutUint64(probe[len(prefix)+diff:], w)
		if !iter.SeekGE(probe) {
			break
		}
		k := iter.Key()
		if len(k) <= len(prefix)+8 {
			continue
		}
		bound := PrefixUpperBound(k[:len(k)-8])
		if len(bound) > 0 && bytes.Compare(bound, prefix) > 0 && bytes.Compare(bound, upper) < 0 {
			if len(out) == 0 || bytes.Compare(bound, out[len(out)-1]) > 0 {
				out = append(out, bound)
			}
		}
	}
	return out
}

func pickEvenBoundaries(candidates [][]byte, targetSplits int) [][]byte {
	sort.Slice(candidates, func(i, j int) bool {
		return bytes.Compare(candidates[i], candidates[j]) < 0
	})
	uniq := candidates[:0]
	for _, c := range candidates {
		if len(uniq) == 0 || !bytes.Equal(uniq[len(uniq)-1], c) {
			uniq = append(uniq, c)
		}
	}
	if len(uniq) == 0 {
		return nil
	}
	want := targetSplits - 1
	if len(uniq) <= want {
		return uniq
	}
	out := make([][]byte, 0, want)
	for i := 1; i <= want; i++ {
		idx := (i * len(uniq)) / (want + 1)
		if idx < len(uniq) && (len(out) == 0 || !bytes.Equal(out[len(out)-1], uniq[idx])) {
			out = append(out, uniq[idx])
		}
	}
	return out
}
