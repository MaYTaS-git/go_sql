package storage

import (
	"bytes"
	"encoding/binary"
	"slices"
	"sync"
	"sync/atomic"

	"github.com/cockroachdb/pebble"
)

const (
	pkBloomWords = 8192
	pkBloomMask  = uint64(pkBloomWords*64 - 1)
)

type pkTableGuard struct {
	tableID uint32
	initMu  sync.Mutex
	checked atomic.Bool
	tracked atomic.Bool
	only8   atomic.Bool
	hasMax8 atomic.Bool
	max8    atomic.Uint64
	bloom   [pkBloomWords]atomic.Uint64
}

func (e *Engine) resetPKGuard(tableID uint32) {
	if ts := e.findTableState(tableID); ts != nil {
		ts.pkGuard.Store(nil)
	}
}

func (e *Engine) getPKGuard(tableID uint32) *pkTableGuard {
	ts := e.getTableState(tableID)
	g := ts.pkGuard.Load()
	if g == nil {
		cand := &pkTableGuard{tableID: tableID}
		if ts.pkGuard.CompareAndSwap(nil, cand) {
			g = cand
		} else {
			g = ts.pkGuard.Load()
		}
	}
	if g == nil || g.tableID != tableID {
		return nil
	}
	if g.checked.Load() {
		if g.tracked.Load() {
			return g
		}
		return nil
	}

	g.initMu.Lock()
	defer g.initMu.Unlock()
	if g.checked.Load() {
		if g.tracked.Load() {
			return g
		}
		return nil
	}
	empty, ok := e.isTableEmptyOnDisk(tableID)
	if ok && empty {
		g.only8.Store(true)
		g.tracked.Store(true)
	}
	g.checked.Store(true)
	if g.tracked.Load() {
		return g
	}
	return nil
}

func (e *Engine) isTableEmptyOnDisk(tableID uint32) (bool, bool) {
	var prefBuf [6]byte
	var upBuf [6]byte
	prefBuf[0] = 't'
	binary.BigEndian.PutUint32(prefBuf[1:5], tableID)
	upBuf[0] = 't'
	binary.BigEndian.PutUint32(upBuf[1:5], tableID)
	upBuf[5] = 1
	iter, err := e.NewIter(&pebble.IterOptions{LowerBound: prefBuf[:5], UpperBound: upBuf[:6]})
	if err != nil {
		return false, false
	}
	defer iter.Close()
	return !iter.First(), true
}

func hashPKDual(pk []byte) (uint64, uint64) {
	var h1 uint64 = 14695981039346656037
	if len(pk) == 8 {
		v := binary.BigEndian.Uint64(pk)
		x := (v ^ 0x9e3779b97f4a7c15) * 0xbf58476d1ce4e5b9
		x ^= x >> 27
		y := (v + 0x94d049bb133111eb) * 0x94d049bb133111eb
		y ^= y >> 31
		return x, y | 1
	}
	for _, b := range pk {
		h1 ^= uint64(b)
		h1 *= 1099511628211
	}
	h2 := (h1 ^ (h1 >> 30)) * 0xbf58476d1ce4e5b9
	return h1, h2 | 1
}

func (g *pkTableGuard) mightContain(pk []byte) bool {
	h1, h2 := hashPKDual(pk)
	b1 := h1 & pkBloomMask
	if (g.bloom[b1>>6].Load() & (uint64(1) << (b1 & 63))) == 0 {
		return false
	}
	b2 := (h1 + h2) & pkBloomMask
	if (g.bloom[b2>>6].Load() & (uint64(1) << (b2 & 63))) == 0 {
		return false
	}
	b3 := (h1 + 2*h2) & pkBloomMask
	return (g.bloom[b3>>6].Load() & (uint64(1) << (b3 & 63))) != 0
}

func (g *pkTableGuard) isGuaranteedAbsent(pk []byte) bool {
	if g == nil || !g.tracked.Load() {
		return false
	}
	if len(pk) == 8 && g.only8.Load() && g.hasMax8.Load() {
		if binary.BigEndian.Uint64(pk) > g.max8.Load() {
			return true
		}
	}
	return !g.mightContain(pk)
}

func (g *pkTableGuard) observeKey(pk []byte) {
	if g == nil || !g.tracked.Load() {
		return
	}
	if len(pk) == 8 && g.only8.Load() {
		u := binary.BigEndian.Uint64(pk)
		if !g.hasMax8.Load() {
			for {
				cur := g.max8.Load()
				if cur >= u && g.hasMax8.Load() {
					break
				}
				if g.max8.CompareAndSwap(cur, u) {
					g.hasMax8.Store(true)
					break
				}
			}
		} else {
			for {
				cur := g.max8.Load()
				if cur >= u || g.max8.CompareAndSwap(cur, u) {
					break
				}
			}
		}
	} else if len(pk) != 8 && g.only8.Load() {
		g.only8.Store(false)
	}

	h1, h2 := hashPKDual(pk)
	for k := uint64(0); k < 3; k++ {
		bitIdx := (h1 + k*h2) & pkBloomMask
		word := bitIdx >> 6
		mask := uint64(1) << (bitIdx & 63)
		if (g.bloom[word].Load() & mask) == 0 {
			g.bloom[word].Or(mask)
		}
	}
}

func (g *pkTableGuard) all8BatchStrictAscAbsent(rows []BatchRow) bool {
	if g == nil || !g.tracked.Load() || !g.only8.Load() || !g.hasMax8.Load() || len(rows) == 0 {
		return false
	}
	minAccepted := g.max8.Load()
	prev := minAccepted
	for i := range rows {
		pk := rows[i].PKBytes
		if len(pk) != 8 {
			return false
		}
		u := binary.BigEndian.Uint64(pk)
		if u <= prev {
			return false
		}
		prev = u
	}
	return true
}

func checkBatchUniqueOnly(rows []BatchRow) error {
	if len(rows) <= 1 {
		return nil
	}
	var idxStack [64]int
	idxs := idxStack[:0]
	for i := range rows {
		idxs = append(idxs, i)
	}
	slices.SortFunc(idxs, func(a, b int) int {
		return bytes.Compare(rows[a].PKBytes, rows[b].PKBytes)
	})
	for k := 1; k < len(idxs); k++ {
		if bytes.Equal(rows[idxs[k-1]].PKBytes, rows[idxs[k]].PKBytes) {
			return ErrDuplicateKey
		}
	}
	return nil
}

// MaxTableInt64PK seeks the highest persisted 8-byte integer PK for tableID, if any.
func (e *Engine) MaxTableInt64PK(tableID uint32) (int64, bool) {
	if e == nil {
		return 0, false
	}
	prefix := EncodeTablePrefix(tableID)
	upper := EncodeTableUpperBound(tableID)
	iter, err := e.NewIter(&pebble.IterOptions{LowerBound: prefix, UpperBound: upper})
	if err != nil {
		return 0, false
	}
	defer iter.Close()
	if !iter.Last() {
		return 0, false
	}
	key := iter.Key()
	if len(key) < 14 {
		return 0, false
	}
	pk := key[6 : len(key)-8]
	if len(pk) != 8 {
		return 0, false
	}
	v, _, err := DecodeInt64(pk)
	if err != nil {
		return 0, false
	}
	return v, true
}
