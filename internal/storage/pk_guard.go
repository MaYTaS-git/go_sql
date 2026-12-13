package storage

import (
	"encoding/binary"
	"sync"
	"sync/atomic"
)

const (
	pkBloomWords = 8192
)

type pkTableGuard struct {
	tableID uint32
	initMu  sync.Mutex
	checked atomic.Bool
	tracked atomic.Bool
	only8   atomic.Bool
	hasMax8 atomic.Bool
	_       [40]byte
	max8    atomic.Uint64
	_       [56]byte
	bloom   *[pkBloomWords]atomic.Uint64
}

func (e *Engine) resetPKGuard(tableID uint32) {
	if ts := e.findTableState(tableID); ts != nil {
		ts.pkGuard.Store(nil)
	}
}

func (e *Engine) getPKGuard(tableID uint32) *pkTableGuard {
	return e.getPKGuardState(e.getTableState(tableID))
}

func (e *Engine) getPKGuardState(ts *tableState) *pkTableGuard {
	tableID := ts.id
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
		g.bloom = new([pkBloomWords]atomic.Uint64)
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
	sc := iterScratchPool.Get().(*iterScratch)
	binary.BigEndian.PutUint32(sc.loBuf[1:5], tableID)
	sc.loBuf[0] = 't'
	binary.BigEndian.PutUint32(sc.hiBuf[1:5], tableID)
	sc.hiBuf[0] = 't'
	sc.hiBuf[5] = 1
	sc.opts.LowerBound = sc.loBuf[:5]
	sc.opts.UpperBound = sc.hiBuf[:6]
	iter, err := e.NewIter(&sc.opts)
	if err != nil {
		sc.release()
		return false, false
	}
	empty := !iter.First()
	_ = iter.Close()
	sc.release()
	return empty, true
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
	if g.bloom == nil {
		return true
	}
	h1, h2 := hashPKDual(pk)
	blk := ((h1 >> 9) & uint64(pkBloomWords/8-1)) << 3
	b0 := h1 & 511
	if (g.bloom[blk+(b0>>6)].Load() & (uint64(1) << (b0 & 63))) == 0 {
		return false
	}
	b1 := (h1 + h2) & 511
	if (g.bloom[blk+(b1>>6)].Load() & (uint64(1) << (b1 & 63))) == 0 {
		return false
	}
	b2 := (h1 + 2*h2) & 511
	return (g.bloom[blk+(b2>>6)].Load() & (uint64(1) << (b2 & 63))) != 0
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

func (g *pkTableGuard) updateMax8(u uint64) {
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
		return
	}
	for {
		cur := g.max8.Load()
		if cur >= u || g.max8.CompareAndSwap(cur, u) {
			break
		}
	}
}

func (g *pkTableGuard) setBloom(pk []byte) {
	if g.bloom == nil {
		return
	}
	h1, h2 := hashPKDual(pk)
	blk := ((h1 >> 9) & uint64(pkBloomWords/8-1)) << 3
	b0 := h1 & 511
	b1 := (h1 + h2) & 511
	b2 := (h1 + 2*h2) & 511
	w0, m0 := blk+(b0>>6), uint64(1)<<(b0&63)
	if (g.bloom[w0].Load() & m0) == 0 {
		g.bloom[w0].Or(m0)
	}
	w1, m1 := blk+(b1>>6), uint64(1)<<(b1&63)
	if (g.bloom[w1].Load() & m1) == 0 {
		g.bloom[w1].Or(m1)
	}
	w2, m2 := blk+(b2>>6), uint64(1)<<(b2&63)
	if (g.bloom[w2].Load() & m2) == 0 {
		g.bloom[w2].Or(m2)
	}
}

func (g *pkTableGuard) observeKey(pk []byte) {
	if g == nil || !g.tracked.Load() {
		return
	}
	if len(pk) == 8 && g.only8.Load() {
		g.updateMax8(binary.BigEndian.Uint64(pk))
	} else if len(pk) != 8 && g.only8.Load() {
		g.only8.Store(false)
	}
	g.setBloom(pk)
}

func (g *pkTableGuard) observeBatch(rows []BatchRow) {
	if g == nil || !g.tracked.Load() || len(rows) == 0 {
		return
	}
	only8 := g.only8.Load()
	var localMax uint64
	has8 := false
	for i := range rows {
		pk := rows[i].PKBytes
		if only8 {
			if len(pk) == 8 {
				u := binary.BigEndian.Uint64(pk)
				if !has8 || u > localMax {
					localMax = u
					has8 = true
				}
			} else {
				only8 = false
				g.only8.Store(false)
			}
		}
		g.setBloom(pk)
	}
	if has8 {
		g.updateMax8(localMax)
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
