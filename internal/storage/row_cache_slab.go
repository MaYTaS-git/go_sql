package storage

import (
	"bytes"
	"encoding/binary"
	"sync"
	"sync/atomic"
)

type cacheSlot struct {
	hash    uint64
	ringPos uint64
	ts      uint64
	tableID uint32
	epoch   uint32
	tick    atomic.Uint32
	pkLen   uint16
	valLen  uint16
	capLen  uint16
	deleted bool
	valid   bool
	pk      [32]byte
}

type cacheBucket struct {
	ways [rowCacheWays]cacheSlot
}

type rowCacheShard struct {
	mu       sync.RWMutex
	buckets  []cacheBucket
	mask     uint64
	slab     []byte
	ringHead uint64
	clock    atomic.Uint32
	_        [32]byte
}

// shardedRowCache is a 256-shard 4-way set-associative MVCC-safe row cache backed by GC-free slab rings.
type shardedRowCache struct {
	shards [rowCacheShards]rowCacheShard
}

func newShardedRowCache(totalSlots, cacheSizeMB int) *shardedRowCache {
	perShardBuckets := (totalSlots / rowCacheShards) / rowCacheWays
	if perShardBuckets < 16 {
		perShardBuckets = 16
	}
	sz := 16
	for sz*2 <= perShardBuckets {
		sz *= 2
	}
	slabCap := 32 << 10 // 8 MB total at 64MB cache
	switch {
	case cacheSizeMB >= 1024:
		slabCap = 1024 << 10 // 256 MB total slab
	case cacheSizeMB >= 512:
		slabCap = 512 << 10 // 128 MB total slab
	case cacheSizeMB >= 256:
		slabCap = 256 << 10 // 64 MB total slab
	case cacheSizeMB > 64:
		slabCap = 64 << 10 // 16 MB total slab
	}
	c := &shardedRowCache{}
	for i := range c.shards {
		c.shards[i].buckets = make([]cacheBucket, sz)
		c.shards[i].mask = uint64(sz - 1)
		c.shards[i].slab = make([]byte, slabCap)
	}
	return c
}

// Clear resets all cached row slots across every shard cleanly under shard locks.
func (c *shardedRowCache) Clear() {
	if c == nil {
		return
	}
	for i := range c.shards {
		sh := &c.shards[i]
		sh.mu.Lock()
		clear(sh.buckets)
		sh.ringHead = 0
		sh.mu.Unlock()
	}
}

func mix64(x uint64) uint64 {
	x ^= x >> 30
	x *= 0xbf58476d1ce4e5b9
	x ^= x >> 27
	x *= 0x94d049bb133111eb
	return x ^ (x >> 31)
}

func hashRowKey64(tableID uint32, pk []byte) uint64 {
	h := uint64(tableID)*0x9e3779b97f4a7c15 ^ uint64(len(pk))
	if len(pk) == 8 {
		return mix64(h ^ binary.LittleEndian.Uint64(pk))
	}
	i := 0
	for i+8 <= len(pk) {
		h = mix64(h ^ binary.LittleEndian.Uint64(pk[i:i+8]))
		i += 8
	}
	for i < len(pk) {
		h = (h ^ uint64(pk[i])) * 1099511628211
		i++
	}
	return mix64(h)
}

func (c *shardedRowCache) Contains(tableID uint32, pk []byte, readTS uint64, epoch uint32) (found bool, hit bool) {
	_, found, hit = c.lookup(tableID, pk, readTS, epoch, nil, false)
	return found, hit
}

func (c *shardedRowCache) Get(tableID uint32, pk []byte, readTS uint64, epoch uint32, dst []byte) (out []byte, found bool, hit bool) {
	return c.lookup(tableID, pk, readTS, epoch, dst, true)
}

func matchSlotPK(sl *cacheSlot, h uint64, tableID uint32, pk []byte) bool {
	if !sl.valid || sl.hash != h || sl.tableID != tableID || int(sl.pkLen) != len(pk) {
		return false
	}
	if len(pk) == 8 {
		return binary.LittleEndian.Uint64(sl.pk[:8]) == binary.LittleEndian.Uint64(pk)
	}
	return bytes.Equal(sl.pk[:sl.pkLen], pk)
}

func (c *shardedRowCache) lookup(tableID uint32, pk []byte, readTS uint64, epoch uint32, dst []byte, copyVal bool) (out []byte, found bool, hit bool) {
	if c == nil || len(pk) > 32 {
		return nil, false, false
	}
	h := hashRowKey64(tableID, pk)
	sh := &c.shards[h&(rowCacheShards-1)]
	sh.mu.RLock()
	b := &sh.buckets[(h>>8)&sh.mask]
	slabCap := uint64(len(sh.slab))
	for i := range b.ways {
		sl := &b.ways[i]
		if sl.epoch == epoch && sl.ts <= readTS && matchSlotPK(sl, h, tableID, pk) {
			curClock := sh.clock.Load()
			if sl.tick.Load() != curClock {
				sl.tick.Store(curClock)
			}
			if sl.deleted {
				sh.mu.RUnlock()
				return nil, false, true
			}
			if sh.ringHead-sl.ringPos <= slabCap {
				off := int(sl.ringPos % slabCap)
				if off+int(sl.valLen) <= len(sh.slab) {
					if copyVal {
						out = append(dst[:0], sh.slab[off:off+int(sl.valLen)]...)
					}
					sh.mu.RUnlock()
					return out, true, true
				}
			}
		}
	}
	sh.mu.RUnlock()
	return nil, false, false
}

func (c *shardedRowCache) Put(tableID uint32, pk []byte, ts uint64, epoch uint32, payload []byte, deleted bool, ifNewerOnly bool) {
	if c == nil || len(pk) > 32 || (!deleted && len(payload) > maxCachedPayloadSz) {
		if c != nil && len(pk) <= 32 {
			c.invalidate(tableID, pk)
		}
		return
	}
	h := hashRowKey64(tableID, pk)
	sh := &c.shards[h&(rowCacheShards-1)]
	sh.mu.Lock()
	nowTick := sh.clock.Add(1)
	putSlotLocked(sh, h, tableID, ts, epoch, pk, payload, deleted, ifNewerOnly, nowTick)
	sh.mu.Unlock()
}

func putSlotLocked(sh *rowCacheShard, h uint64, tableID uint32, ts uint64, epoch uint32, pk, payload []byte, deleted, ifNewerOnly bool, nowTick uint32) {
	b := &sh.buckets[(h>>8)&sh.mask]
	targetIdx := -1
	victimIdx := 0
	minTick := ^uint32(0)
	sameSlot := false
	for i := range b.ways {
		sl := &b.ways[i]
		if matchSlotPK(sl, h, tableID, pk) {
			if ifNewerOnly && sl.epoch == epoch && sl.ts >= ts {
				return
			}
			targetIdx = i
			sameSlot = true
			break
		}
		if !sl.valid && targetIdx < 0 {
			targetIdx = i
		} else if t := sl.tick.Load(); t < minTick {
			minTick = t
			victimIdx = i
		}
	}
	if targetIdx < 0 {
		targetIdx = victimIdx
	}
	sl := &b.ways[targetIdx]
	sl.hash = h
	sl.tableID = tableID
	sl.epoch = epoch
	sl.ts = ts
	sl.tick.Store(nowTick)
	sl.pkLen = uint16(len(pk))
	wasDeleted := sl.deleted
	sl.deleted = deleted
	sl.valid = true
	copy(sl.pk[:], pk)
	if !deleted && len(payload) > 0 {
		slabCap := uint64(len(sh.slab))
		if sameSlot && !wasDeleted && int(sl.capLen) >= len(payload) && sh.ringHead-sl.ringPos <= slabCap {
			off := int(sl.ringPos % slabCap)
			if off+len(payload) <= len(sh.slab) {
				copy(sh.slab[off:off+len(payload)], payload)
				sl.valLen = uint16(len(payload))
				return
			}
		}
		rem := slabCap - (sh.ringHead % slabCap)
		if uint64(len(payload)) > rem {
			sh.ringHead += rem
		}
		pos := sh.ringHead
		off := int(pos % slabCap)
		copy(sh.slab[off:off+len(payload)], payload)
		sh.ringHead = pos + uint64(len(payload))
		sl.ringPos = pos
		sl.valLen = uint16(len(payload))
		sl.capLen = uint16(len(payload))
	} else {
		sl.ringPos = sh.ringHead
		sl.valLen = 0
		sl.capLen = 0
	}
}

func invalidateLocked(sh *rowCacheShard, h uint64, tableID uint32, pk []byte) {
	b := &sh.buckets[(h>>8)&sh.mask]
	for i := range b.ways {
		sl := &b.ways[i]
		if matchSlotPK(sl, h, tableID, pk) {
			sl.valid = false
		}
	}
}

func (c *shardedRowCache) invalidate(tableID uint32, pk []byte) {
	h := hashRowKey64(tableID, pk)
	sh := &c.shards[h&(rowCacheShards-1)]
	sh.mu.Lock()
	invalidateLocked(sh, h, tableID, pk)
	sh.mu.Unlock()
}
