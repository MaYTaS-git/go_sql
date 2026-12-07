package executor

import (
	"sync"
	"sync/atomic"
)

const (
	defaultColCacheMaxBytes = 512 * 1024 * 1024 // 512 MiB default RAM budget
	numColCacheShards       = 32
)

type colCacheShard struct {
	mu     sync.RWMutex
	tables map[colCacheKey]*cachedTableSnapshot
}

func (c *ColumnCache) shardFor(key colCacheKey) *colCacheShard {
	h := uint32(key.engineID)*2654435761 ^ key.tableID*2246822519
	return &c.shards[h&(numColCacheShards-1)]
}

// SetMaxBytes updates the global memory ceiling in bytes for ColumnCache LRU eviction.
func (c *ColumnCache) SetMaxBytes(maxBytes int64) {
	if c == nil {
		return
	}
	if maxBytes < 64*1024 {
		maxBytes = 64 * 1024
	}
	c.maxBytes.Store(maxBytes)
	c.evictLRUOverBudget(colCacheKey{})
}

// TotalBytes returns the current estimated RAM bytes retained in ColumnCache.
func (c *ColumnCache) TotalBytes() int64 {
	if c == nil {
		return 0
	}
	return c.totalBytes.Load()
}

func chunkMemBytes(ch cachedChunk) int64 {
	var sum int64 = 64
	for i := range ch.Cols {
		col := &ch.Cols[i]
		sum += int64(cap(col.Nulls))
		sum += int64(cap(col.Int64s)) * 8
		sum += int64(cap(col.Float64s)) * 8
		sum += int64(cap(col.Bools))
		sum += int64(cap(col.Strings)) * 16
		sum += int64(cap(col.StrArena))
	}
	return sum
}

func chunksMemBytes(chunks []cachedChunk) int64 {
	var sum int64
	for i := range chunks {
		sum += chunkMemBytes(chunks[i])
	}
	return sum
}

func (c *ColumnCache) touchSnapshot(snap *cachedTableSnapshot) {
	if snap == nil {
		return
	}
	cur := c.tick.Load()
	if cur-snap.lastAccess.Load() > 8 {
		snap.lastAccess.Store(c.tick.Add(1))
	}
}

func (c *ColumnCache) evictLRUOverBudget(protect colCacheKey) {
	if c == nil {
		return
	}
	limit := c.maxBytes.Load()
	if c.totalBytes.Load() <= limit {
		return
	}
	if !c.evicting.CompareAndSwap(false, true) {
		return
	}
	defer c.evicting.Store(false)

	for c.totalBytes.Load() > limit {
		var victimShard int = -1
		var victimKey colCacheKey
		var oldestTick int64 = 1<<62 - 1

		for si := 0; si < numColCacheShards; si++ {
			sh := &c.shards[si]
			sh.mu.RLock()
			for k, s := range sh.tables {
				if k == protect {
					continue
				}
				la := s.lastAccess.Load()
				if la < oldestTick {
					oldestTick = la
					victimKey = k
					victimShard = si
				}
			}
			sh.mu.RUnlock()
		}
		if victimShard < 0 {
			// Only protected table remains; evict it if single table itself exceeds budget.
			if protect != (colCacheKey{}) {
				sh := c.shardFor(protect)
				sh.mu.Lock()
				if old, ok := sh.tables[protect]; ok && c.totalBytes.Load() > limit {
					c.totalBytes.Add(-old.approxBytes)
					delete(sh.tables, protect)
				}
				sh.mu.Unlock()
			}
			break
		}
		sh := &c.shards[victimShard]
		sh.mu.Lock()
		if old, ok := sh.tables[victimKey]; ok {
			c.totalBytes.Add(-old.approxBytes)
			delete(sh.tables, victimKey)
		}
		sh.mu.Unlock()
	}
}

var _ = atomic.Int64{}
