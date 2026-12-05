package executor

import (
	"sync"
	"unsafe"

	"gosql/internal/catalog"
	"gosql/internal/storage"
)

const maxCachedTableRowsTotal = 2500000

type cachedColVec struct {
	Nulls    []bool
	Int64s   []int64
	Float64s []float64
	Strings  []string
	Bools    []bool
	StrArena []byte
	Zone     colZoneStats
}

type cachedChunk struct {
	Length int
	Cols   []cachedColVec
}

type colCacheKey struct {
	engineID uint64
	tableID  uint32
}

type cachedTableSnapshot struct {
	engineID  uint64
	tableID   uint32
	commitSeq uint64
	maxTS     uint64
	numCols   int
	colValid  []bool
	sealed    []cachedChunk
	tail      *cachedChunk
	published []cachedChunk
	totalRows int
}

// ColumnCache maintains MVCC-validated columnar snapshots of committed tables for zero-decode analytics.
type ColumnCache struct {
	mu        sync.RWMutex
	tables    map[colCacheKey]*cachedTableSnapshot
	order     []colCacheKey
	totalRows int
}

// GlobalColumnCache is the engine-wide columnar analytical snapshot cache.
var GlobalColumnCache = NewColumnCache()

// NewColumnCache initializes an empty bounded snapshot column cache.
func NewColumnCache() *ColumnCache {
	return &ColumnCache{
		tables: make(map[colCacheKey]*cachedTableSnapshot),
	}
}

// GetChunks returns immutable columnar chunks if all requested columns are cached at commitSeq & readTS >= maxTS.
func (c *ColumnCache) GetChunks(engineID uint64, tableID uint32, commitSeq, maxTS, readTS uint64, needed []bool) ([]cachedChunk, bool) {
	if c == nil || readTS < maxTS {
		return nil, false
	}
	key := colCacheKey{engineID: engineID, tableID: tableID}
	c.mu.RLock()
	snap, ok := c.tables[key]
	if !ok || snap.commitSeq != commitSeq || !colsCovered(snap.colValid, needed) {
		c.mu.RUnlock()
		return nil, false
	}
	chunks := snap.published
	c.mu.RUnlock()
	if chunks != nil {
		return chunks, true
	}

	c.mu.Lock()
	defer c.mu.Unlock()
	snap, ok = c.tables[key]
	if !ok || snap.commitSeq != commitSeq || !colsCovered(snap.colValid, needed) {
		return nil, false
	}
	if snap.published == nil {
		snap.published = buildPublishedChunks(snap)
	}
	return snap.published, len(snap.published) > 0
}

// GetChunksOrLoad returns RAM-cached chunks or transparently restores persisted columnar blocks from disk.
func (c *ColumnCache) GetChunksOrLoad(engine *storage.Engine, tbl *catalog.Table, commitSeq, maxTS, readTS uint64, needed []bool) ([]cachedChunk, bool) {
	if chunks, ok := c.GetChunks(engine.ID(), tbl.ID, commitSeq, maxTS, readTS, needed); ok {
		return chunks, true
	}
	if engine == nil || engine.IsInMemory() {
		return nil, false
	}
	return c.tryLoadPersisted(engine, tbl, commitSeq, maxTS, readTS, needed)
}

func colsCovered(colValid, needed []bool) bool {
	if needed == nil {
		for _, v := range colValid {
			if !v {
				return false
			}
		}
		return true
	}
	for ci, need := range needed {
		if need && (ci >= len(colValid) || !colValid[ci]) {
			return false
		}
	}
	return true
}

func buildPublishedChunks(snap *cachedTableSnapshot) []cachedChunk {
	if snap.tail == nil || snap.tail.Length == 0 {
		return snap.sealed
	}
	out := make([]cachedChunk, len(snap.sealed)+1)
	copy(out, snap.sealed)
	out[len(snap.sealed)] = freezeTailChunk(snap.tail)
	return out
}

// PutSnapshot stores decoded table chunks when the table version stayed unchanged during scanning.
func (c *ColumnCache) PutSnapshot(engineID uint64, tableID uint32, commitSeq, maxTS uint64, numCols int, cachedCols []bool, chunks []cachedChunk, rows int) {
	if c == nil || rows <= 0 || rows > maxCachedTableRowsTotal || len(chunks) == 0 {
		return
	}
	key := colCacheKey{engineID: engineID, tableID: tableID}
	c.mu.Lock()
	defer c.mu.Unlock()

	if old, ok := c.tables[key]; ok {
		if old.commitSeq == commitSeq && old.tail == nil {
			if len(old.sealed) == len(chunks) {
				merged := false
				for ci := 0; ci < numCols && (cachedCols == nil || ci < len(cachedCols)); ci++ {
					want := cachedCols == nil || cachedCols[ci]
					if want && !old.colValid[ci] {
						for k := range old.sealed {
							old.sealed[k].Cols[ci] = chunks[k].Cols[ci]
						}
						old.colValid[ci] = true
						merged = true
					}
				}
				if merged {
					old.published = old.sealed
				}
				return
			}
			oldCnt, newCnt := countTrue(old.colValid), countTrue(cachedCols)
			if cachedCols == nil {
				newCnt = numCols
			}
			if oldCnt >= newCnt {
				return
			}
		}
		c.totalRows -= old.totalRows
		delete(c.tables, key)
	}

	c.evictUntilFitLocked(rows)

	valid := make([]bool, numCols)
	if cachedCols == nil {
		for i := range valid {
			valid[i] = true
		}
	} else {
		copy(valid, cachedCols)
	}

	c.tables[key] = &cachedTableSnapshot{
		engineID:  engineID,
		tableID:   tableID,
		commitSeq: commitSeq,
		maxTS:     maxTS,
		numCols:   numCols,
		colValid:  valid,
		sealed:    chunks,
		published: chunks,
		totalRows: rows,
	}
	c.order = append(c.order, key)
	c.totalRows += rows
}

func (c *ColumnCache) evictUntilFitLocked(incomingRows int) {
	for c.totalRows+incomingRows > maxCachedTableRowsTotal && len(c.order) > 0 {
		evictKey := c.order[0]
		c.order = c.order[1:]
		if old, ok := c.tables[evictKey]; ok {
			c.totalRows -= old.totalRows
			delete(c.tables, evictKey)
		}
	}
}

func cloneChunkForCache(chunk *BatchChunk, needed []bool) cachedChunk {
	n := chunk.Length
	cols := make([]cachedColVec, len(chunk.Columns))
	for ci := range chunk.Columns {
		if needed != nil && (ci >= len(needed) || !needed[ci]) {
			continue
		}
		src := &chunk.Columns[ci]
		dst := cachedColVec{
			Nulls: make([]bool, n),
		}
		copy(dst.Nulls, src.Nulls[:n])
		switch src.Type {
		case catalog.TypeBool:
			dst.Bools = make([]bool, n)
			copy(dst.Bools, src.Bools[:n])
		case catalog.TypeInt16, catalog.TypeInt32, catalog.TypeInt64, catalog.TypeTimestamp:
			dst.Int64s = make([]int64, n)
			copy(dst.Int64s, src.Int64s[:n])
		case catalog.TypeFloat32, catalog.TypeFloat64:
			dst.Float64s = make([]float64, n)
			copy(dst.Float64s, src.Float64s[:n])
		case catalog.TypeString, catalog.TypeJSON, catalog.TypeUUID, catalog.TypeNumeric:
			dst.Strings = make([]string, n)
			arenaBytes := 0
			for r := 0; r < n; r++ {
				if !src.Nulls[r] {
					arenaBytes += len(src.Strings[r])
				}
			}
			if arenaBytes > 0 {
				arena := make([]byte, 0, arenaBytes)
				for r := 0; r < n; r++ {
					if !src.Nulls[r] && len(src.Strings[r]) > 0 {
						s := src.Strings[r]
						start := len(arena)
						arena = append(arena, s...)
						dst.Strings[r] = unsafe.String(&arena[start], len(s))
					}
				}
				dst.StrArena = arena
			}
		}
		cols[ci] = dst
	}
	out := cachedChunk{Length: n, Cols: cols}
	computeChunkZoneStats(&out)
	return out
}
