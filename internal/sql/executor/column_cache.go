package executor

import (
	"strings"
	"sync"

	"gosql/internal/catalog"
)

const maxCachedTableRowsTotal = 2500000

type cachedColVec struct {
	Nulls    []bool
	Int64s   []int64
	Float64s []float64
	Strings  []string
	Bools    []bool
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
	chunks    []cachedChunk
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
	if !ok || snap.commitSeq != commitSeq {
		c.mu.RUnlock()
		return nil, false
	}
	if needed == nil {
		for _, v := range snap.colValid {
			if !v {
				c.mu.RUnlock()
				return nil, false
			}
		}
	} else {
		for ci, need := range needed {
			if need && (ci >= len(snap.colValid) || !snap.colValid[ci]) {
				c.mu.RUnlock()
				return nil, false
			}
		}
	}
	chunks := snap.chunks
	c.mu.RUnlock()
	return chunks, true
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
		if old.commitSeq == commitSeq {
			if len(old.chunks) == len(chunks) {
				for ci := 0; ci < numCols && ci < len(cachedCols); ci++ {
					if cachedCols[ci] && !old.colValid[ci] {
						for k := range old.chunks {
							old.chunks[k].Cols[ci] = chunks[k].Cols[ci]
						}
						old.colValid[ci] = true
					}
				}
				return
			}
			// Keep old if it already covers more valid columns than the partial scan.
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

	for c.totalRows+rows > maxCachedTableRowsTotal && len(c.order) > 0 {
		evictKey := c.order[0]
		c.order = c.order[1:]
		if old, ok := c.tables[evictKey]; ok {
			c.totalRows -= old.totalRows
			delete(c.tables, evictKey)
		}
	}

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
		chunks:    chunks,
		totalRows: rows,
	}
	c.order = append(c.order, key)
	c.totalRows += rows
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
			for r := 0; r < n; r++ {
				if !src.Nulls[r] {
					dst.Strings[r] = strings.Clone(src.Strings[r])
				}
			}
		}
		cols[ci] = dst
	}
	return cachedChunk{Length: n, Cols: cols}
}

func borrowCachedChunkInto(src cachedChunk, needed []bool, dst *BatchChunk) {
	n := src.Length
	dst.Length = n
	dst.RawLen = n
	dst.HasSel = false
	for ci := range dst.Columns {
		dCol := &dst.Columns[ci]
		if needed != nil && (ci >= len(needed) || !needed[ci]) {
			dCol.clearBorrowed()
			continue
		}
		sCol := src.Cols[ci]
		if len(sCol.Nulls) < n {
			dCol.clearBorrowed()
			continue
		}
		dCol.Borrowed = true
		dCol.Nulls = sCol.Nulls
		switch dCol.Type {
		case catalog.TypeBool:
			dCol.Bools = sCol.Bools
		case catalog.TypeInt16, catalog.TypeInt32, catalog.TypeInt64, catalog.TypeTimestamp:
			dCol.Int64s = sCol.Int64s
		case catalog.TypeFloat32, catalog.TypeFloat64:
			dCol.Float64s = sCol.Float64s
		case catalog.TypeString, catalog.TypeJSON, catalog.TypeUUID, catalog.TypeNumeric:
			dCol.Strings = sCol.Strings
		}
	}
}

func countTrue(b []bool) int {
	n := 0
	for _, v := range b {
		if v {
			n++
		}
	}
	return n
}

func tableColsCacheable(cols []catalog.Column, needed []bool) bool {
	for i, c := range cols {
		if needed != nil && (i >= len(needed) || !needed[i]) {
			continue
		}
		if c.Type == catalog.TypeBytes || c.Type == catalog.TypeVector {
			return false
		}
	}
	return true
}
