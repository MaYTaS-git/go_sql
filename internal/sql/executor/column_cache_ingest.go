package executor

import (
	"unsafe"

	"gosql/internal/catalog"
)

// ColumnarBatchInput passes pre-typed Go column slices directly into GlobalColumnCache
// to avoid intermediate payload decoding after bulk inserts.
type ColumnarBatchInput struct {
	NumRows int
	ColArg  []int // maps table column index -> input column index (-1 if omitted)
	Ints    [][]int64
	Floats  [][]float64
	Strings [][]string
	Bools   [][]bool
}

// AppendTypedColumns ingests pre-typed columnar slices directly into the live columnar cache.
// Returns false if any schema or type check requires falling back to payload decoding.
func (c *ColumnCache) AppendTypedColumns(engineID uint64, tbl *catalog.Table, prevSeq, newSeq, commitTS uint64, in ColumnarBatchInput) bool {
	if c == nil || tbl == nil || in.NumRows <= 0 || in.NumRows > maxCachedTableRowsTotal {
		return false
	}
	if len(in.ColArg) != len(tbl.Columns) || !tableColsCacheable(tbl.Columns, nil) {
		return false
	}
	if !validateTypedColumnInput(tbl.Columns, in) {
		return false
	}

	key := colCacheKey{engineID: engineID, tableID: tbl.ID}
	c.mu.Lock()
	defer c.mu.Unlock()

	snap, ok := c.tables[key]
	if !ok {
		if prevSeq != 0 {
			return false
		}
		valid := make([]bool, len(tbl.Columns))
		for i := range valid {
			valid[i] = true
		}
		c.evictUntilFitLocked(in.NumRows)
		snap = &cachedTableSnapshot{
			engineID:  engineID,
			tableID:   tbl.ID,
			commitSeq: 0,
			numCols:   len(tbl.Columns),
			colValid:  valid,
		}
		c.tables[key] = snap
		c.order = append(c.order, key)
	} else {
		if snap.commitSeq != prevSeq || snap.numCols != len(tbl.Columns) || !colsCovered(snap.colValid, nil) {
			return false
		}
		if c.totalRows+in.NumRows > maxCachedTableRowsTotal {
			c.evictUntilFitLocked(in.NumRows)
			if _, still := c.tables[key]; !still {
				return false
			}
		}
	}

	if snap.tail == nil {
		snap.tail = allocMutableCachedChunk(tbl.Columns)
	}
	off := 0
	for off < in.NumRows {
		avail := DefaultBatchSize - snap.tail.Length
		take := in.NumRows - off
		if take > avail {
			take = avail
		}
		copyTypedBatchIntoTail(snap.tail, tbl.Columns, in, off, take)
		snap.tail.Length += take
		off += take
		if snap.tail.Length == DefaultBatchSize {
			if len(snap.tail.Cols) > 0 {
				computeChunkZoneStats(snap.tail)
				snap.sealed = append(snap.sealed, *snap.tail)
			}
			snap.tail = allocMutableCachedChunk(tbl.Columns)
		}
	}

	snap.commitSeq = newSeq
	if commitTS > snap.maxTS {
		snap.maxTS = commitTS
	}
	snap.published = nil
	snap.totalRows += in.NumRows
	c.totalRows += in.NumRows
	return true
}

func validateTypedColumnInput(cols []catalog.Column, in ColumnarBatchInput) bool {
	for ci, col := range cols {
		ai := in.ColArg[ci]
		if ai < 0 {
			return false
		}
		switch col.Type {
		case catalog.TypeBool:
			if ai >= len(in.Bools) || len(in.Bools[ai]) < in.NumRows {
				return false
			}
		case catalog.TypeInt16, catalog.TypeInt32, catalog.TypeInt64, catalog.TypeTimestamp:
			if ai >= len(in.Ints) || len(in.Ints[ai]) < in.NumRows {
				return false
			}
		case catalog.TypeFloat32, catalog.TypeFloat64:
			if ai >= len(in.Floats) || len(in.Floats[ai]) < in.NumRows {
				return false
			}
		case catalog.TypeString, catalog.TypeJSON, catalog.TypeUUID, catalog.TypeNumeric:
			if ai >= len(in.Strings) || len(in.Strings[ai]) < in.NumRows {
				return false
			}
		default:
			return false
		}
	}
	return true
}

func copyTypedBatchIntoTail(dst *cachedChunk, cols []catalog.Column, in ColumnarBatchInput, off, take int) {
	base := dst.Length
	for ci := range cols {
		ai := in.ColArg[ci]
		cv := &dst.Cols[ci]
		clear(cv.Nulls[base : base+take])
		if cv.Int64s != nil {
			copy(cv.Int64s[base:base+take], in.Ints[ai][off:off+take])
		} else if cv.Float64s != nil {
			copy(cv.Float64s[base:base+take], in.Floats[ai][off:off+take])
		} else if cv.Bools != nil {
			copy(cv.Bools[base:base+take], in.Bools[ai][off:off+take])
		} else if cv.Strings != nil {
			src := in.Strings[ai][off : off+take]
			addBytes := 0
			for r := 0; r < take; r++ {
				addBytes += len(src[r])
			}
			if addBytes > 0 {
				if cap(cv.StrArena) == 0 {
					need := DefaultBatchSize * 24
					if addBytes > need {
						need = addBytes
					}
					cv.StrArena = make([]byte, 0, need)
				} else if len(cv.StrArena)+addBytes > cap(cv.StrArena) {
					growStrArenaAndRebind(cv, base, len(cv.StrArena)+addBytes)
				}
				for r := 0; r < take; r++ {
					s := src[r]
					if len(s) == 0 {
						cv.Strings[base+r] = ""
						continue
					}
					start := len(cv.StrArena)
					cv.StrArena = append(cv.StrArena, s...)
					cv.Strings[base+r] = unsafe.String(&cv.StrArena[start], len(s))
				}
			} else {
				for r := 0; r < take; r++ {
					cv.Strings[base+r] = ""
				}
			}
		}
	}
}

func growStrArenaAndRebind(cv *cachedColVec, usedRows, minCap int) {
	if len(cv.StrArena) == 0 {
		return
	}
	newCap := cap(cv.StrArena)*2 + 4096
	if newCap < minCap {
		newCap = minCap
	}
	newArena := make([]byte, len(cv.StrArena), newCap)
	copy(newArena, cv.StrArena)
	oldBase := uintptr(unsafe.Pointer(&cv.StrArena[0]))
	for r := 0; r < usedRows; r++ {
		s := cv.Strings[r]
		if !cv.Nulls[r] && len(s) > 0 {
			p := uintptr(unsafe.Pointer(unsafe.StringData(s)))
			off := int(p - oldBase)
			if off >= 0 && off+len(s) <= len(newArena) {
				cv.Strings[r] = unsafe.String(&newArena[off], len(s))
			}
		}
	}
	cv.StrArena = newArena
}
