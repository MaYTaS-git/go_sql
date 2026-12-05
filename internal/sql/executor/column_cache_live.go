package executor

import (
	"encoding/binary"
	"math"
	"unsafe"

	"gosql/internal/catalog"
	"gosql/internal/storage"
)

func allocMutableCachedChunk(cols []catalog.Column) *cachedChunk {
	c := &cachedChunk{
		Cols: make([]cachedColVec, len(cols)),
	}
	for i, col := range cols {
		v := &c.Cols[i]
		v.Nulls = make([]bool, DefaultBatchSize)
		switch col.Type {
		case catalog.TypeBool:
			v.Bools = make([]bool, DefaultBatchSize)
		case catalog.TypeInt16, catalog.TypeInt32, catalog.TypeInt64, catalog.TypeTimestamp:
			v.Int64s = make([]int64, DefaultBatchSize)
		case catalog.TypeFloat32, catalog.TypeFloat64:
			v.Float64s = make([]float64, DefaultBatchSize)
		case catalog.TypeString, catalog.TypeJSON, catalog.TypeUUID, catalog.TypeNumeric:
			v.Strings = make([]string, DefaultBatchSize)
		}
	}
	return c
}

func freezeTailChunk(tail *cachedChunk) cachedChunk {
	n := tail.Length
	cols := make([]cachedColVec, len(tail.Cols))
	for i := range tail.Cols {
		src := &tail.Cols[i]
		dst := cachedColVec{Nulls: make([]bool, n)}
		copy(dst.Nulls, src.Nulls[:n])
		if src.Bools != nil {
			dst.Bools = make([]bool, n)
			copy(dst.Bools, src.Bools[:n])
		} else if src.Int64s != nil {
			dst.Int64s = make([]int64, n)
			copy(dst.Int64s, src.Int64s[:n])
		} else if src.Float64s != nil {
			dst.Float64s = make([]float64, n)
			copy(dst.Float64s, src.Float64s[:n])
		} else if src.Strings != nil {
			dst.Strings = make([]string, n)
			if len(src.StrArena) > 0 {
				arena := make([]byte, len(src.StrArena))
				copy(arena, src.StrArena)
				baseSrc := uintptr(unsafe.Pointer(&src.StrArena[0]))
				for r := 0; r < n; r++ {
					s := src.Strings[r]
					if !src.Nulls[r] && len(s) > 0 {
						p := uintptr(unsafe.Pointer(unsafe.StringData(s)))
						off := int(p - baseSrc)
						if off >= 0 && off+len(s) <= len(arena) {
							dst.Strings[r] = unsafe.String(&arena[off], len(s))
						}
					}
				}
				dst.StrArena = arena
			}
		}
		cols[i] = dst
	}
	return cachedChunk{Length: n, Cols: cols}
}

// AppendRawBatch incrementally appends uniquely inserted payloads into an active columnar cache snapshot.
func (c *ColumnCache) AppendRawBatch(engineID uint64, tbl *catalog.Table, prevSeq, newSeq, commitTS uint64, rows []storage.BatchRow) {
	if c == nil || tbl == nil || len(rows) == 0 || len(rows) > maxCachedTableRowsTotal {
		return
	}
	if !tableColsCacheable(tbl.Columns, nil) {
		return
	}
	slotToOut := tbl.GetSlotToOut()
	key := colCacheKey{engineID: engineID, tableID: tbl.ID}

	c.mu.Lock()
	defer c.mu.Unlock()

	snap, ok := c.tables[key]
	if !ok {
		if prevSeq != 0 {
			return
		}
		valid := make([]bool, len(tbl.Columns))
		for i := range valid {
			valid[i] = true
		}
		c.evictUntilFitLocked(len(rows))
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
			return
		}
		if c.totalRows+len(rows) > maxCachedTableRowsTotal {
			c.evictUntilFitLocked(len(rows))
			if _, still := c.tables[key]; !still {
				return
			}
		}
	}

	if snap.tail == nil {
		snap.tail = allocMutableCachedChunk(tbl.Columns)
	}
	for i := range rows {
		decodePayloadIntoCached(rows[i].Payload, slotToOut, tbl.Columns, snap.tail)
		if snap.tail.Length == DefaultBatchSize {
			if len(snap.tail.Cols) > 0 {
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
	snap.totalRows += len(rows)
	c.totalRows += len(rows)
}

// AppendRawRow incrementally appends a single newly committed unique row payload into the live cache.
func (c *ColumnCache) AppendRawRow(engineID uint64, tbl *catalog.Table, prevSeq, newSeq, commitTS uint64, payload []byte) {
	if c == nil || tbl == nil || len(payload) == 0 {
		return
	}
	var one [1]storage.BatchRow
	one[0].Payload = payload
	c.AppendRawBatch(engineID, tbl, prevSeq, newSeq, commitTS, one[:])
}

func decodePayloadIntoCached(data []byte, slotToOut []int, cols []catalog.Column, dst *cachedChunk) {
	if len(data) < 2 {
		return
	}
	rowIdx := dst.Length
	slotCount := int(binary.BigEndian.Uint16(data[:2]))
	for i := range dst.Cols {
		dst.Cols[i].Nulls[rowIdx] = true
	}

	pos := 2
	for slot := 0; slot < slotCount && pos < len(data); slot++ {
		outIdx := slot
		if slotToOut != nil {
			if slot >= len(slotToOut) {
				outIdx = -1
			} else {
				outIdx = slotToOut[slot]
			}
		}
		if outIdx >= len(dst.Cols) {
			outIdx = -1
		}

		tag := data[pos]
		pos++
		switch tag {
		case storage.TagNull:
		case storage.TagBoolFalse:
			if outIdx >= 0 && dst.Cols[outIdx].Bools != nil {
				dst.Cols[outIdx].Nulls[rowIdx] = false
				dst.Cols[outIdx].Bools[rowIdx] = false
			}
		case storage.TagBoolTrue:
			if outIdx >= 0 && dst.Cols[outIdx].Bools != nil {
				dst.Cols[outIdx].Nulls[rowIdx] = false
				dst.Cols[outIdx].Bools[rowIdx] = true
			}
		case storage.TagInt64:
			if pos+8 > len(data) {
				return
			}
			if outIdx >= 0 && dst.Cols[outIdx].Int64s != nil {
				dst.Cols[outIdx].Nulls[rowIdx] = false
				dst.Cols[outIdx].Int64s[rowIdx] = int64(binary.BigEndian.Uint64(data[pos : pos+8]))
			}
			pos += 8
		case storage.TagFloat64:
			if pos+8 > len(data) {
				return
			}
			if outIdx >= 0 && dst.Cols[outIdx].Float64s != nil {
				dst.Cols[outIdx].Nulls[rowIdx] = false
				dst.Cols[outIdx].Float64s[rowIdx] = math.Float64frombits(binary.BigEndian.Uint64(data[pos : pos+8]))
			}
			pos += 8
		case storage.TagString:
			if pos+4 > len(data) {
				return
			}
			n := int(binary.BigEndian.Uint32(data[pos : pos+4]))
			pos += 4
			if pos+n > len(data) {
				return
			}
			if outIdx >= 0 && dst.Cols[outIdx].Strings != nil {
				cv := &dst.Cols[outIdx]
				cv.Nulls[rowIdx] = false
				if n == 0 {
					cv.Strings[rowIdx] = ""
				} else {
					if cap(cv.StrArena) == 0 {
						cv.StrArena = make([]byte, 0, DefaultBatchSize*24)
					}
					start := len(cv.StrArena)
					cv.StrArena = append(cv.StrArena, data[pos:pos+n]...)
					cv.Strings[rowIdx] = unsafe.String(&cv.StrArena[start], n)
				}
			}
			pos += n
		case storage.TagBytes:
			if pos+4 > len(data) {
				return
			}
			n := int(binary.BigEndian.Uint32(data[pos : pos+4]))
			pos += 4 + n
		case storage.TagVector:
			if pos+4 > len(data) {
				return
			}
			dim := int(binary.BigEndian.Uint32(data[pos : pos+4]))
			pos += 4 + dim*8
		default:
			return
		}
	}
	_ = cols
	dst.Length++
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
