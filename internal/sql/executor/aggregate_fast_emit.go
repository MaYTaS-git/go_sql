package executor

import (
	"math"

	"gosql/internal/catalog"
)

func (t *fastGroupTable) fillBatchChunk(chunk *BatchChunk, pos *int) bool {
	total := t.rowCount()
	if *pos >= total {
		return false
	}
	spec := t.spec
	start := *pos
	if start < t.numSlots {
		take := chunk.Capacity
		if rem := t.numSlots - start; rem < take {
			take = rem
		}
		t.fillChunkColumns(chunk, start, take)
		chunk.Length = take
		*pos += take
	}
	if t.hasNull && *pos == t.numSlots && chunk.Length < chunk.Capacity {
		r := chunk.Length
		for si, fn := range spec.fnKinds {
			dst := &chunk.Columns[si]
			if fn == aggFnGroupKey {
				dst.Nulls[r] = true
				continue
			}
			writeFastAccCell(dst, r, fn, spec.argTypes[si], &t.nullAcc[si])
		}
		chunk.Length++
		*pos++
	}
	return chunk.Length > 0
}

func (t *fastGroupTable) fillChunkColumns(chunk *BatchChunk, start, take int) {
	spec := t.spec
	ni := t.numItems
	accFlat := t.accFlat
	for si, fn := range spec.fnKinds {
		dst := &chunk.Columns[si]
		switch fn {
		case aggFnGroupKey:
			if spec.isIntKey {
				keys := t.keysI[start : start+take]
				if spec.grpType == catalog.TypeBool {
					bools := dst.Bools[:take]
					for r := 0; r < take; r++ {
						bools[r] = keys[r] != 0
					}
				} else {
					copy(dst.Int64s[:take], keys)
				}
			} else {
				copy(dst.Strings[:take], t.keysS[start:start+take])
			}
		case aggFnCountStar, aggFnCountCol:
			ints := dst.Int64s[:take]
			idx := start*ni + si
			for r := 0; r < take; r++ {
				ints[r] = accFlat[idx].count
				idx += ni
			}
		case aggFnSum:
			floats, nulls := dst.Float64s[:take], dst.Nulls[:take]
			idx := start*ni + si
			for r := 0; r < take; r++ {
				acc := &accFlat[idx]
				if !acc.hasSum || math.IsNaN(acc.sum) {
					nulls[r] = true
				} else {
					floats[r] = acc.sum
				}
				idx += ni
			}
		case aggFnAvg:
			floats, nulls := dst.Float64s[:take], dst.Nulls[:take]
			idx := start*ni + si
			for r := 0; r < take; r++ {
				acc := &accFlat[idx]
				if acc.count == 0 {
					nulls[r] = true
				} else {
					floats[r] = acc.sum / float64(acc.count)
				}
				idx += ni
			}
		default:
			fillMinMaxColumn(dst, accFlat, start, take, ni, si, fn, spec.argTypes[si])
		}
	}
}

func fillMinMaxColumn(dst *ColumnVector, accFlat []fastGroupAcc, start, take, ni, si int, fn uint8, dt catalog.DataType) {
	nulls := dst.Nulls[:take]
	idx := start*ni + si
	if isIntType(dt) {
		ints := dst.Int64s[:take]
		for r := 0; r < take; r++ {
			acc := &accFlat[idx]
			if !acc.hasMM {
				nulls[r] = true
			} else if fn == aggFnMin {
				ints[r] = acc.minI
			} else {
				ints[r] = acc.maxI
			}
			idx += ni
		}
		return
	}
	if isFloatType(dt) {
		floats := dst.Float64s[:take]
		for r := 0; r < take; r++ {
			acc := &accFlat[idx]
			if !acc.hasMM {
				nulls[r] = true
			} else if fn == aggFnMin {
				floats[r] = acc.minF
			} else {
				floats[r] = acc.maxF
			}
			idx += ni
		}
		return
	}
	strs := dst.Strings[:take]
	for r := 0; r < take; r++ {
		acc := &accFlat[idx]
		if !acc.hasMM {
			nulls[r] = true
		} else if fn == aggFnMin {
			strs[r] = acc.minS
		} else {
			strs[r] = acc.maxS
		}
		idx += ni
	}
}

func writeFastAccCell(dst *ColumnVector, rowIdx int, fn uint8, dt catalog.DataType, acc *fastGroupAcc) {
	switch fn {
	case aggFnCountStar, aggFnCountCol:
		dst.Int64s[rowIdx] = acc.count
	case aggFnSum:
		if !acc.hasSum || math.IsNaN(acc.sum) {
			dst.Nulls[rowIdx] = true
		} else {
			dst.Float64s[rowIdx] = acc.sum
		}
	case aggFnAvg:
		if acc.count == 0 {
			dst.Nulls[rowIdx] = true
		} else {
			dst.Float64s[rowIdx] = acc.sum / float64(acc.count)
		}
	case aggFnMin:
		if !acc.hasMM {
			dst.Nulls[rowIdx] = true
		} else if isIntType(dt) {
			dst.Int64s[rowIdx] = acc.minI
		} else if isFloatType(dt) {
			dst.Float64s[rowIdx] = acc.minF
		} else {
			dst.Strings[rowIdx] = acc.minS
		}
	case aggFnMax:
		if !acc.hasMM {
			dst.Nulls[rowIdx] = true
		} else if isIntType(dt) {
			dst.Int64s[rowIdx] = acc.maxI
		} else if isFloatType(dt) {
			dst.Float64s[rowIdx] = acc.maxF
		} else {
			dst.Strings[rowIdx] = acc.maxS
		}
	}
}

func nextFastGroupChunk(tbl *fastGroupTable, pos *int, chunk **BatchChunk, schema []catalog.Column) (*BatchChunk, error) {
	if *pos >= tbl.rowCount() {
		return nil, nil
	}
	if *chunk == nil {
		*chunk = AllocChunk(schema)
	} else {
		(*chunk).Reset()
	}
	tbl.fillBatchChunk(*chunk, pos)
	return *chunk, nil
}

func nextRowsChunk(rows [][]any, pos *int, chunk **BatchChunk, schema []catalog.Column) (*BatchChunk, error) {
	if *pos >= len(rows) {
		return nil, nil
	}
	if *chunk == nil {
		*chunk = AllocChunk(schema)
	} else {
		(*chunk).Reset()
	}
	for *pos < len(rows) && (*chunk).Length < (*chunk).Capacity {
		(*chunk).AppendRow(rows[*pos])
		*pos++
	}
	return *chunk, nil
}
