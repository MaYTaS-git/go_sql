package executor

import (
	"encoding/binary"
	"unsafe"

	"gosql/internal/catalog"
	"gosql/internal/storage"
)

func (ix *IndexRangeScanExecutor) decodeCoveringKey(key, pkBytes []byte) bool {
	if len(key) < 19 {
		return false
	}
	pkLen := int(binary.BigEndian.Uint16(key[len(key)-10 : len(key)-8]))
	idxEnd := len(key) - 10 - pkLen
	if idxEnd < 9 {
		return false
	}
	idxData := key[9:idxEnd]
	rowIdx := ix.chunk.Length
	for i := range ix.chunk.Columns {
		ix.chunk.Columns[i].Nulls[rowIdx] = true
	}

	rem := idxData
	for i, pos := range ix.idxColPos {
		v, nextRem, err := storage.DecodeKeySegment(rem, ix.idxKinds[i])
		if err != nil {
			return false
		}
		rem = nextRem
		writeDecodedSegment(&ix.chunk.Columns[pos], rowIdx, v)
	}
	pkRem := pkBytes
	for i, pos := range ix.pkColPos {
		v, nextRem, err := storage.DecodeKeySegment(pkRem, ix.pkKinds[i])
		if err != nil {
			return false
		}
		pkRem = nextRem
		writeDecodedSegment(&ix.chunk.Columns[pos], rowIdx, v)
	}
	ix.chunk.Length++
	ix.chunk.RawLen = ix.chunk.Length
	return true
}

func findKeySegmentCol(tbl *catalog.Table, colID uint32) (int, int, bool) {
	for i, c := range tbl.Columns {
		if c.ID != colID {
			continue
		}
		switch c.Type {
		case catalog.TypeBool:
			return i, storage.KeyKindBool, true
		case catalog.TypeInt16, catalog.TypeInt32, catalog.TypeInt64, catalog.TypeTimestamp:
			return i, storage.KeyKindInt64, true
		case catalog.TypeFloat32, catalog.TypeFloat64:
			return i, storage.KeyKindFloat64, true
		case catalog.TypeString, catalog.TypeUUID, catalog.TypeJSON:
			return i, storage.KeyKindString, true
		}
		return -1, 0, false
	}
	return -1, 0, false
}

func writeDecodedSegment(cv *ColumnVector, rowIdx int, v any) {
	cv.Nulls[rowIdx] = false
	switch val := v.(type) {
	case bool:
		cv.Bools[rowIdx] = val
	case int64:
		cv.Int64s[rowIdx] = val
	case float64:
		cv.Float64s[rowIdx] = val
	case string:
		if len(val) == 0 {
			cv.Strings[rowIdx] = ""
			return
		}
		if cap(cv.StrArena) == 0 {
			cv.StrArena = make([]byte, 0, DefaultBatchSize*24)
		}
		start := len(cv.StrArena)
		cv.StrArena = append(cv.StrArena, val...)
		cv.Strings[rowIdx] = unsafe.String(&cv.StrArena[start], len(val))
	}
}
