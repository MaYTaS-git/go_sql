package executor

import (
	"encoding/binary"
	"math"
	"unsafe"

	"gosql/internal/storage"
)

// decodePayloadDirect decodes all active columns of a row into BatchChunk.
func decodePayloadDirect(data []byte, slotToOut []int, chunk *BatchChunk) {
	decodePayloadMasked(data, slotToOut, nil, false, chunk)
}

// decodePayloadMasked decodes binary row payloads directly into BatchChunk using chunk string arenas and slot pruning.
func decodePayloadMasked(data []byte, slotToOut []int, slotNeeded []bool, decodeNone bool, chunk *BatchChunk) {
	if decodeNone {
		chunk.Length++
		chunk.RawLen = chunk.Length
		return
	}
	if len(data) < 2 {
		return
	}
	rowIdx := chunk.Length
	slotCount := int(binary.BigEndian.Uint16(data[:2]))
	for i := range chunk.Columns {
		chunk.Columns[i].Nulls[rowIdx] = true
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
		if outIdx >= len(chunk.Columns) {
			outIdx = -1
		}
		if outIdx >= 0 && slotNeeded != nil && (slot >= len(slotNeeded) || !slotNeeded[slot]) {
			outIdx = -1
		}

		tag := data[pos]
		pos++

		switch tag {
		case storage.TagNull:
			// already marked null
		case storage.TagBoolFalse:
			if outIdx >= 0 {
				cv := &chunk.Columns[outIdx]
				cv.Nulls[rowIdx] = false
				cv.Bools[rowIdx] = false
			}
		case storage.TagBoolTrue:
			if outIdx >= 0 {
				cv := &chunk.Columns[outIdx]
				cv.Nulls[rowIdx] = false
				cv.Bools[rowIdx] = true
			}
		case storage.TagInt64:
			if pos+8 > len(data) {
				return
			}
			if outIdx >= 0 {
				cv := &chunk.Columns[outIdx]
				cv.Nulls[rowIdx] = false
				cv.Int64s[rowIdx] = int64(binary.BigEndian.Uint64(data[pos : pos+8]))
			}
			pos += 8
		case storage.TagFloat64:
			if pos+8 > len(data) {
				return
			}
			if outIdx >= 0 {
				cv := &chunk.Columns[outIdx]
				cv.Nulls[rowIdx] = false
				cv.Float64s[rowIdx] = math.Float64frombits(binary.BigEndian.Uint64(data[pos : pos+8]))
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
			if outIdx >= 0 {
				cv := &chunk.Columns[outIdx]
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
			pos += 4
			if pos+n > len(data) {
				return
			}
			if outIdx >= 0 {
				cv := &chunk.Columns[outIdx]
				cv.Nulls[rowIdx] = false
				if n == 0 {
					cv.Bytes[rowIdx] = nil
				} else {
					if cap(cv.BytesArena) == 0 {
						cv.BytesArena = make([]byte, 0, DefaultBatchSize*24)
					}
					start := len(cv.BytesArena)
					cv.BytesArena = append(cv.BytesArena, data[pos:pos+n]...)
					cv.Bytes[rowIdx] = cv.BytesArena[start : start+n : start+n]
				}
			}
			pos += n
		case storage.TagVector:
			if pos+4 > len(data) {
				return
			}
			dim := int(binary.BigEndian.Uint32(data[pos : pos+4]))
			pos += 4
			if pos+dim*8 > len(data) {
				return
			}
			if outIdx >= 0 {
				cv := &chunk.Columns[outIdx]
				cv.Nulls[rowIdx] = false
				if dim == 0 {
					cv.Vectors[rowIdx] = []float64{}
				} else {
					if cap(cv.VectorArena) == 0 {
						cv.VectorArena = make([]float64, 0, DefaultBatchSize*dim)
					}
					start := len(cv.VectorArena)
					if cap(cv.VectorArena)-start < dim {
						grown := make([]float64, start, max(cap(cv.VectorArena)*2, start+dim))
						copy(grown, cv.VectorArena)
						cv.VectorArena = grown
					}
					cv.VectorArena = cv.VectorArena[:start+dim]
					dstVec := cv.VectorArena[start : start+dim : start+dim]
					for d := range dim {
						dstVec[d] = math.Float64frombits(binary.BigEndian.Uint64(data[pos+d*8 : pos+d*8+8]))
					}
					cv.Vectors[rowIdx] = dstVec
				}
			}
			pos += dim * 8
		default:
			return
		}
	}
	chunk.Length++
	chunk.RawLen = chunk.Length
}
