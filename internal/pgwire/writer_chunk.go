package pgwire

import (
	"encoding/binary"
	"io"
	"math"
	"strconv"

	"gosql/internal/catalog"
	"gosql/internal/sql/executor"
)

// WriteDataChunk serializes an entire BatchChunk to PG DataRow ('D') wire frames in batched writes.
func WriteDataChunk(w io.Writer, chunk *executor.BatchChunk, cols []catalog.Column, formats []int16, scratch *[]byte) error {
	if chunk == nil || chunk.Length == 0 {
		return nil
	}
	return WriteDataChunkRange(w, chunk, 0, chunk.Length, cols, formats, scratch)
}

// WriteDataChunkRange serializes rows [startRow, endRow) of chunk into batched PG DataRow ('D') frames.
func WriteDataChunkRange(w io.Writer, chunk *executor.BatchChunk, startRow, endRow int, cols []catalog.Column, formats []int16, scratch *[]byte) error {
	if chunk == nil || startRow >= endRow || startRow >= chunk.Length {
		return nil
	}
	if startRow < 0 {
		startRow = 0
	}
	if endRow > chunk.Length {
		endRow = chunk.Length
	}
	numCols := len(chunk.Columns)
	if numCols > 32 {
		for i := startRow; i < endRow; i++ {
			if err := WriteDataRowFromChunk(w, chunk, i, cols, formats, scratch); err != nil {
				return err
			}
		}
		return nil
	}
	var oids [32]catalog.OID
	var fmtCodes [32]int16
	for i := range numCols {
		fmtCodes[i] = pickColFormat(formats, i)
		if i < len(cols) {
			oids[i] = cols[i].Type.OID()
		}
	}

	buf := (*scratch)[:0]
	var tmp [64]byte
	for rowIdx := startRow; rowIdx < endRow; rowIdx++ {
		actual := rowIdx
		if chunk.HasSel {
			actual = int(chunk.SelVector[rowIdx])
		}
		rowStart := len(buf)
		buf = append(buf, TypeDataRow, 0, 0, 0, 0)
		buf = binary.BigEndian.AppendUint16(buf, uint16(numCols))
		for i := range numCols {
			buf = appendChunkCellWire(buf, chunk, &chunk.Columns[i], i, rowIdx, actual, oids[i], fmtCodes[i], tmp[:0])
		}
		binary.BigEndian.PutUint32(buf[rowStart+1:rowStart+5], uint32(len(buf)-rowStart-1))
		if len(buf) >= 16384 {
			if _, err := w.Write(buf); err != nil {
				*scratch = buf
				return err
			}
			buf = buf[:0]
		}
	}
	*scratch = buf
	if len(buf) > 0 {
		_, err := w.Write(buf)
		return err
	}
	return nil
}

// WriteDataRowFromChunk serializes a BatchChunk row directly from typed ColumnVectors without boxing into []any.
func WriteDataRowFromChunk(w io.Writer, chunk *executor.BatchChunk, rowIdx int, cols []catalog.Column, formats []int16, scratch *[]byte) error {
	actual := rowIdx
	if chunk.HasSel {
		actual = int(chunk.SelVector[rowIdx])
	}
	numCols := len(chunk.Columns)
	buf := (*scratch)[:0]
	buf = append(buf, TypeDataRow, 0, 0, 0, 0)
	buf = binary.BigEndian.AppendUint16(buf, uint16(numCols))
	var tmp [64]byte

	for i := range numCols {
		var oid catalog.OID
		if i < len(cols) {
			oid = cols[i].Type.OID()
		}
		buf = appendChunkCellWire(buf, chunk, &chunk.Columns[i], i, rowIdx, actual, oid, pickColFormat(formats, i), tmp[:0])
	}

	binary.BigEndian.PutUint32(buf[1:5], uint32(len(buf)-1))
	*scratch = buf
	_, err := w.Write(buf)
	return err
}

func appendChunkCellWire(buf []byte, chunk *executor.BatchChunk, cv *executor.ColumnVector, colIdx, rowIdx, actual int, oid catalog.OID, fmtCode int16, tmp []byte) []byte {
	if cv.Nulls[actual] {
		return binary.BigEndian.AppendUint32(buf, 0xFFFFFFFF)
	}
	switch cv.Type {
	case catalog.TypeBool:
		if fmtCode == 1 {
			var b byte
			if cv.Bools[actual] {
				b = 1
			}
			buf = binary.BigEndian.AppendUint32(buf, 1)
			return append(buf, b)
		}
		ch := byte('f')
		if cv.Bools[actual] {
			ch = 't'
		}
		buf = binary.BigEndian.AppendUint32(buf, 1)
		return append(buf, ch)
	case catalog.TypeInt16, catalog.TypeInt32, catalog.TypeInt64:
		val := cv.Int64s[actual]
		if fmtCode == 1 {
			return appendBinaryInt(buf, val, oid)
		}
		b := strconv.AppendInt(tmp, val, 10)
		buf = binary.BigEndian.AppendUint32(buf, uint32(len(b)))
		return append(buf, b...)
	case catalog.TypeTimestamp:
		if cv.Strings[actual] != "" {
			s := cv.Strings[actual]
			buf = binary.BigEndian.AppendUint32(buf, uint32(len(s)))
			return append(buf, s...)
		}
		val := cv.Int64s[actual]
		if fmtCode == 1 {
			return appendBinaryInt(buf, val, oid)
		}
		b := strconv.AppendInt(tmp, val, 10)
		buf = binary.BigEndian.AppendUint32(buf, uint32(len(b)))
		return append(buf, b...)
	case catalog.TypeFloat32, catalog.TypeFloat64:
		val := cv.Float64s[actual]
		if fmtCode == 1 {
			if oid == catalog.OIDFloat4 {
				buf = binary.BigEndian.AppendUint32(buf, 4)
				return binary.BigEndian.AppendUint32(buf, math.Float32bits(float32(val)))
			}
			buf = binary.BigEndian.AppendUint32(buf, 8)
			return binary.BigEndian.AppendUint64(buf, math.Float64bits(val))
		}
		b := strconv.AppendFloat(tmp, val, 'f', -1, 64)
		buf = binary.BigEndian.AppendUint32(buf, uint32(len(b)))
		return append(buf, b...)
	case catalog.TypeString, catalog.TypeJSON, catalog.TypeUUID, catalog.TypeNumeric:
		s := cv.Strings[actual]
		buf = binary.BigEndian.AppendUint32(buf, uint32(len(s)))
		return append(buf, s...)
	case catalog.TypeBytes:
		raw := cv.Bytes[actual]
		buf = binary.BigEndian.AppendUint32(buf, uint32(len(raw)))
		return append(buf, raw...)
	case catalog.TypeVector:
		return appendVectorTextWire(buf, cv.Vectors[actual])
	default:
		v := chunk.GetValue(colIdx, rowIdx)
		if fmtCode == 1 {
			return appendBinaryValue(buf, v, oid)
		}
		return appendTextValue(buf, v, tmp)
	}
}
