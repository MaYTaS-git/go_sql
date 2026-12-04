package pgwire

import (
	"encoding/binary"
	"fmt"
	"io"
	"math"
	"strconv"
	"strings"

	"gosql/internal/catalog"
	"gosql/internal/sql/executor"
)

// WriteDataRow writes a single DataRow ('D') frame in text format.
func WriteDataRow(w io.Writer, vals []any) error {
	return WriteDataRowFormats(w, vals, nil, nil, nil)
}

// WriteDataRowFormats writes a single DataRow ('D') supporting text/binary formats and reusable scratch buffer.
func WriteDataRowFormats(w io.Writer, vals []any, cols []catalog.Column, formats []int16, scratch *[]byte) error {
	var local [512]byte
	var buf []byte
	if scratch != nil {
		buf = (*scratch)[:0]
	} else {
		buf = local[:0]
	}

	buf = append(buf, TypeDataRow, 0, 0, 0, 0)
	buf = binary.BigEndian.AppendUint16(buf, uint16(len(vals)))
	var tmp [64]byte

	for i, v := range vals {
		if v == nil {
			buf = binary.BigEndian.AppendUint32(buf, 0xFFFFFFFF)
			continue
		}
		fmtCode := pickColFormat(formats, i)
		var oid catalog.OID
		if i < len(cols) {
			oid = cols[i].Type.OID()
		}
		if fmtCode == 1 {
			buf = appendBinaryValue(buf, v, oid)
		} else {
			buf = appendTextValue(buf, v, tmp[:0])
		}
	}

	binary.BigEndian.PutUint32(buf[1:5], uint32(len(buf)-1))
	if scratch != nil {
		*scratch = buf
	}
	_, err := w.Write(buf)
	return err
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
		cv := &chunk.Columns[i]
		if cv.Nulls[actual] {
			buf = binary.BigEndian.AppendUint32(buf, 0xFFFFFFFF)
			continue
		}
		fmtCode := pickColFormat(formats, i)
		var oid catalog.OID
		if i < len(cols) {
			oid = cols[i].Type.OID()
		}

		switch cv.Type {
		case catalog.TypeBool:
			if fmtCode == 1 {
				var b byte
				if cv.Bools[actual] {
					b = 1
				}
				buf = binary.BigEndian.AppendUint32(buf, 1)
				buf = append(buf, b)
			} else {
				ch := byte('f')
				if cv.Bools[actual] {
					ch = 't'
				}
				buf = binary.BigEndian.AppendUint32(buf, 1)
				buf = append(buf, ch)
			}
		case catalog.TypeInt16, catalog.TypeInt32, catalog.TypeInt64:
			val := cv.Int64s[actual]
			if fmtCode == 1 {
				buf = appendBinaryInt(buf, val, oid)
			} else {
				b := strconv.AppendInt(tmp[:0], val, 10)
				buf = binary.BigEndian.AppendUint32(buf, uint32(len(b)))
				buf = append(buf, b...)
			}
		case catalog.TypeTimestamp:
			if cv.Strings[actual] != "" {
				s := cv.Strings[actual]
				buf = binary.BigEndian.AppendUint32(buf, uint32(len(s)))
				buf = append(buf, s...)
			} else {
				val := cv.Int64s[actual]
				if fmtCode == 1 {
					buf = appendBinaryInt(buf, val, oid)
				} else {
					b := strconv.AppendInt(tmp[:0], val, 10)
					buf = binary.BigEndian.AppendUint32(buf, uint32(len(b)))
					buf = append(buf, b...)
				}
			}
		case catalog.TypeFloat32, catalog.TypeFloat64:
			val := cv.Float64s[actual]
			if fmtCode == 1 {
				if oid == catalog.OIDFloat4 {
					buf = binary.BigEndian.AppendUint32(buf, 4)
					buf = binary.BigEndian.AppendUint32(buf, math.Float32bits(float32(val)))
				} else {
					buf = binary.BigEndian.AppendUint32(buf, 8)
					buf = binary.BigEndian.AppendUint64(buf, math.Float64bits(val))
				}
			} else {
				b := strconv.AppendFloat(tmp[:0], val, 'f', -1, 64)
				buf = binary.BigEndian.AppendUint32(buf, uint32(len(b)))
				buf = append(buf, b...)
			}
		case catalog.TypeString, catalog.TypeJSON, catalog.TypeUUID, catalog.TypeNumeric:
			s := cv.Strings[actual]
			buf = binary.BigEndian.AppendUint32(buf, uint32(len(s)))
			buf = append(buf, s...)
		case catalog.TypeBytes:
			raw := cv.Bytes[actual]
			buf = binary.BigEndian.AppendUint32(buf, uint32(len(raw)))
			buf = append(buf, raw...)
		case catalog.TypeVector:
			vecStr := formatVectorText(cv.Vectors[actual])
			buf = binary.BigEndian.AppendUint32(buf, uint32(len(vecStr)))
			buf = append(buf, vecStr...)
		default:
			v := chunk.GetValue(i, rowIdx)
			if fmtCode == 1 {
				buf = appendBinaryValue(buf, v, oid)
			} else {
				buf = appendTextValue(buf, v, tmp[:0])
			}
		}
	}

	binary.BigEndian.PutUint32(buf[1:5], uint32(len(buf)-1))
	*scratch = buf
	_, err := w.Write(buf)
	return err
}

func pickColFormat(formats []int16, colIdx int) int16 {
	if len(formats) == 1 {
		return formats[0]
	}
	if colIdx < len(formats) {
		return formats[colIdx]
	}
	return 0
}

func appendTextValue(buf []byte, v any, tmp []byte) []byte {
	switch val := v.(type) {
	case string:
		buf = binary.BigEndian.AppendUint32(buf, uint32(len(val)))
		return append(buf, val...)
	case []byte:
		buf = binary.BigEndian.AppendUint32(buf, uint32(len(val)))
		return append(buf, val...)
	case int64:
		b := strconv.AppendInt(tmp, val, 10)
		buf = binary.BigEndian.AppendUint32(buf, uint32(len(b)))
		return append(buf, b...)
	case int:
		b := strconv.AppendInt(tmp, int64(val), 10)
		buf = binary.BigEndian.AppendUint32(buf, uint32(len(b)))
		return append(buf, b...)
	case int32:
		b := strconv.AppendInt(tmp, int64(val), 10)
		buf = binary.BigEndian.AppendUint32(buf, uint32(len(b)))
		return append(buf, b...)
	case float64:
		b := strconv.AppendFloat(tmp, val, 'f', -1, 64)
		buf = binary.BigEndian.AppendUint32(buf, uint32(len(b)))
		return append(buf, b...)
	case bool:
		ch := byte('f')
		if val {
			ch = 't'
		}
		buf = binary.BigEndian.AppendUint32(buf, 1)
		return append(buf, ch)
	case []float64:
		s := formatVectorText(val)
		buf = binary.BigEndian.AppendUint32(buf, uint32(len(s)))
		return append(buf, s...)
	default:
		s := fmt.Sprintf("%v", v)
		buf = binary.BigEndian.AppendUint32(buf, uint32(len(s)))
		return append(buf, s...)
	}
}

func appendBinaryInt(buf []byte, val int64, oid catalog.OID) []byte {
	switch oid {
	case catalog.OIDInt2:
		buf = binary.BigEndian.AppendUint32(buf, 2)
		return binary.BigEndian.AppendUint16(buf, uint16(int16(val)))
	case catalog.OIDInt4:
		buf = binary.BigEndian.AppendUint32(buf, 4)
		return binary.BigEndian.AppendUint32(buf, uint32(int32(val)))
	default:
		buf = binary.BigEndian.AppendUint32(buf, 8)
		return binary.BigEndian.AppendUint64(buf, uint64(val))
	}
}

func appendBinaryValue(buf []byte, v any, oid catalog.OID) []byte {
	switch val := v.(type) {
	case bool:
		var b byte
		if val {
			b = 1
		}
		buf = binary.BigEndian.AppendUint32(buf, 1)
		return append(buf, b)
	case int64:
		return appendBinaryInt(buf, val, oid)
	case int32:
		return appendBinaryInt(buf, int64(val), oid)
	case int:
		return appendBinaryInt(buf, int64(val), oid)
	case float64:
		if oid == catalog.OIDFloat4 {
			buf = binary.BigEndian.AppendUint32(buf, 4)
			return binary.BigEndian.AppendUint32(buf, math.Float32bits(float32(val)))
		}
		buf = binary.BigEndian.AppendUint32(buf, 8)
		return binary.BigEndian.AppendUint64(buf, math.Float64bits(val))
	case []byte:
		buf = binary.BigEndian.AppendUint32(buf, uint32(len(val)))
		return append(buf, val...)
	default:
		s := fmt.Sprintf("%v", v)
		buf = binary.BigEndian.AppendUint32(buf, uint32(len(s)))
		return append(buf, s...)
	}
}

func formatVectorText(vec []float64) string {
	var sb strings.Builder
	sb.WriteByte('[')
	for i, f := range vec {
		if i > 0 {
			sb.WriteByte(',')
		}
		sb.WriteString(strconv.FormatFloat(f, 'g', -1, 64))
	}
	sb.WriteByte(']')
	return sb.String()
}
