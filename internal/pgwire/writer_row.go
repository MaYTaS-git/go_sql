package pgwire

import (
	"encoding/binary"
	"fmt"
	"io"
	"math"
	"strconv"

	"gosql/internal/catalog"
)

// WriteDataRow writes a single DataRow ('D') frame in text format.
func WriteDataRow(w io.Writer, vals []any) error {
	return WriteDataRowFormats(w, vals, nil, nil, nil)
}

func appendDataRowFormats(buf []byte, vals []any, cols []catalog.Column, formats []int16) []byte {
	start := len(buf)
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

	binary.BigEndian.PutUint32(buf[start+1:start+5], uint32(len(buf)-start-1))
	return buf
}

// WriteDataRowFormats writes a single DataRow ('D') supporting text/binary formats and reusable scratch buffer.
func WriteDataRowFormats(w io.Writer, vals []any, cols []catalog.Column, formats []int16, scratch *[]byte) error {
	if scratch == nil {
		var local [512]byte
		buf := appendDataRowFormats(local[:0], vals, cols, formats)
		_, err := w.Write(buf)
		return err
	}
	buf := appendDataRowFormats((*scratch)[:0], vals, cols, formats)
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
		return appendVectorTextWire(buf, val)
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

func appendVectorTextWire(buf []byte, vec []float64) []byte {
	lenPos := len(buf)
	buf = append(buf, 0, 0, 0, 0, '[')
	for i, f := range vec {
		if i > 0 {
			buf = append(buf, ',')
		}
		buf = strconv.AppendFloat(buf, f, 'g', -1, 64)
	}
	buf = append(buf, ']')
	binary.BigEndian.PutUint32(buf[lenPos:lenPos+4], uint32(len(buf)-lenPos-4))
	return buf
}
