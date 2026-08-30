package storage

import (
	"encoding/binary"
	"fmt"
	"math"
)

// ValueTag represents the data type byte tag in the row payload.
const (
	TagNull      byte = 0
	TagInt64     byte = 1
	TagFloat64   byte = 2
	TagString    byte = 3
	TagBytes     byte = 4
	TagBoolFalse byte = 5
	TagBoolTrue  byte = 6
	TagTombstone byte = 0xFF
)

// TombstoneValue represents a deleted MVCC record marker.
var TombstoneValue = []byte{TagTombstone}

// EncodeRowPayload packs a slice of column values into a compact binary format.
func EncodeRowPayload(values []any) []byte {
	buf := make([]byte, 0, len(values)*8+2)
	buf = binary.BigEndian.AppendUint16(buf, uint16(len(values)))

	for _, v := range values {
		if v == nil {
			buf = append(buf, TagNull)
			continue
		}
		switch val := v.(type) {
		case bool:
			if val {
				buf = append(buf, TagBoolTrue)
			} else {
				buf = append(buf, TagBoolFalse)
			}
		case int:
			buf = append(buf, TagInt64)
			buf = binary.BigEndian.AppendUint64(buf, uint64(val))
		case int32:
			buf = append(buf, TagInt64)
			buf = binary.BigEndian.AppendUint64(buf, uint64(int64(val)))
		case int64:
			buf = append(buf, TagInt64)
			buf = binary.BigEndian.AppendUint64(buf, uint64(val))
		case float32:
			buf = append(buf, TagFloat64)
			buf = binary.BigEndian.AppendUint64(buf, math.Float64bits(float64(val)))
		case float64:
			buf = append(buf, TagFloat64)
			buf = binary.BigEndian.AppendUint64(buf, math.Float64bits(val))
		case string:
			buf = append(buf, TagString)
			buf = binary.BigEndian.AppendUint32(buf, uint32(len(val)))
			buf = append(buf, val...)
		case []byte:
			buf = append(buf, TagBytes)
			buf = binary.BigEndian.AppendUint32(buf, uint32(len(val)))
			buf = append(buf, val...)
		default:
			str := fmt.Sprintf("%v", val)
			buf = append(buf, TagString)
			buf = binary.BigEndian.AppendUint32(buf, uint32(len(str)))
			buf = append(buf, str...)
		}
	}
	return buf
}

// DecodeRowPayload unpacks column values from a binary row payload into a newly allocated slice.
func DecodeRowPayload(data []byte) ([]any, error) {
	if len(data) == 0 || (len(data) == 1 && data[0] == TagTombstone) {
		return nil, nil
	}
	if len(data) < 2 {
		return nil, fmt.Errorf("row payload too short")
	}

	colCount := int(binary.BigEndian.Uint16(data[:2]))
	vals := make([]any, colCount)
	if err := DecodeRowPayloadInto(data, vals); err != nil {
		return nil, err
	}
	return vals, nil
}

// DecodeRowPayloadInto unpacks column values directly into a destination buffer without allocating a slice.
func DecodeRowPayloadInto(data []byte, dest []any) error {
	if len(data) == 0 || (len(data) == 1 && data[0] == TagTombstone) {
		return nil
	}
	if len(data) < 2 {
		return fmt.Errorf("row payload too short")
	}

	colCount := int(binary.BigEndian.Uint16(data[:2]))
	pos := 2

	limit := colCount
	if len(dest) < limit {
		limit = len(dest)
	}

	for i := 0; i < limit; i++ {
		if pos >= len(data) {
			return fmt.Errorf("unexpected end of row data at column %d", i)
		}
		tag := data[pos]
		pos++

		switch tag {
		case TagNull:
			dest[i] = nil
		case TagBoolFalse:
			dest[i] = false
		case TagBoolTrue:
			dest[i] = true
		case TagInt64:
			if pos+8 > len(data) {
				return fmt.Errorf("truncated int64 in row payload")
			}
			u := binary.BigEndian.Uint64(data[pos : pos+8])
			dest[i] = int64(u)
			pos += 8
		case TagFloat64:
			if pos+8 > len(data) {
				return fmt.Errorf("truncated float64 in row payload")
			}
			u := binary.BigEndian.Uint64(data[pos : pos+8])
			dest[i] = math.Float64frombits(u)
			pos += 8
		case TagString:
			if pos+4 > len(data) {
				return fmt.Errorf("truncated string length in row payload")
			}
			strLen := int(binary.BigEndian.Uint32(data[pos : pos+4]))
			pos += 4
			if pos+strLen > len(data) {
				return fmt.Errorf("truncated string data in row payload")
			}
			dest[i] = string(data[pos : pos+strLen])
			pos += strLen
		case TagBytes:
			if pos+4 > len(data) {
				return fmt.Errorf("truncated bytes length in row payload")
			}
			byteLen := int(binary.BigEndian.Uint32(data[pos : pos+4]))
			pos += 4
			if pos+byteLen > len(data) {
				return fmt.Errorf("truncated bytes data in row payload")
			}
			b := make([]byte, byteLen)
			copy(b, data[pos:pos+byteLen])
			dest[i] = b
			pos += byteLen
		default:
			return fmt.Errorf("unknown value tag: %d", tag)
		}
	}
	return nil
}
