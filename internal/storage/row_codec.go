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

// DecodeRowPayload unpacks column values from a binary row payload.
func DecodeRowPayload(data []byte) ([]any, error) {
	if len(data) == 0 {
		return nil, nil
	}
	if len(data) == 1 && data[0] == TagTombstone {
		return nil, nil // Tombstone (deleted row)
	}
	if len(data) < 2 {
		return nil, fmt.Errorf("row payload too short")
	}

	colCount := int(binary.BigEndian.Uint16(data[:2]))
	pos := 2
	vals := make([]any, colCount)

	for i := 0; i < colCount; i++ {
		if pos >= len(data) {
			return nil, fmt.Errorf("unexpected end of row data at column %d", i)
		}
		tag := data[pos]
		pos++

		switch tag {
		case TagNull:
			vals[i] = nil
		case TagBoolFalse:
			vals[i] = false
		case TagBoolTrue:
			vals[i] = true
		case TagInt64:
			if pos+8 > len(data) {
				return nil, fmt.Errorf("truncated int64 in row payload")
			}
			u := binary.BigEndian.Uint64(data[pos : pos+8])
			vals[i] = int64(u)
			pos += 8
		case TagFloat64:
			if pos+8 > len(data) {
				return nil, fmt.Errorf("truncated float64 in row payload")
			}
			u := binary.BigEndian.Uint64(data[pos : pos+8])
			vals[i] = math.Float64frombits(u)
			pos += 8
		case TagString:
			if pos+4 > len(data) {
				return nil, fmt.Errorf("truncated string length in row payload")
			}
			strLen := int(binary.BigEndian.Uint32(data[pos : pos+4]))
			pos += 4
			if pos+strLen > len(data) {
				return nil, fmt.Errorf("truncated string data in row payload")
			}
			vals[i] = string(data[pos : pos+strLen])
			pos += strLen
		case TagBytes:
			if pos+4 > len(data) {
				return nil, fmt.Errorf("truncated bytes length in row payload")
			}
			byteLen := int(binary.BigEndian.Uint32(data[pos : pos+4]))
			pos += 4
			if pos+byteLen > len(data) {
				return nil, fmt.Errorf("truncated bytes data in row payload")
			}
			b := make([]byte, byteLen)
			copy(b, data[pos:pos+byteLen])
			vals[i] = b
			pos += byteLen
		default:
			return nil, fmt.Errorf("unknown value tag: %d", tag)
		}
	}
	return vals, nil
}
