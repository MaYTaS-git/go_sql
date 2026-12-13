package storage

import (
	"encoding/binary"
	"fmt"
	"math"
	"slices"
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
	TagVector    byte = 7
	TagTombstone byte = 0xFF
)

// TombstoneValue represents a deleted MVCC record marker.
var TombstoneValue = []byte{TagTombstone}

// EncodeRowPayload packs a slice of column values into a compact binary format.
func EncodeRowPayload(values []any) []byte {
	return EncodeRowPayloadInto(make([]byte, 0, len(values)*9+2), values)
}

// EncodeRowPayloadInto appends an encoded row payload into buf and returns the extended slice.
func EncodeRowPayloadInto(buf []byte, values []any) []byte {
	buf = binary.BigEndian.AppendUint16(buf, uint16(len(values)))
	for _, v := range values {
		buf = AppendEncodedValue(buf, v)
	}
	return buf
}

// AppendEncodedValue appends a single tagged value to a binary row payload buffer.
func AppendEncodedValue(buf []byte, v any) []byte {
	if v == nil {
		return append(buf, TagNull)
	}
	switch val := v.(type) {
	case bool:
		if val {
			return append(buf, TagBoolTrue)
		}
		return append(buf, TagBoolFalse)
	case int:
		buf = append(buf, TagInt64)
		return binary.BigEndian.AppendUint64(buf, uint64(val))
	case int16:
		buf = append(buf, TagInt64)
		return binary.BigEndian.AppendUint64(buf, uint64(int64(val)))
	case int32:
		buf = append(buf, TagInt64)
		return binary.BigEndian.AppendUint64(buf, uint64(int64(val)))
	case int64:
		buf = append(buf, TagInt64)
		return binary.BigEndian.AppendUint64(buf, uint64(val))
	case float32:
		buf = append(buf, TagFloat64)
		return binary.BigEndian.AppendUint64(buf, math.Float64bits(float64(val)))
	case float64:
		buf = append(buf, TagFloat64)
		return binary.BigEndian.AppendUint64(buf, math.Float64bits(val))
	case string:
		buf = slices.Grow(buf, 5+len(val))
		buf = append(buf, TagString)
		buf = binary.BigEndian.AppendUint32(buf, uint32(len(val)))
		return append(buf, val...)
	case []byte:
		buf = slices.Grow(buf, 5+len(val))
		buf = append(buf, TagBytes)
		buf = binary.BigEndian.AppendUint32(buf, uint32(len(val)))
		return append(buf, val...)
	case []float64:
		buf = slices.Grow(buf, 5+len(val)*8)
		buf = append(buf, TagVector)
		buf = binary.BigEndian.AppendUint32(buf, uint32(len(val)))
		for _, f := range val {
			buf = binary.BigEndian.AppendUint64(buf, math.Float64bits(f))
		}
		return buf
	case []float32:
		buf = slices.Grow(buf, 5+len(val)*8)
		buf = append(buf, TagVector)
		buf = binary.BigEndian.AppendUint32(buf, uint32(len(val)))
		for _, f := range val {
			buf = binary.BigEndian.AppendUint64(buf, math.Float64bits(float64(f)))
		}
		return buf
	default:
		str := fmt.Sprintf("%v", val)
		buf = append(buf, TagString)
		buf = binary.BigEndian.AppendUint32(buf, uint32(len(str)))
		return append(buf, str...)
	}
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

// DecodeRowPayloadInto unpacks column values directly into a destination slice, clearing trailing slots.
func DecodeRowPayloadInto(data []byte, dest []any) error {
	return DecodeRowSlotsInto(data, nil, dest)
}

// DecodeRowSlotsInto unpacks row payload slots into dest using an optional slotToOut mapping.
// If slotToOut is nil, slot i maps directly to dest[i].
func DecodeRowSlotsInto(data []byte, slotToOut []int, dest []any) error {
	for i := range dest {
		dest[i] = nil
	}
	if len(data) == 0 || (len(data) == 1 && data[0] == TagTombstone) {
		return nil
	}
	if len(data) < 2 {
		return fmt.Errorf("row payload too short")
	}

	slotCount := int(binary.BigEndian.Uint16(data[:2]))
	pos := 2

	for slot := 0; slot < slotCount; slot++ {
		if pos >= len(data) {
			return fmt.Errorf("unexpected end of row data at slot %d", slot)
		}
		outIdx := slot
		if slotToOut != nil {
			if slot >= len(slotToOut) {
				outIdx = -1
			} else {
				outIdx = slotToOut[slot]
			}
		}
		if outIdx >= len(dest) {
			outIdx = -1
		}

		tag := data[pos]
		pos++

		var err error
		if outIdx < 0 {
			pos, err = skipRowValue(data, pos, tag)
			if err != nil {
				return err
			}
			continue
		}

		dest[outIdx], pos, err = readRowValue(data, pos, tag)
		if err != nil {
			return err
		}
	}
	return nil
}

func readRowValue(data []byte, pos int, tag byte) (any, int, error) {
	switch tag {
	case TagNull:
		return nil, pos, nil
	case TagBoolFalse:
		return false, pos, nil
	case TagBoolTrue:
		return true, pos, nil
	case TagInt64:
		if pos+8 > len(data) {
			return nil, pos, fmt.Errorf("truncated int64 in row payload")
		}
		return int64(binary.BigEndian.Uint64(data[pos : pos+8])), pos + 8, nil
	case TagFloat64:
		if pos+8 > len(data) {
			return nil, pos, fmt.Errorf("truncated float64 in row payload")
		}
		return math.Float64frombits(binary.BigEndian.Uint64(data[pos : pos+8])), pos + 8, nil
	case TagString:
		if pos+4 > len(data) {
			return nil, pos, fmt.Errorf("truncated string length in row payload")
		}
		n := int(binary.BigEndian.Uint32(data[pos : pos+4]))
		pos += 4
		if pos+n > len(data) {
			return nil, pos, fmt.Errorf("truncated string data in row payload")
		}
		return string(data[pos : pos+n]), pos + n, nil
	case TagBytes:
		if pos+4 > len(data) {
			return nil, pos, fmt.Errorf("truncated bytes length in row payload")
		}
		n := int(binary.BigEndian.Uint32(data[pos : pos+4]))
		pos += 4
		if pos+n > len(data) {
			return nil, pos, fmt.Errorf("truncated bytes data in row payload")
		}
		b := make([]byte, n)
		copy(b, data[pos:pos+n])
		return b, pos + n, nil
	case TagVector:
		if pos+4 > len(data) {
			return nil, pos, fmt.Errorf("truncated vector length in row payload")
		}
		dim := int(binary.BigEndian.Uint32(data[pos : pos+4]))
		pos += 4
		if pos+dim*8 > len(data) {
			return nil, pos, fmt.Errorf("truncated vector data in row payload")
		}
		vec := make([]float64, dim)
		for d := range dim {
			vec[d] = math.Float64frombits(binary.BigEndian.Uint64(data[pos : pos+8]))
			pos += 8
		}
		return vec, pos, nil
	default:
		return nil, pos, fmt.Errorf("unknown value tag: %d", tag)
	}
}

func skipRowValue(data []byte, pos int, tag byte) (int, error) {
	switch tag {
	case TagNull, TagBoolFalse, TagBoolTrue:
		return pos, nil
	case TagInt64, TagFloat64:
		if pos+8 > len(data) {
			return pos, fmt.Errorf("truncated fixed value in row payload")
		}
		return pos + 8, nil
	case TagString, TagBytes:
		if pos+4 > len(data) {
			return pos, fmt.Errorf("truncated varlen length in row payload")
		}
		n := int(binary.BigEndian.Uint32(data[pos : pos+4]))
		pos += 4
		if pos+n > len(data) {
			return pos, fmt.Errorf("truncated varlen data in row payload")
		}
		return pos + n, nil
	case TagVector:
		if pos+4 > len(data) {
			return pos, fmt.Errorf("truncated vector length in row payload")
		}
		dim := int(binary.BigEndian.Uint32(data[pos : pos+4]))
		pos += 4
		if pos+dim*8 > len(data) {
			return pos, fmt.Errorf("truncated vector data in row payload")
		}
		return pos + dim*8, nil
	default:
		return pos, fmt.Errorf("unknown value tag: %d", tag)
	}
}

// FindRowSlotSpans scans binary row slot offsets [start, end) without decoding cell values.
func FindRowSlotSpans(data []byte, dst [][2]int) ([][2]int, error) {
	if len(data) < 2 {
		return nil, fmt.Errorf("row payload too short")
	}
	slotCount := int(binary.BigEndian.Uint16(data[:2]))
	pos := 2
	dst = dst[:0]
	for slot := 0; slot < slotCount; slot++ {
		if pos >= len(data) {
			return nil, fmt.Errorf("unexpected end of row data at slot %d", slot)
		}
		start := pos
		tag := data[pos]
		pos++
		var err error
		pos, err = skipRowValue(data, pos, tag)
		if err != nil {
			return nil, err
		}
		dst = append(dst, [2]int{start, pos})
	}
	return dst, nil
}
