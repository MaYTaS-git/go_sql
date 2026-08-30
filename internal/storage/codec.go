package storage

import (
	"bytes"
	"encoding/binary"
	"fmt"
	"math"
)

// Memcomparable order-preserving key encoding helpers.

// EncodeInt64 encodes an int64 such that bytes sort identical to numeric order.
func EncodeInt64(buf []byte, v int64) []byte {
	// Flip sign bit: -1 (0xFFFF...) becomes 0x7FFF..., 0 becomes 0x8000...
	u := uint64(v) ^ (1 << 63)
	var b [8]byte
	binary.BigEndian.PutUint64(b[:], u)
	return append(buf, b[:]...)
}

// DecodeInt64 decodes a memcomparable int64.
func DecodeInt64(b []byte) (int64, []byte, error) {
	if len(b) < 8 {
		return 0, nil, fmt.Errorf("insufficient bytes to decode int64: %d", len(b))
	}
	u := binary.BigEndian.Uint64(b[:8]) ^ (1 << 63)
	return int64(u), b[8:], nil
}

// EncodeUint64 encodes a uint64 in big-endian order.
func EncodeUint64(buf []byte, v uint64) []byte {
	var b [8]byte
	binary.BigEndian.PutUint64(b[:], v)
	return append(buf, b[:]...)
}

// DecodeUint64 decodes big-endian uint64.
func DecodeUint64(b []byte) (uint64, []byte, error) {
	if len(b) < 8 {
		return 0, nil, fmt.Errorf("insufficient bytes to decode uint64: %d", len(b))
	}
	return binary.BigEndian.Uint64(b[:8]), b[8:], nil
}

// EncodeFloat64 encodes a float64 in order-preserving format.
func EncodeFloat64(buf []byte, v float64) []byte {
	u := math.Float64bits(v)
	if u&(1<<63) != 0 {
		u = ^u // Negative float: invert all bits
	} else {
		u ^= (1 << 63) // Positive float: flip sign bit
	}
	var b [8]byte
	binary.BigEndian.PutUint64(b[:], u)
	return append(buf, b[:]...)
}

// DecodeFloat64 decodes an order-preserving float64.
func DecodeFloat64(b []byte) (float64, []byte, error) {
	if len(b) < 8 {
		return 0, nil, fmt.Errorf("insufficient bytes to decode float64: %d", len(b))
	}
	u := binary.BigEndian.Uint64(b[:8])
	if u&(1<<63) != 0 {
		u ^= (1 << 63)
	} else {
		u = ^u
	}
	return math.Float64frombits(u), b[8:], nil
}

// EncodeString encodes bytes/strings with escaping for null bytes.
// Escaping: 0x00 -> 0x00 0xFF; End marker: 0x00 0x00.
func EncodeString(buf []byte, s string) []byte {
	for i := 0; i < len(s); i++ {
		if s[i] == 0x00 {
			buf = append(buf, 0x00, 0xFF)
		} else {
			buf = append(buf, s[i])
		}
	}
	return append(buf, 0x00, 0x00)
}

// DecodeString decodes an escaped string.
func DecodeString(b []byte) (string, []byte, error) {
	var sb bytes.Buffer
	for i := 0; i < len(b); i++ {
		if b[i] == 0x00 {
			if i+1 >= len(b) {
				return "", nil, fmt.Errorf("malformed encoded string: dangling 0x00")
			}
			if b[i+1] == 0x00 { // Terminator
				return sb.String(), b[i+2:], nil
			}
			if b[i+1] == 0xFF { // Escaped 0x00
				sb.WriteByte(0x00)
				i++
				continue
			}
			return "", nil, fmt.Errorf("invalid escape sequence in string: 0x00 0x%02X", b[i+1])
		}
		sb.WriteByte(b[i])
	}
	return "", nil, fmt.Errorf("unterminated encoded string")
}

// EncodeTableRowKey builds the MVCC row key: /t/{table_id}/0/{primary_key}/{version_ts_desc}
func EncodeTableRowKey(tableID uint32, pkBytes []byte, ts uint64) []byte {
	key := make([]byte, 0, 1+4+1+len(pkBytes)+8)
	key = append(key, 't')
	key = binary.BigEndian.AppendUint32(key, tableID)
	key = append(key, 0) // 0 for primary data
	key = append(key, pkBytes...)
	// Invert timestamp for descending sort (latest version first)
	key = binary.BigEndian.AppendUint64(key, ^ts)
	return key
}

// EncodeTablePrefix builds a prefix search key: /t/{table_id}/0/
func EncodeTablePrefix(tableID uint32) []byte {
	key := make([]byte, 0, 6)
	key = append(key, 't')
	key = binary.BigEndian.AppendUint32(key, tableID)
	key = append(key, 0)
	return key
}

// EncodeRowPrefix builds the prefix for all versions of a specific row: /t/{table_id}/0/{pk}
func EncodeRowPrefix(tableID uint32, pkBytes []byte) []byte {
	key := make([]byte, 0, 6+len(pkBytes))
	key = append(key, 't')
	key = binary.BigEndian.AppendUint32(key, tableID)
	key = append(key, 0)
	key = append(key, pkBytes...)
	return key
}

// ExtractTimestampFromKey extracts the timestamp from a table row key.
func ExtractTimestampFromKey(key []byte) (uint64, error) {
	if len(key) < 8 {
		return 0, fmt.Errorf("key too short for timestamp")
	}
	inverted := binary.BigEndian.Uint64(key[len(key)-8:])
	return ^inverted, nil
}
