package storage

import (
	"bytes"
	"encoding/binary"
	"fmt"
	"math"
	"strings"
)

// Memcomparable order-preserving key encoding helpers.

// EncodeInt64 encodes an int64 such that bytes sort identical to numeric order.
func EncodeInt64(buf []byte, v int64) []byte {
	u := uint64(v) ^ (1 << 63)
	return binary.BigEndian.AppendUint64(buf, u)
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
	return binary.BigEndian.AppendUint64(buf, v)
}

// DecodeUint64 decodes big-endian uint64.
func DecodeUint64(b []byte) (uint64, []byte, error) {
	if len(b) < 8 {
		return 0, nil, fmt.Errorf("insufficient bytes to decode uint64: %d", len(b))
	}
	return binary.BigEndian.Uint64(b[:8]), b[8:], nil
}

// EncodeBool encodes a bool in order-preserving format (false < true).
func EncodeBool(buf []byte, b bool) []byte {
	if b {
		return append(buf, 1)
	}
	return append(buf, 0)
}

// EncodeFloat64 encodes a float64 in order-preserving format.
func EncodeFloat64(buf []byte, v float64) []byte {
	u := math.Float64bits(v)
	if u&(1<<63) != 0 {
		u = ^u
	} else {
		u ^= (1 << 63)
	}
	return binary.BigEndian.AppendUint64(buf, u)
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
	if strings.IndexByte(s, 0) < 0 {
		buf = append(buf, s...)
		return append(buf, 0x00, 0x00)
	}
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
	firstZero := bytes.IndexByte(b, 0x00)
	if firstZero < 0 {
		return "", nil, fmt.Errorf("unterminated encoded string")
	}
	if firstZero+1 >= len(b) {
		return "", nil, fmt.Errorf("malformed encoded string: dangling 0x00")
	}
	if b[firstZero+1] == 0x00 {
		return string(b[:firstZero]), b[firstZero+2:], nil
	}
	var sb strings.Builder
	sb.Grow(firstZero + 16)
	sb.Write(b[:firstZero])
	for i := firstZero; i < len(b); i++ {
		if b[i] == 0x00 {
			if i+1 >= len(b) {
				return "", nil, fmt.Errorf("malformed encoded string: dangling 0x00")
			}
			if b[i+1] == 0x00 {
				return sb.String(), b[i+2:], nil
			}
			if b[i+1] == 0xFF {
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

// EncodeBytes encodes raw bytes with null-byte escaping without string allocation.
func EncodeBytes(buf []byte, b []byte) []byte {
	if bytes.IndexByte(b, 0) < 0 {
		buf = append(buf, b...)
		return append(buf, 0x00, 0x00)
	}
	for _, c := range b {
		if c == 0x00 {
			buf = append(buf, 0x00, 0xFF)
		} else {
			buf = append(buf, c)
		}
	}
	return append(buf, 0x00, 0x00)
}

// EncodeKeyValue appends a memcomparable key segment for an arbitrary Go value.
func EncodeKeyValue(buf []byte, v any) []byte {
	if v == nil {
		return append(buf, 0)
	}
	switch val := v.(type) {
	case bool:
		return EncodeBool(buf, val)
	case int:
		return EncodeInt64(buf, int64(val))
	case int16:
		return EncodeInt64(buf, int64(val))
	case int32:
		return EncodeInt64(buf, int64(val))
	case int64:
		return EncodeInt64(buf, val)
	case float32:
		return EncodeFloat64(buf, float64(val))
	case float64:
		return EncodeFloat64(buf, val)
	case string:
		return EncodeString(buf, val)
	case []byte:
		return EncodeBytes(buf, val)
	default:
		return EncodeString(buf, fmt.Sprintf("%v", val))
	}
}

// EncodeTableRowKey builds the MVCC row key: 't'/{table_id}/0/{primary_key}/{version_ts_desc}
func EncodeTableRowKey(tableID uint32, pkBytes []byte, ts uint64) []byte {
	return EncodeTableRowKeyInto(make([]byte, 0, 14+len(pkBytes)), tableID, pkBytes, ts)
}

// EncodeTableRowKeyInto appends the MVCC row key into dst.
func EncodeTableRowKeyInto(dst []byte, tableID uint32, pkBytes []byte, ts uint64) []byte {
	dst = append(dst, 't')
	dst = binary.BigEndian.AppendUint32(dst, tableID)
	dst = append(dst, 0)
	dst = append(dst, pkBytes...)
	return binary.BigEndian.AppendUint64(dst, ^ts)
}

// EncodeTablePrefix builds a prefix search key: 't'/{table_id}/0
func EncodeTablePrefix(tableID uint32) []byte {
	key := make([]byte, 0, 6)
	key = append(key, 't')
	key = binary.BigEndian.AppendUint32(key, tableID)
	key = append(key, 0)
	return key
}

// EncodeTableUpperBound builds the exclusive upper bound for a table's primary data.
func EncodeTableUpperBound(tableID uint32) []byte {
	key := make([]byte, 0, 6)
	key = append(key, 't')
	key = binary.BigEndian.AppendUint32(key, tableID)
	key = append(key, 1)
	return key
}

// EncodeRowPrefix builds the prefix for all versions of a specific row: 't'/{table_id}/0/{pk}
func EncodeRowPrefix(tableID uint32, pkBytes []byte) []byte {
	return EncodeRowPrefixInto(make([]byte, 0, 6+len(pkBytes)), tableID, pkBytes)
}

// EncodeRowPrefixInto appends the row prefix into dst.
func EncodeRowPrefixInto(dst []byte, tableID uint32, pkBytes []byte) []byte {
	dst = append(dst, 't')
	dst = binary.BigEndian.AppendUint32(dst, tableID)
	dst = append(dst, 0)
	return append(dst, pkBytes...)
}

// EncodeIndexKey builds an MVCC secondary index key:
// 'i'/{table_id(4)}/{index_id(4)}/{indexed_bytes}/{pk_bytes}/{pk_len(2)}/{^ts(8)}
func EncodeIndexKey(tableID, indexID uint32, indexedBytes, pkBytes []byte, ts uint64) []byte {
	return EncodeIndexKeyInto(make([]byte, 0, 19+len(indexedBytes)+len(pkBytes)), tableID, indexID, indexedBytes, pkBytes, ts)
}

// EncodeIndexEntryPrefixInto appends 'i'/{table_id}/{index_id}/{indexed_bytes}/{pk_bytes}/{pk_len(2)} into dst.
func EncodeIndexEntryPrefixInto(dst []byte, tableID, indexID uint32, indexedBytes, pkBytes []byte) []byte {
	dst = append(dst, 'i')
	dst = binary.BigEndian.AppendUint32(dst, tableID)
	dst = binary.BigEndian.AppendUint32(dst, indexID)
	dst = append(dst, indexedBytes...)
	dst = append(dst, pkBytes...)
	return binary.BigEndian.AppendUint16(dst, uint16(len(pkBytes)))
}

// EncodeIndexKeyInto appends an MVCC secondary index key into dst.
func EncodeIndexKeyInto(dst []byte, tableID, indexID uint32, indexedBytes, pkBytes []byte, ts uint64) []byte {
	dst = EncodeIndexEntryPrefixInto(dst, tableID, indexID, indexedBytes, pkBytes)
	return binary.BigEndian.AppendUint64(dst, ^ts)
}

// EncodeIndexPrefix builds a prefix for seeking a secondary index value: 'i'/{table_id}/{index_id}/{indexed_bytes}
func EncodeIndexPrefix(tableID, indexID uint32, indexedBytes []byte) []byte {
	return EncodeIndexPrefixInto(make([]byte, 0, 9+len(indexedBytes)), tableID, indexID, indexedBytes)
}

// EncodeIndexPrefixInto appends 'i'/{table_id}/{index_id}/{indexed_bytes} into dst.
func EncodeIndexPrefixInto(dst []byte, tableID, indexID uint32, indexedBytes []byte) []byte {
	dst = append(dst, 'i')
	dst = binary.BigEndian.AppendUint32(dst, tableID)
	dst = binary.BigEndian.AppendUint32(dst, indexID)
	return append(dst, indexedBytes...)
}

// EncodeIndexTablePrefix builds the prefix covering all secondary indexes of a table.
func EncodeIndexTablePrefix(tableID uint32) []byte {
	key := make([]byte, 0, 5)
	key = append(key, 'i')
	return binary.BigEndian.AppendUint32(key, tableID)
}

// EncodeIndexTableUpperBound builds the exclusive upper bound for a table's secondary indexes.
func EncodeIndexTableUpperBound(tableID uint32) []byte {
	key := make([]byte, 0, 5)
	key = append(key, 'i')
	return binary.BigEndian.AppendUint32(key, tableID+1)
}

// PrefixUpperBound returns the exclusive upper bound for a key prefix (standard PrefixNext).
func PrefixUpperBound(prefix []byte) []byte {
	return PrefixUpperBoundInto(nil, prefix)
}

// PrefixUpperBoundInto writes the exclusive upper bound for prefix into dst.
func PrefixUpperBoundInto(dst, prefix []byte) []byte {
	for i := len(prefix) - 1; i >= 0; i-- {
		if prefix[i] < 0xFF {
			dst = append(dst[:0], prefix[:i+1]...)
			dst[i]++
			return dst
		}
	}
	return nil
}
