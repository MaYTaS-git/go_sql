package storage

import (
	"encoding/binary"
	"fmt"
)

// ValueTag kind tags used when decoding compact index keys.
const (
	KeyKindBool int = iota
	KeyKindInt64
	KeyKindFloat64
	KeyKindString
)

// DecodeKeySegment decodes a single memcomparable column segment from an encoded key slice
// and returns the decoded Go value alongside remaining unread bytes.
func DecodeKeySegment(b []byte, kind int) (any, []byte, error) {
	switch kind {
	case KeyKindBool:
		if len(b) < 1 {
			return nil, nil, fmt.Errorf("insufficient bytes to decode bool")
		}
		return b[0] != 0, b[1:], nil
	case KeyKindInt64:
		v, rem, err := DecodeInt64(b)
		if err != nil {
			return nil, nil, err
		}
		return v, rem, nil
	case KeyKindFloat64:
		v, rem, err := DecodeFloat64(b)
		if err != nil {
			return nil, nil, err
		}
		return v, rem, nil
	case KeyKindString:
		v, rem, err := DecodeString(b)
		if err != nil {
			return nil, nil, err
		}
		return v, rem, nil
	default:
		return nil, nil, fmt.Errorf("unsupported index key segment kind %d", kind)
	}
}

// StripeForKey computes a deterministic stripe lock bucket for (tableID, pkBytes).
func StripeForKey(tableID uint32, pkBytes []byte) uint32 {
	var h uint32 = 2166136261
	h ^= tableID
	h *= 16777619
	for _, b := range pkBytes {
		h ^= uint32(b)
		h *= 16777619
	}
	return h & stripeMask
}

// ExtractPKFromIndexKey extracts the primary key bytes from a secondary index key.
func ExtractPKFromIndexKey(key []byte) ([]byte, error) {
	if len(key) < 9+2+8 {
		return nil, fmt.Errorf("index key too short: %d", len(key))
	}
	pkLen := int(binary.BigEndian.Uint16(key[len(key)-10 : len(key)-8]))
	pkStart := len(key) - 10 - pkLen
	if pkStart < 9 {
		return nil, fmt.Errorf("corrupt pk length in index key")
	}
	return key[pkStart : len(key)-10], nil
}

// ExtractTimestampFromKey extracts the timestamp from a table row or index key.
func ExtractTimestampFromKey(key []byte) (uint64, error) {
	if len(key) < 8 {
		return 0, fmt.Errorf("key too short for timestamp")
	}
	inverted := binary.BigEndian.Uint64(key[len(key)-8:])
	return ^inverted, nil
}
