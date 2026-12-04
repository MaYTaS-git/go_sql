package storage

import "fmt"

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
