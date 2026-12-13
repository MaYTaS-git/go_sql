package pgwire

import (
	"encoding/binary"
	"math"
	"strconv"
	"strings"
	"time"
	"unsafe"

	"gosql/internal/catalog"
)

var pgEpochUTC = time.Date(2000, 1, 1, 0, 0, 0, 0, time.UTC)

func decodeBindParam(raw []byte, fmtCode int16, oid catalog.OID) any {
	if fmtCode == 1 {
		switch oid {
		case catalog.OIDBool:
			return len(raw) > 0 && raw[0] != 0
		case catalog.OIDInt2:
			if len(raw) >= 2 {
				return int64(int16(binary.BigEndian.Uint16(raw[:2])))
			}
		case catalog.OIDInt4:
			if len(raw) >= 4 {
				return int64(int32(binary.BigEndian.Uint32(raw[:4])))
			}
		case catalog.OIDInt8:
			if len(raw) >= 8 {
				return int64(binary.BigEndian.Uint64(raw[:8]))
			}
		case catalog.OIDFloat4:
			if len(raw) >= 4 {
				return float64(math.Float32frombits(binary.BigEndian.Uint32(raw[:4])))
			}
		case catalog.OIDFloat8:
			if len(raw) >= 8 {
				return math.Float64frombits(binary.BigEndian.Uint64(raw[:8]))
			}
		case catalog.OIDNumeric:
			return decodeBinaryNumeric(raw)
		case catalog.OIDTimestamp, catalog.OIDTimestamptz:
			if len(raw) >= 8 {
				us := int64(binary.BigEndian.Uint64(raw[:8]))
				return pgEpochUTC.Add(time.Duration(us) * time.Microsecond).Format(time.RFC3339Nano)
			}
		case catalog.OIDDate:
			if len(raw) >= 4 {
				days := int32(binary.BigEndian.Uint32(raw[:4]))
				return pgEpochUTC.AddDate(0, 0, int(days)).Format("2006-01-02")
			}
		case catalog.OIDBytea:
			cp := make([]byte, len(raw))
			copy(cp, raw)
			return cp
		}
		return string(raw)
	}

	switch oid {
	case catalog.OIDBool:
		if len(raw) == 1 {
			return raw[0] == 't' || raw[0] == 'T' || raw[0] == '1'
		}
		return strings.EqualFold(unsafe.String(unsafe.SliceData(raw), len(raw)), "true")
	case catalog.OIDInt2, catalog.OIDInt4, catalog.OIDInt8:
		if len(raw) > 0 {
			if n, err := strconv.ParseInt(unsafe.String(unsafe.SliceData(raw), len(raw)), 10, 64); err == nil {
				return n
			}
		}
	case catalog.OIDFloat4, catalog.OIDFloat8:
		if len(raw) > 0 {
			if f, err := strconv.ParseFloat(unsafe.String(unsafe.SliceData(raw), len(raw)), 64); err == nil {
				return f
			}
		}
	}
	return string(raw)
}

func decodeBinaryNumeric(raw []byte) string {
	if len(raw) < 8 {
		return string(raw)
	}
	ndigits := int(int16(binary.BigEndian.Uint16(raw[0:2])))
	weight := int(int16(binary.BigEndian.Uint16(raw[2:4])))
	sign := binary.BigEndian.Uint16(raw[4:6])
	dscale := int(binary.BigEndian.Uint16(raw[6:8]))
	if sign == 0xC000 {
		return "NaN"
	}
	if ndigits <= 0 {
		return "0"
	}
	var digitStack [32]uint16
	digits := digitStack[:0]
	for i := 0; i < ndigits && 8+i*2+2 <= len(raw); i++ {
		digits = append(digits, binary.BigEndian.Uint16(raw[8+i*2:10+i*2]))
	}
	var stack [64]byte
	buf := stack[:0]
	if sign == 0x4000 {
		buf = append(buf, '-')
	}
	dIdx := 0
	if weight < 0 {
		buf = append(buf, '0')
	} else {
		for g := 0; g <= weight; g++ {
			var v uint16
			if dIdx < len(digits) {
				v = digits[dIdx]
				dIdx++
			}
			if g == 0 {
				buf = strconv.AppendInt(buf, int64(v), 10)
			} else {
				buf = append(buf, '0'+byte(v/1000), '0'+byte((v/100)%10), '0'+byte((v/10)%10), '0'+byte(v%10))
			}
		}
	}
	if dscale > 0 {
		buf = append(buf, '.')
		written := 0
		if weight < -1 {
			for k := 0; k < -weight-1 && written < dscale; k++ {
				for d := 0; d < 4 && written < dscale; d++ {
					buf = append(buf, '0')
					written++
				}
			}
		}
		for written < dscale {
			var v uint16
			if dIdx < len(digits) {
				v = digits[dIdx]
				dIdx++
			}
			var g4 [4]byte
			g4[0] = '0' + byte(v/1000)
			g4[1] = '0' + byte((v/100)%10)
			g4[2] = '0' + byte((v/10)%10)
			g4[3] = '0' + byte(v%10)
			take := dscale - written
			if take > 4 {
				take = 4
			}
			buf = append(buf, g4[:take]...)
			written += take
		}
	}
	return string(buf)
}
