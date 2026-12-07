package pgwire

import (
	"bytes"
	"encoding/binary"
	"strconv"

	"gosql/internal/catalog"
	"gosql/internal/cluster"
)

func oidToDataType(oid catalog.OID) catalog.DataType {
	switch oid {
	case catalog.OIDBool:
		return catalog.TypeBool
	case catalog.OIDInt2:
		return catalog.TypeInt16
	case catalog.OIDInt4:
		return catalog.TypeInt32
	case catalog.OIDInt8:
		return catalog.TypeInt64
	case catalog.OIDFloat4:
		return catalog.TypeFloat32
	case catalog.OIDFloat8:
		return catalog.TypeFloat64
	case catalog.OIDBytea:
		return catalog.TypeBytes
	case catalog.OIDTimestamp, catalog.OIDTimestamptz, catalog.OIDDate:
		return catalog.TypeTimestamp
	case catalog.OIDVector:
		return catalog.TypeVector
	case catalog.OIDJSON, catalog.OIDJSONB:
		return catalog.TypeJSON
	case catalog.OIDUUID:
		return catalog.TypeUUID
	case catalog.OIDNumeric:
		return catalog.TypeNumeric
	default:
		return catalog.TypeString
	}
}

func decodePGTextCell(raw string, dt catalog.DataType) any {
	switch dt {
	case catalog.TypeBool:
		if b, err := strconv.ParseBool(raw); err == nil {
			return b
		}
		return raw == "t" || raw == "true"
	case catalog.TypeInt16, catalog.TypeInt32, catalog.TypeInt64:
		if v, err := strconv.ParseInt(raw, 10, 64); err == nil {
			return v
		}
	case catalog.TypeFloat32, catalog.TypeFloat64:
		if v, err := strconv.ParseFloat(raw, 64); err == nil {
			return v
		}
	}
	return raw
}

func parseCapturedPGFrames(raw []byte) cluster.ShardResult {
	var res cluster.ShardResult
	pos := 0
	for pos+5 <= len(raw) {
		mtype := raw[pos]
		total := int(binary.BigEndian.Uint32(raw[pos+1 : pos+5]))
		if total < 4 || pos+1+total > len(raw) {
			break
		}
		pay := raw[pos+5 : pos+1+total]
		pos += 1 + total
		switch mtype {
		case TypeRowDescription:
			if len(pay) >= 2 {
				nc := int(binary.BigEndian.Uint16(pay[:2]))
				p := 2
				res.Cols = make([]catalog.Column, 0, nc)
				for i := 0; i < nc && p < len(pay); i++ {
					end := bytes.IndexByte(pay[p:], 0)
					if end < 0 || p+end+19 > len(pay) {
						break
					}
					cName := string(pay[p : p+end])
					p += end + 1
					oid := catalog.OID(binary.BigEndian.Uint32(pay[p+6 : p+10]))
					p += 18
					res.Cols = append(res.Cols, catalog.Column{ID: uint32(i + 1), Slot: i, Name: cName, Type: oidToDataType(oid)})
				}
			}
		case TypeDataRow:
			if len(pay) >= 2 {
				nc := int(binary.BigEndian.Uint16(pay[:2]))
				p := 2
				row := make([]any, nc)
				for i := 0; i < nc && p+4 <= len(pay); i++ {
					ln := int(int32(binary.BigEndian.Uint32(pay[p : p+4])))
					p += 4
					if ln < 0 {
						row[i] = nil
						continue
					}
					if p+ln > len(pay) {
						break
					}
					dt := catalog.TypeString
					if i < len(res.Cols) {
						dt = res.Cols[i].Type
					}
					row[i] = decodePGTextCell(string(pay[p:p+ln]), dt)
					p += ln
				}
				res.Rows = append(res.Rows, row)
			}
		case TypeCommandComplete:
			res.Tag = string(bytes.TrimRight(pay, "\x00"))
		case TypeErrorResponse:
			fields := bytes.Split(pay, []byte{0})
			for _, f := range fields {
				if len(f) > 1 && f[0] == 'C' {
					res.SQLState = string(f[1:])
				} else if len(f) > 1 && f[0] == 'M' {
					res.ErrStr = string(f[1:])
				}
			}
			if res.SQLState == "" {
				res.SQLState = "XX000"
			}
		}
	}
	return res
}
