package pgwire

import (
	"encoding/binary"
	"fmt"
	"io"
	"math"
	"strconv"

	"gosql/internal/catalog"
	"gosql/internal/storage"
)

// WriteDataRowFromRawPayload serializes a raw encoded row directly to PG DataRow ('D') wire bytes
// without allocating an intermediate []any slice or heap strings.
// Returns (false, nil) if the table exceeds the stack slot budget (>32 columns).
func WriteDataRowFromRawPayload(
	w io.Writer,
	raw []byte,
	tbl *catalog.Table,
	outCols []catalog.Column,
	colIdx []int,
	formats []int16,
	scratch *[]byte,
) (bool, error) {
	if tbl.SlotCount() > 32 || len(outCols) > 32 {
		return false, nil
	}

	var slotTags [32]byte
	var slotStart [32]int32
	var slotEnd [32]int32
	slotCount := 0

	if len(raw) > 0 && !(len(raw) == 1 && raw[0] == storage.TagTombstone) {
		if len(raw) < 2 {
			return false, fmt.Errorf("row payload too short")
		}
		slotCount = int(binary.BigEndian.Uint16(raw[:2]))
		if slotCount > len(slotTags) {
			return false, nil
		}
		pos := 2
		for s := 0; s < slotCount; s++ {
			if pos >= len(raw) {
				return false, fmt.Errorf("unexpected end of row data at slot %d", s)
			}
			tag := raw[pos]
			pos++
			slotTags[s] = tag
			switch tag {
			case storage.TagNull, storage.TagBoolFalse, storage.TagBoolTrue:
				slotStart[s] = int32(pos)
				slotEnd[s] = int32(pos)
			case storage.TagInt64, storage.TagFloat64:
				if pos+8 > len(raw) {
					return false, fmt.Errorf("truncated fixed value in row payload")
				}
				slotStart[s] = int32(pos)
				slotEnd[s] = int32(pos + 8)
				pos += 8
			case storage.TagString, storage.TagBytes:
				if pos+4 > len(raw) {
					return false, fmt.Errorf("truncated varlen length in row payload")
				}
				n := int(binary.BigEndian.Uint32(raw[pos : pos+4]))
				pos += 4
				if n < 0 || pos+n > len(raw) {
					return false, fmt.Errorf("truncated varlen data in row payload")
				}
				slotStart[s] = int32(pos)
				slotEnd[s] = int32(pos + n)
				pos += n
			case storage.TagVector:
				if pos+4 > len(raw) {
					return false, fmt.Errorf("truncated vector length in row payload")
				}
				dim := int(binary.BigEndian.Uint32(raw[pos : pos+4]))
				pos += 4
				if dim < 0 || pos+dim*8 > len(raw) {
					return false, fmt.Errorf("truncated vector data in row payload")
				}
				slotStart[s] = int32(pos)
				slotEnd[s] = int32(pos + dim*8)
				pos += dim * 8
			default:
				return false, fmt.Errorf("unknown value tag: %d", tag)
			}
		}
	}

	if scratch == nil {
		var local [512]byte
		buf := appendRawDataRow(local[:0], raw, tbl, outCols, colIdx, formats, slotCount, &slotTags, &slotStart, &slotEnd)
		_, err := w.Write(buf)
		return true, err
	}
	buf := appendRawDataRow((*scratch)[:0], raw, tbl, outCols, colIdx, formats, slotCount, &slotTags, &slotStart, &slotEnd)
	*scratch = buf
	_, err := w.Write(buf)
	return true, err
}

func appendRawDataRow(
	buf []byte,
	raw []byte,
	tbl *catalog.Table,
	outCols []catalog.Column,
	colIdx []int,
	formats []int16,
	slotCount int,
	slotTags *[32]byte,
	slotStart, slotEnd *[32]int32,
) []byte {
	start := len(buf)
	buf = append(buf, TypeDataRow, 0, 0, 0, 0)
	buf = binary.BigEndian.AppendUint16(buf, uint16(len(outCols)))
	var tmp [64]byte
	allText := len(formats) == 0 || (len(formats) == 1 && formats[0] == 0)

	for i := range outCols {
		tblCol := i
		if colIdx != nil {
			tblCol = colIdx[i]
		}
		slot := tbl.GetSlot(tblCol)
		if slot < 0 || slot >= slotCount || slotTags[slot] == storage.TagNull {
			buf = binary.BigEndian.AppendUint32(buf, 0xFFFFFFFF)
			continue
		}

		tag := slotTags[slot]
		valRaw := raw[slotStart[slot]:slotEnd[slot]]
		var fmtCode int16
		var oid catalog.OID
		if !allText {
			fmtCode = pickColFormat(formats, i)
			if fmtCode == 1 {
				oid = outCols[i].Type.OID()
			}
		}

		switch tag {
		case storage.TagBoolFalse, storage.TagBoolTrue:
			if fmtCode == 1 {
				var b byte
				if tag == storage.TagBoolTrue {
					b = 1
				}
				buf = binary.BigEndian.AppendUint32(buf, 1)
				buf = append(buf, b)
			} else {
				ch := byte('f')
				if tag == storage.TagBoolTrue {
					ch = 't'
				}
				buf = binary.BigEndian.AppendUint32(buf, 1)
				buf = append(buf, ch)
			}
		case storage.TagInt64:
			v := int64(binary.BigEndian.Uint64(valRaw))
			if fmtCode == 1 {
				buf = appendBinaryInt(buf, v, oid)
			} else {
				b := strconv.AppendInt(tmp[:0], v, 10)
				buf = binary.BigEndian.AppendUint32(buf, uint32(len(b)))
				buf = append(buf, b...)
			}
		case storage.TagFloat64:
			bits := binary.BigEndian.Uint64(valRaw)
			if fmtCode == 1 {
				if oid == catalog.OIDFloat4 {
					buf = binary.BigEndian.AppendUint32(buf, 4)
					buf = binary.BigEndian.AppendUint32(buf, math.Float32bits(float32(math.Float64frombits(bits))))
				} else {
					buf = binary.BigEndian.AppendUint32(buf, 8)
					buf = binary.BigEndian.AppendUint64(buf, bits)
				}
			} else {
				b := strconv.AppendFloat(tmp[:0], math.Float64frombits(bits), 'f', -1, 64)
				buf = binary.BigEndian.AppendUint32(buf, uint32(len(b)))
				buf = append(buf, b...)
			}
		case storage.TagString, storage.TagBytes:
			buf = binary.BigEndian.AppendUint32(buf, uint32(len(valRaw)))
			buf = append(buf, valRaw...)
		case storage.TagVector:
			lenPos := len(buf)
			buf = append(buf, 0, 0, 0, 0, '[')
			dim := len(valRaw) / 8
			for d := 0; d < dim; d++ {
				if d > 0 {
					buf = append(buf, ',')
				}
				f := math.Float64frombits(binary.BigEndian.Uint64(valRaw[d*8 : d*8+8]))
				buf = strconv.AppendFloat(buf, f, 'g', -1, 64)
			}
			buf = append(buf, ']')
			binary.BigEndian.PutUint32(buf[lenPos:lenPos+4], uint32(len(buf)-lenPos-4))
		}
	}

	binary.BigEndian.PutUint32(buf[start+1:start+5], uint32(len(buf)-start-1))
	return buf
}
