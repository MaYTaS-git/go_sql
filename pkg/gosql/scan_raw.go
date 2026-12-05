package gosql

import (
	"encoding/binary"
	"fmt"
	"math"
	"strconv"
	"strings"

	"gosql/internal/catalog"
	"gosql/internal/sql/parser"
	"gosql/internal/storage"
)

func scanRawPayloadToDest(raw []byte, tbl *catalog.Table, numOut int, colIdx []int, dest []any) error {
	if len(dest) != numOut {
		return fmt.Errorf("scan expected %d columns, got %d", numOut, len(dest))
	}
	if tbl.SlotCount() > 32 {
		row := make([]any, len(tbl.Columns))
		if err := storage.DecodeRowSlotsInto(raw, tbl.GetSlotToOut(), row); err != nil {
			return err
		}
		for i := range dest {
			srcIdx := i
			if colIdx != nil {
				srcIdx = colIdx[i]
			}
			if err := assignDest(dest[i], row[srcIdx]); err != nil {
				return err
			}
		}
		return nil
	}

	var slotTags [32]byte
	var slotStart [32]int32
	var slotEnd [32]int32
	slotCount := 0
	if len(raw) >= 2 {
		slotCount = int(binary.BigEndian.Uint16(raw[:2]))
		if slotCount > len(slotTags) {
			slotCount = len(slotTags)
		}
		pos := 2
		for s := 0; s < slotCount && pos < len(raw); s++ {
			tag := raw[pos]
			pos++
			slotTags[s] = tag
			switch tag {
			case storage.TagNull, storage.TagBoolFalse, storage.TagBoolTrue:
				slotStart[s] = int32(pos)
				slotEnd[s] = int32(pos)
			case storage.TagInt64, storage.TagFloat64:
				slotStart[s] = int32(pos)
				slotEnd[s] = int32(pos + 8)
				pos += 8
			case storage.TagString, storage.TagBytes:
				n := int(binary.BigEndian.Uint32(raw[pos : pos+4]))
				pos += 4
				slotStart[s] = int32(pos)
				slotEnd[s] = int32(pos + n)
				pos += n
			case storage.TagVector:
				dim := int(binary.BigEndian.Uint32(raw[pos : pos+4]))
				pos += 4
				slotStart[s] = int32(pos)
				slotEnd[s] = int32(pos + dim*8)
				pos += dim * 8
			default:
				return fmt.Errorf("unknown value tag: %d", tag)
			}
		}
	}

	for i := range dest {
		tblCol := i
		if colIdx != nil {
			tblCol = colIdx[i]
		}
		sl := tbl.GetSlot(tblCol)
		if sl < 0 || sl >= slotCount || slotTags[sl] == storage.TagNull {
			if a, ok := dest[i].(*any); ok {
				*a = nil
			}
			continue
		}
		valRaw := raw[slotStart[sl]:slotEnd[sl]]
		switch slotTags[sl] {
		case storage.TagBoolFalse, storage.TagBoolTrue:
			b := slotTags[sl] == storage.TagBoolTrue
			if err := assignDest(dest[i], b); err != nil {
				return err
			}
		case storage.TagInt64:
			v := int64(binary.BigEndian.Uint64(valRaw))
			switch d := dest[i].(type) {
			case *int64:
				*d = v
			case *int:
				*d = int(v)
			case *float64:
				*d = float64(v)
			case *any:
				*d = v
			default:
				if err := assignDest(dest[i], v); err != nil {
					return err
				}
			}
		case storage.TagFloat64:
			v := math.Float64frombits(binary.BigEndian.Uint64(valRaw))
			switch d := dest[i].(type) {
			case *float64:
				*d = v
			case *int64:
				*d = int64(v)
			case *any:
				*d = v
			default:
				if err := assignDest(dest[i], v); err != nil {
					return err
				}
			}
		case storage.TagString:
			s := string(valRaw)
			switch d := dest[i].(type) {
			case *string:
				*d = s
			case *any:
				*d = s
			default:
				if err := assignDest(dest[i], s); err != nil {
					return err
				}
			}
		case storage.TagBytes:
			cp := make([]byte, len(valRaw))
			copy(cp, valRaw)
			if err := assignDest(dest[i], cp); err != nil {
				return err
			}
		case storage.TagVector:
			dim := len(valRaw) / 8
			vec := make([]float64, dim)
			for d := range dim {
				vec[d] = math.Float64frombits(binary.BigEndian.Uint64(valRaw[d*8 : d*8+8]))
			}
			if err := assignDest(dest[i], vec); err != nil {
				return err
			}
		}
	}
	return nil
}

func resolveProjIdxInto(tbl *catalog.Table, items []parser.SelectItem, idxBuf []int) (int, []int, []catalog.Column, bool) {
	if len(items) == 1 && items[0].IsAll {
		return len(tbl.Columns), nil, tbl.Columns, true
	}
	colIdx := idxBuf[:0]
	for _, it := range items {
		if it.IsAll {
			for i := range tbl.Columns {
				colIdx = append(colIdx, i)
			}
			continue
		}
		cr, ok := it.Expr.(*parser.ColumnRefExpr)
		if !ok {
			return 0, nil, nil, false
		}
		if cr.Name == "*" {
			for i := range tbl.Columns {
				colIdx = append(colIdx, i)
			}
			continue
		}
		_, idx, found := tbl.GetColumn(cr.Name)
		if !found {
			return 0, nil, nil, false
		}
		colIdx = append(colIdx, idx)
	}
	return len(colIdx), colIdx, nil, len(colIdx) > 0
}

func resolveProjInto(tbl *catalog.Table, items []parser.SelectItem, colsBuf []catalog.Column, idxBuf []int) ([]catalog.Column, []int, bool) {
	if len(items) == 1 && items[0].IsAll {
		return tbl.Columns, nil, true
	}
	outCols := colsBuf[:0]
	colIdx := idxBuf[:0]
	for _, it := range items {
		if it.IsAll {
			for i, c := range tbl.Columns {
				outCols = append(outCols, c)
				colIdx = append(colIdx, i)
			}
			continue
		}
		cr, ok := it.Expr.(*parser.ColumnRefExpr)
		if !ok {
			return nil, nil, false
		}
		if cr.Name == "*" {
			for i, c := range tbl.Columns {
				outCols = append(outCols, c)
				colIdx = append(colIdx, i)
			}
			continue
		}
		c, idx, found := tbl.GetColumn(cr.Name)
		if !found {
			return nil, nil, false
		}
		cp := *c
		if it.Alias != "" {
			cp.Name = it.Alias
		}
		outCols = append(outCols, cp)
		colIdx = append(colIdx, idx)
	}
	return outCols, colIdx, len(outCols) > 0
}

func assignDest(dst, src any) error {
	switch d := dst.(type) {
	case *int64:
		switch v := src.(type) {
		case int64:
			*d = v
		case int:
			*d = int64(v)
		case float64:
			*d = int64(v)
		}
	case *int:
		switch v := src.(type) {
		case int64:
			*d = int(v)
		case int:
			*d = v
		}
	case *float64:
		switch v := src.(type) {
		case float64:
			*d = v
		case int64:
			*d = float64(v)
		}
	case *string:
		if s, ok := src.(string); ok {
			*d = s
		} else if src != nil {
			*d = fmt.Sprintf("%v", src)
		}
	case *bool:
		if b, ok := src.(bool); ok {
			*d = b
		}
	case *[]byte:
		if b, ok := src.([]byte); ok {
			*d = b
		} else if s, ok := src.(string); ok {
			*d = []byte(s)
		}
	case *any:
		*d = src
	default:
		return fmt.Errorf("unsupported Scan destination %T", dst)
	}
	return nil
}

type discardWriter struct {
	lastCount int64
}

func (d *discardWriter) Write(p []byte) (int, error) {
	if len(p) > 6 && p[0] == 'C' {
		tag := strings.TrimRight(string(p[5:]), "\x00")
		if idx := strings.LastIndexByte(tag, ' '); idx >= 0 {
			if n, err := strconv.ParseInt(tag[idx+1:], 10, 64); err == nil {
				d.lastCount = n
			}
		}
	}
	return len(p), nil
}
