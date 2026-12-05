package pgwire

import (
	"encoding/binary"
	"fmt"
	"math"
	"strconv"
	"strings"
	"time"
	"unsafe"

	"gosql/internal/catalog"
	"gosql/internal/sql/parser"
)

func isFastSystemQuery(trimmed string) bool {
	if strings.TrimSpace(trimmed) == "" {
		return true
	}
	tok, err := parser.NewLexer(trimmed).NextToken()
	return err == nil && tok.Type == parser.TokenEOF
}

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
				base := time.Date(2000, 1, 1, 0, 0, 0, 0, time.UTC)
				return base.Add(time.Duration(us) * time.Microsecond).Format(time.RFC3339Nano)
			}
		case catalog.OIDDate:
			if len(raw) >= 4 {
				days := int32(binary.BigEndian.Uint32(raw[:4]))
				base := time.Date(2000, 1, 1, 0, 0, 0, 0, time.UTC)
				return base.AddDate(0, 0, int(days)).Format("2006-01-02")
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

func inferParamOIDs(ast parser.Statement, dbName string, cat *catalog.Catalog, paramCount int, explicit []uint32) []uint32 {
	if paramCount <= 0 {
		return nil
	}
	oids := make([]uint32, paramCount)
	copy(oids, explicit)

	if ast != nil && cat != nil {
		inferStmtParamOIDs(ast, dbName, cat, oids)
	}
	for i := range oids {
		if oids[i] == 0 {
			oids[i] = uint32(catalog.OIDText)
		}
	}
	return oids
}

func inferStmtParamOIDs(stmt parser.Statement, dbName string, cat *catalog.Catalog, oids []uint32) {
	switch s := stmt.(type) {
	case *parser.InsertStmt:
		tbl, err := cat.GetTable(dbName, s.TableName)
		if err != nil {
			return
		}
		for _, row := range s.Values {
			for colIdx, ex := range row {
				var targetCol *catalog.Column
				if len(s.Columns) > 0 && colIdx < len(s.Columns) {
					if c, _, ok := tbl.GetColumn(s.Columns[colIdx]); ok {
						targetCol = c
					}
				} else if colIdx < len(tbl.Columns) {
					targetCol = &tbl.Columns[colIdx]
				}
				if targetCol != nil {
					setParamOIDIfMatch(ex, uint32(targetCol.Type.OID()), oids)
				}
			}
		}
		if s.OnConflict != nil {
			for _, a := range s.OnConflict.Assignments {
				if c, _, ok := tbl.GetColumn(a.Column); ok {
					setParamOIDIfMatch(a.Value, uint32(c.Type.OID()), oids)
				}
			}
		}
	case *parser.UpdateStmt:
		tbl, err := cat.GetTable(dbName, s.TableName)
		if err != nil {
			return
		}
		for _, a := range s.Assignments {
			if c, _, ok := tbl.GetColumn(a.Column); ok {
				setParamOIDIfMatch(a.Value, uint32(c.Type.OID()), oids)
			}
		}
		inferExprParamOIDs(s.Where, tbl, oids)
	case *parser.DeleteStmt:
		if tbl, err := cat.GetTable(dbName, s.TableName); err == nil {
			inferExprParamOIDs(s.Where, tbl, oids)
		}
	case *parser.SelectStmt:
		var tbl *catalog.Table
		if s.From != "" {
			tbl, _ = cat.GetTable(dbName, s.From)
		}
		setParamOIDIfMatch(s.Limit, uint32(catalog.OIDInt8), oids)
		setParamOIDIfMatch(s.Offset, uint32(catalog.OIDInt8), oids)
		inferExprParamOIDs(s.Where, tbl, oids)
		inferExprParamOIDs(s.Having, tbl, oids)
	}
}

func inferExprParamOIDs(expr parser.Expression, tbl *catalog.Table, oids []uint32) {
	if expr == nil {
		return
	}
	switch e := expr.(type) {
	case *parser.BinaryOpExpr:
		if tbl != nil {
			if cr, ok := e.Left.(*parser.ColumnRefExpr); ok {
				if c, _, ok := tbl.GetColumn(cr.Name); ok {
					setParamOIDIfMatch(e.Right, uint32(c.Type.OID()), oids)
				}
			} else if cr, ok := e.Right.(*parser.ColumnRefExpr); ok {
				if c, _, ok := tbl.GetColumn(cr.Name); ok {
					setParamOIDIfMatch(e.Left, uint32(c.Type.OID()), oids)
				}
			}
		}
		inferExprParamOIDs(e.Left, tbl, oids)
		inferExprParamOIDs(e.Right, tbl, oids)
	case *parser.CastExpr:
		if dt, err := catalog.ParseDataType(e.TargetType); err == nil {
			setParamOIDIfMatch(e.Expr, uint32(dt.OID()), oids)
		}
		inferExprParamOIDs(e.Expr, tbl, oids)
	case *parser.UnaryOpExpr:
		inferExprParamOIDs(e.Expr, tbl, oids)
	case *parser.InExpr:
		if tbl != nil {
			if cr, ok := e.Expr.(*parser.ColumnRefExpr); ok {
				if c, _, ok := tbl.GetColumn(cr.Name); ok {
					for _, v := range e.Values {
						setParamOIDIfMatch(v, uint32(c.Type.OID()), oids)
					}
				}
			}
		}
	case *parser.BetweenExpr:
		if tbl != nil {
			if cr, ok := e.Expr.(*parser.ColumnRefExpr); ok {
				if c, _, ok := tbl.GetColumn(cr.Name); ok {
					setParamOIDIfMatch(e.Low, uint32(c.Type.OID()), oids)
					setParamOIDIfMatch(e.High, uint32(c.Type.OID()), oids)
				}
			}
		}
	}
}

func setParamOIDIfMatch(expr parser.Expression, oid uint32, oids []uint32) {
	p, ok := expr.(*parser.ParamExpr)
	if !ok {
		return
	}
	if p.Index >= 1 && p.Index <= len(oids) && oids[p.Index-1] == 0 {
		oids[p.Index-1] = oid
	}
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
	digits := make([]uint16, 0, ndigits)
	for i := 0; i < ndigits && 8+i*2+2 <= len(raw); i++ {
		digits = append(digits, binary.BigEndian.Uint16(raw[8+i*2:10+i*2]))
	}
	var sb strings.Builder
	if sign == 0x4000 {
		sb.WriteByte('-')
	}
	dIdx := 0
	if weight < 0 {
		sb.WriteByte('0')
	} else {
		for g := 0; g <= weight; g++ {
			var v uint16
			if dIdx < len(digits) {
				v = digits[dIdx]
				dIdx++
			}
			if g == 0 {
				sb.WriteString(strconv.Itoa(int(v)))
			} else {
				fmt.Fprintf(&sb, "%04d", v)
			}
		}
	}
	if dscale > 0 {
		var frac strings.Builder
		if weight < -1 {
			for k := 0; k < -weight-1 && frac.Len() < dscale; k++ {
				frac.WriteString("0000")
			}
		}
		for frac.Len() < dscale {
			var v uint16
			if dIdx < len(digits) {
				v = digits[dIdx]
				dIdx++
			}
			fmt.Fprintf(&frac, "%04d", v)
		}
		s := frac.String()
		if len(s) > dscale {
			s = s[:dscale]
		}
		sb.WriteByte('.')
		sb.WriteString(s)
	}
	return sb.String()
}
