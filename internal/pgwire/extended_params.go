package pgwire

import (
	"strings"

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

func inferParamOIDs(ast parser.Statement, dbName string, cat *catalog.Catalog, paramCount int, explicit []uint32) []uint32 {
	return inferParamOIDsWithTable(ast, nil, dbName, cat, paramCount, explicit)
}

func inferParamOIDsWithTable(ast parser.Statement, tbl *catalog.Table, dbName string, cat *catalog.Catalog, paramCount int, explicit []uint32) []uint32 {
	if paramCount <= 0 {
		return nil
	}
	oids := make([]uint32, paramCount)
	copy(oids, explicit)

	if ast != nil && (tbl != nil || cat != nil) {
		inferStmtParamOIDs(ast, tbl, dbName, cat, oids)
	}
	for i := range oids {
		if oids[i] == 0 {
			oids[i] = uint32(catalog.OIDText)
		}
	}
	return oids
}

func inferStmtParamOIDs(stmt parser.Statement, tbl *catalog.Table, dbName string, cat *catalog.Catalog, oids []uint32) {
	resolve := func(name string) *catalog.Table {
		if tbl != nil {
			return tbl
		}
		if cat == nil || name == "" {
			return nil
		}
		t, _ := cat.GetTable(dbName, name)
		return t
	}
	switch s := stmt.(type) {
	case *parser.InsertStmt:
		t := resolve(s.TableName)
		if t == nil {
			return
		}
		for _, row := range s.Values {
			for colIdx, ex := range row {
				var targetCol *catalog.Column
				if len(s.Columns) > 0 && colIdx < len(s.Columns) {
					if c, _, ok := t.GetColumn(s.Columns[colIdx]); ok {
						targetCol = c
					}
				} else if colIdx < len(t.Columns) {
					targetCol = &t.Columns[colIdx]
				}
				if targetCol != nil {
					setParamOIDIfMatch(ex, uint32(targetCol.Type.OID()), oids)
				}
			}
		}
		if s.OnConflict != nil {
			for _, a := range s.OnConflict.Assignments {
				if c, _, ok := t.GetColumn(a.Column); ok {
					setParamOIDIfMatch(a.Value, uint32(c.Type.OID()), oids)
				}
			}
		}
	case *parser.UpdateStmt:
		t := resolve(s.TableName)
		if t == nil {
			return
		}
		for _, a := range s.Assignments {
			if c, _, ok := t.GetColumn(a.Column); ok {
				setParamOIDIfMatch(a.Value, uint32(c.Type.OID()), oids)
			}
		}
		inferExprParamOIDs(s.Where, t, oids)
	case *parser.DeleteStmt:
		if t := resolve(s.TableName); t != nil {
			inferExprParamOIDs(s.Where, t, oids)
		}
	case *parser.SelectStmt:
		t := resolve(s.From)
		setParamOIDIfMatch(s.Limit, uint32(catalog.OIDInt8), oids)
		setParamOIDIfMatch(s.Offset, uint32(catalog.OIDInt8), oids)
		inferExprParamOIDs(s.Where, t, oids)
		inferExprParamOIDs(s.Having, t, oids)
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
