package planner

import (
	"strings"

	"gosql/internal/catalog"
	"gosql/internal/sql/parser"
)

// ExtractJoinEquiPair extracts left/right equijoin key expressions from an ON predicate.
func ExtractJoinEquiPair(expr parser.Expression) (parser.Expression, parser.Expression) {
	return extractJoinEquiPair(expr)
}

func extractJoinEquiPair(expr parser.Expression) (parser.Expression, parser.Expression) {
	binOp, ok := expr.(*parser.BinaryOpExpr)
	if !ok {
		return nil, nil
	}
	if binOp.Op == "=" || binOp.Op == "==" {
		if _, isSubL := binOp.Left.(*parser.SubqueryExpr); !isSubL {
			if _, isSubR := binOp.Right.(*parser.SubqueryExpr); !isSubR {
				return binOp.Left, binOp.Right
			}
		}
		return nil, nil
	}
	if strings.EqualFold(binOp.Op, "AND") {
		if l, r := extractJoinEquiPair(binOp.Left); l != nil {
			return l, r
		}
		return extractJoinEquiPair(binOp.Right)
	}
	return nil, nil
}

func extractCrossEquiJoin(where parser.Expression, lSchema, rSchema []catalog.Column) (parser.Expression, parser.Expression) {
	binOp, ok := where.(*parser.BinaryOpExpr)
	if !ok {
		return nil, nil
	}
	if strings.EqualFold(binOp.Op, "AND") {
		if l, r := extractCrossEquiJoin(binOp.Left, lSchema, rSchema); l != nil {
			return l, r
		}
		return extractCrossEquiJoin(binOp.Right, lSchema, rSchema)
	}
	if binOp.Op == "=" || binOp.Op == "==" {
		lc, ok1 := binOp.Left.(*parser.ColumnRefExpr)
		rc, ok2 := binOp.Right.(*parser.ColumnRefExpr)
		if ok1 && ok2 {
			inL1 := schemaHasCol(lSchema, lc.Table, lc.Name)
			inR2 := schemaHasCol(rSchema, rc.Table, rc.Name)
			if inL1 && inR2 {
				return lc, rc
			}
			inL2 := schemaHasCol(lSchema, rc.Table, rc.Name)
			inR1 := schemaHasCol(rSchema, lc.Table, lc.Name)
			if inL2 && inR1 {
				return rc, lc
			}
		}
	}
	return nil, nil
}

func schemaHasCol(schema []catalog.Column, tbl, name string) bool {
	if tbl != "" {
		for _, c := range schema {
			if strings.EqualFold(c.TableName, tbl) && strings.EqualFold(c.Name, name) {
				return true
			}
		}
		return false
	}
	for _, c := range schema {
		if strings.EqualFold(c.Name, name) {
			return true
		}
	}
	return false
}
