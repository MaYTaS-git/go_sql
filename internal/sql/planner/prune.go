package planner

import (
	"gosql/internal/catalog"
	"gosql/internal/sql/executor"
	"gosql/internal/sql/parser"
)

func computeNeededCols(tbl *catalog.Table, stmt *parser.SelectStmt) ([]bool, bool) {
	if tbl == nil || len(stmt.Joins) > 0 || stmt.FromSubquery != nil {
		return nil, true
	}
	needed := make([]bool, len(tbl.Columns))
	allCols := false

	for _, it := range stmt.Items {
		if it.IsAll {
			allCols = true
			break
		}
		if cr, ok := it.Expr.(*parser.ColumnRefExpr); ok && cr.Name == "*" {
			allCols = true
			break
		}
		markExprCols(it.Expr, tbl, needed, &allCols)
	}
	if allCols {
		return nil, true
	}
	markExprCols(stmt.Where, tbl, needed, &allCols)
	for _, g := range stmt.GroupBy {
		markExprCols(g, tbl, needed, &allCols)
	}
	markExprCols(stmt.Having, tbl, needed, &allCols)
	for _, o := range stmt.OrderBy {
		markExprCols(o.Expr, tbl, needed, &allCols)
	}
	return needed, allCols
}

func pushProjectionDown(scan *executor.ScanExecutor, tbl *catalog.Table, stmt *parser.SelectStmt) {
	if scan == nil {
		return
	}
	needed, allCols := computeNeededCols(tbl, stmt)
	if allCols {
		return
	}
	scan.SetNeededCols(needed)
}

func markExprCols(expr parser.Expression, tbl *catalog.Table, needed []bool, allCols *bool) {
	if expr == nil || *allCols {
		return
	}
	switch e := expr.(type) {
	case *parser.ColumnRefExpr:
		if e.Name == "*" {
			*allCols = true
			return
		}
		if _, idx, ok := tbl.GetColumn(e.Name); ok && idx < len(needed) {
			needed[idx] = true
		}
	case *parser.BinaryOpExpr:
		markExprCols(e.Left, tbl, needed, allCols)
		markExprCols(e.Right, tbl, needed, allCols)
	case *parser.UnaryOpExpr:
		markExprCols(e.Expr, tbl, needed, allCols)
	case *parser.CastExpr:
		markExprCols(e.Expr, tbl, needed, allCols)
	case *parser.CaseExpr:
		markExprCols(e.Arg, tbl, needed, allCols)
		for _, w := range e.Whens {
			markExprCols(w.Cond, tbl, needed, allCols)
			markExprCols(w.Then, tbl, needed, allCols)
		}
		markExprCols(e.Else, tbl, needed, allCols)
	case *parser.IsNullExpr:
		markExprCols(e.Expr, tbl, needed, allCols)
	case *parser.BetweenExpr:
		markExprCols(e.Expr, tbl, needed, allCols)
		markExprCols(e.Low, tbl, needed, allCols)
		markExprCols(e.High, tbl, needed, allCols)
	case *parser.InExpr:
		markExprCols(e.Expr, tbl, needed, allCols)
		for _, v := range e.Values {
			markExprCols(v, tbl, needed, allCols)
		}
	case *parser.FuncCallExpr:
		for _, a := range e.Args {
			markExprCols(a, tbl, needed, allCols)
		}
	case *parser.SubqueryExpr:
		*allCols = true
	}
}
