package planner

import (
	"strings"

	"gosql/internal/catalog"
	"gosql/internal/sql/executor"
	"gosql/internal/sql/parser"
	"gosql/internal/storage"
)

func (p *Planner) decorrelateWhere(expr parser.Expression, dbName string, txn *storage.Txn) parser.Expression {
	if expr == nil {
		return nil
	}
	switch e := expr.(type) {
	case *parser.BinaryOpExpr:
		if strings.EqualFold(e.Op, "AND") || strings.EqualFold(e.Op, "OR") {
			nl := p.decorrelateWhere(e.Left, dbName, txn)
			nr := p.decorrelateWhere(e.Right, dbName, txn)
			if nl != e.Left || nr != e.Right {
				return &parser.BinaryOpExpr{Left: nl, Op: e.Op, Right: nr}
			}
		}
		return expr
	case *parser.InExpr:
		if e.Subquery == nil {
			return expr
		}
		subPlan, err := p.buildSelectPlan(e.Subquery, dbName, txn)
		if err != nil {
			return expr
		}
		_, rows, err := materializePlan(subPlan)
		if err != nil || len(rows) > 4096 {
			return expr
		}
		vals := make([]parser.Expression, 0, len(rows))
		for _, r := range rows {
			if len(r) > 0 {
				vals = append(vals, &parser.LiteralExpr{Value: r[0]})
			}
		}
		return &parser.InExpr{
			Expr:   e.Expr,
			Values: vals,
			Not:    e.Not,
		}
	default:
		return expr
	}
}

func tryBuildParallelScalarAgg(tbl *catalog.Table, stmt *parser.SelectStmt, where parser.Expression, txn *storage.Txn, engine *storage.Engine) (executor.Executor, bool) {
	if tbl == nil || engine == nil || txn == nil || txn.HasPendingWrites() {
		return nil, false
	}
	if len(stmt.GroupBy) > 0 || stmt.Having != nil || len(stmt.Joins) > 0 || stmt.FromSubquery != nil || stmt.Distinct || len(stmt.OrderBy) > 0 {
		return nil, false
	}
	if stmt.FromSchema != "" && !strings.EqualFold(stmt.FromSchema, "public") {
		return nil, false
	}
	for _, it := range stmt.Items {
		fn, ok := it.Expr.(*parser.FuncCallExpr)
		if !ok {
			return nil, false
		}
		switch strings.ToUpper(fn.Name) {
		case "COUNT", "SUM", "AVG", "MIN", "MAX":
			if fn.Distinct {
				return nil, false
			}
			if len(fn.Args) > 0 {
				if _, isCol := fn.Args[0].(*parser.ColumnRefExpr); !isCol {
					return nil, false
				}
			}
		default:
			return nil, false
		}
	}

	var vp executor.VectorPredicate
	if where != nil {
		vp = executor.CompileVectorPredicate(where, tbl.Columns)
		if vp == nil {
			return nil, false
		}
	}
	needed, allCols := computeNeededCols(tbl, stmt)
	if !allCols && where != nil {
		markExprCols(where, tbl, needed, &allCols)
	}
	if allCols {
		needed = nil
	}
	return executor.NewParallelScalarAggExecutor(tbl, txn, engine, stmt.Items, vp, needed), true
}

func tryBuildParallelGroupAgg(tbl *catalog.Table, stmt *parser.SelectStmt, where parser.Expression, txn *storage.Txn, engine *storage.Engine) (executor.Executor, bool) {
	if tbl == nil || engine == nil || txn == nil || txn.HasPendingWrites() {
		return nil, false
	}
	if len(stmt.GroupBy) != 1 || len(stmt.Joins) > 0 || stmt.FromSubquery != nil || stmt.Distinct {
		return nil, false
	}
	if stmt.FromSchema != "" && !strings.EqualFold(stmt.FromSchema, "public") {
		return nil, false
	}
	var vp executor.VectorPredicate
	if where != nil {
		vp = executor.CompileVectorPredicate(where, tbl.Columns)
		if vp == nil {
			return nil, false
		}
	}
	needed, allCols := computeNeededCols(tbl, stmt)
	if !allCols && where != nil {
		markExprCols(where, tbl, needed, &allCols)
	}
	if allCols {
		needed = nil
	}
	return executor.NewParallelGroupAggExecutor(tbl, txn, engine, stmt.GroupBy, stmt.Items, stmt.Having, vp, needed)
}

func buildBaseScanOrParallel(tbl *catalog.Table, stmt *parser.SelectStmt, where parser.Expression, hasAgg bool, txn *storage.Txn, engine *storage.Engine) (executor.Executor, bool) {
	if tbl == nil || engine == nil || txn == nil || len(stmt.Joins) > 0 || stmt.FromSubquery != nil || hasAgg || stmt.Distinct {
		return nil, false
	}
	if stmt.FromSchema != "" && !strings.EqualFold(stmt.FromSchema, "public") {
		return nil, false
	}
	needed, allCols := computeNeededCols(tbl, stmt)
	var vp executor.VectorPredicate
	consumedWhere := false
	if where != nil {
		vp = executor.CompileVectorPredicate(where, tbl.Columns)
		if vp != nil {
			consumedWhere = true
			if !allCols {
				markExprCols(where, tbl, needed, &allCols)
			}
		}
	}
	if allCols {
		needed = nil
	}
	ps := executor.NewParallelScanExecutor(tbl, txn, engine)
	if needed != nil {
		ps.SetNeededCols(needed)
	}
	if vp != nil {
		ps.PushFilter(vp)
	}
	alias := stmt.FromAlias
	if alias == "" {
		alias = stmt.From
	}
	var out executor.Executor = ps
	if alias != "" {
		out = newAliasedExecutor(ps, alias)
	}
	return out, consumedWhere
}

func tryBuildParallelTopKSort(tbl *catalog.Table, stmt *parser.SelectStmt, where parser.Expression, txn *storage.Txn, engine *storage.Engine) (executor.Executor, bool) {
	if tbl == nil || engine == nil || txn == nil || txn.HasPendingWrites() {
		return nil, false
	}
	if len(stmt.Joins) > 0 || stmt.FromSubquery != nil || stmt.Distinct || len(stmt.OrderBy) != 1 || stmt.Limit == nil {
		return nil, false
	}
	if stmt.FromSchema != "" && !strings.EqualFold(stmt.FromSchema, "public") {
		return nil, false
	}
	litLim, okL := stmt.Limit.(*parser.LiteralExpr)
	if !okL {
		return nil, false
	}
	limitVal, okI := litLim.Value.(int64)
	if !okI || limitVal < 0 {
		return nil, false
	}
	var offsetVal int64
	if stmt.Offset != nil {
		litOff, okO := stmt.Offset.(*parser.LiteralExpr)
		if !okO {
			return nil, false
		}
		off, okOI := litOff.Value.(int64)
		if !okOI || off < 0 {
			return nil, false
		}
		offsetVal = off
	}
	topK := int(limitVal + offsetVal)
	if topK <= 0 || topK > 16384 {
		return nil, false
	}
	crSort, okS := stmt.OrderBy[0].Expr.(*parser.ColumnRefExpr)
	if !okS {
		return nil, false
	}
	alias := stmt.FromAlias
	if crSort.Table != "" && !strings.EqualFold(crSort.Table, tbl.Name) && (alias == "" || !strings.EqualFold(crSort.Table, alias)) {
		return nil, false
	}
	sortColDef, sortCol, okC := tbl.GetColumn(crSort.Name)
	if !okC || sortColDef.Type == catalog.TypeBytes || sortColDef.Type == catalog.TypeVector {
		return nil, false
	}

	var vp executor.VectorPredicate
	if where != nil {
		vp = executor.CompileVectorPredicate(where, tbl.Columns)
		if vp == nil {
			return nil, false
		}
	}

	projCols := make([]int, 0, len(stmt.Items))
	outSchema := make([]catalog.Column, 0, len(stmt.Items))
	for _, it := range stmt.Items {
		if it.IsAll {
			if it.Table != "" && !strings.EqualFold(it.Table, tbl.Name) && (alias == "" || !strings.EqualFold(it.Table, alias)) {
				return nil, false
			}
			for ci, c := range tbl.Columns {
				projCols = append(projCols, ci)
				outSchema = append(outSchema, c)
			}
			continue
		}
		cr, ok := it.Expr.(*parser.ColumnRefExpr)
		if !ok {
			return nil, false
		}
		if cr.Table != "" && !strings.EqualFold(cr.Table, tbl.Name) && (alias == "" || !strings.EqualFold(cr.Table, alias)) {
			return nil, false
		}
		colDef, ci, ok := tbl.GetColumn(cr.Name)
		if !ok {
			return nil, false
		}
		projCols = append(projCols, ci)
		oc := *colDef
		if it.Alias != "" {
			oc.Name = it.Alias
		}
		outSchema = append(outSchema, oc)
	}

	needed := make([]bool, len(tbl.Columns))
	needed[sortCol] = true
	for _, ci := range projCols {
		needed[ci] = true
	}
	allCols := false
	if where != nil {
		markExprCols(where, tbl, needed, &allCols)
	}
	if !allCols {
		allTrue := true
		for _, n := range needed {
			if !n {
				allTrue = false
				break
			}
		}
		allCols = allTrue
	}
	if allCols {
		needed = nil
	}

	exec := executor.NewParallelTopKSortExecutor(tbl, txn, engine, stmt.Items, where, vp, needed, stmt.OrderBy, sortCol, topK, projCols, outSchema)
	return exec, true
}
