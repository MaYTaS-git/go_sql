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
