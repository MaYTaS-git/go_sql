package planner

import (
	"strings"

	"gosql/internal/catalog"
	"gosql/internal/sql/executor"
	"gosql/internal/sql/parser"
	"gosql/internal/storage"
)

func (p *Planner) tryBuildVectorIndexPlan(tbl *catalog.Table, stmt *parser.SelectStmt, whereExpr parser.Expression, dbName string, txn *storage.Txn) (executor.Executor, bool) {
	if tbl == nil || len(stmt.OrderBy) != 1 || stmt.OrderBy[0].Desc || stmt.Distinct || stmt.Limit == nil {
		return nil, false
	}
	lit, ok := stmt.Limit.(*parser.LiteralExpr)
	if !ok {
		return nil, false
	}
	limitVal, ok := lit.Value.(int64)
	if !ok || limitVal < 0 {
		return nil, false
	}
	var offsetVal int64
	if stmt.Offset != nil {
		if ol, ok := stmt.Offset.(*parser.LiteralExpr); ok {
			if n, ok := ol.Value.(int64); ok && n > 0 {
				offsetVal = n
			}
		} else {
			return nil, false
		}
	}

	colRef, metric, qVec, ok := executor.ExtractVectorOrderExpr(stmt.OrderBy[0].Expr)
	if !ok {
		return nil, false
	}
	if colRef.Table != "" && !strings.EqualFold(colRef.Table, tbl.Name) && !strings.EqualFold(colRef.Table, stmt.FromAlias) {
		return nil, false
	}
	col, _, found := tbl.GetColumn(colRef.Name)
	if !found || col.Type != catalog.TypeVector {
		return nil, false
	}
	for _, it := range stmt.Items {
		if it.IsAll && len(stmt.Items) > 1 {
			return nil, false
		}
	}

	fallbackFn := func() (executor.Executor, error) {
		var cur executor.Executor = executor.NewScanExecutor(tbl, txn, p.engine)
		if whereExpr != nil {
			cur = executor.NewFilterExecutor(cur, whereExpr)
		}
		cur = executor.NewTopKSortExecutor(cur, stmt.OrderBy, int(limitVal+offsetVal))
		cur = executor.NewProjectionExecutor(cur, stmt.Items)
		return executor.NewLimitExecutor(cur, limitVal, offsetVal), nil
	}

	var matchedIdx *catalog.Index
	for i := range tbl.Indexes {
		idx := &tbl.Indexes[i]
		if idx.Method == "hnsw" && len(idx.Columns) > 0 && strings.EqualFold(idx.Columns[0], col.Name) {
			matchedIdx = idx
			break
		}
	}
	if matchedIdx == nil {
		// Unindexed vector Top-K still runs TopKSort before Projection so vector column stays available directly.
		fb, err := fallbackFn()
		if err != nil {
			return nil, false
		}
		return fb, true
	}

	return executor.NewVectorIndexScanExecutor(
		tbl, *matchedIdx, metric, qVec,
		int(limitVal), int(offsetVal),
		whereExpr, stmt.Items,
		txn, p.engine, fallbackFn,
	), true
}
