package cluster

import (
	"fmt"
	"sort"
	"strings"

	"gosql/internal/catalog"
	"gosql/internal/sql/executor"
	"gosql/internal/sql/parser"
)

type aggOutRow struct {
	out    []any
	merged []any
}

func (c *Coordinator) execFallbackFullAgg(db string, sel *parser.SelectStmt, readHLC uint64) (ShardResult, error) {
	tbl, err := c.getTableFresh(db, sel.From)
	if err != nil {
		return ShardResult{}, err
	}
	rows, cols, err := c.gatherTableRows(db, tbl, sel.FromAlias, readHLC)
	if err != nil {
		return ShardResult{}, err
	}
	var pipe executor.Executor = executor.NewValuesExecutor(cols, rows)
	if sel.Where != nil {
		pipe = executor.NewFilterExecutor(pipe, sel.Where)
	}
	pipe = executor.NewAggregateExecutorWithHaving(pipe, sel.GroupBy, sel.Items, sel.Having)
	if len(sel.OrderBy) > 0 {
		pipe = executor.NewSortExecutor(pipe, sel.OrderBy)
	}
	defer pipe.Close()
	_ = pipe.Init()
	outCols := pipe.Schema()
	var outRows [][]any
	for {
		ch, err := pipe.Next()
		if err != nil {
			return ShardResult{}, err
		}
		if ch == nil {
			break
		}
		for i := 0; i < ch.Length; i++ {
			r := make([]any, len(outCols))
			ch.GetRow(i, r)
			outRows = append(outRows, r)
		}
	}
	return ShardResult{Cols: outCols, Rows: outRows, Tag: fmt.Sprintf("SELECT %d", len(outRows))}, nil
}

func replaceCallsWithRefs(ex parser.Expression, callToRef map[string]string, groupBy []parser.Expression) parser.Expression {
	for i, g := range groupBy {
		if formatExprSQL(ex) == formatExprSQL(g) {
			return &parser.ColumnRefExpr{Name: fmt.Sprintf("_g%d", i)}
		}
	}
	switch e := ex.(type) {
	case *parser.FuncCallExpr:
		if name, ok := callToRef[formatExprSQL(e)]; ok {
			return &parser.ColumnRefExpr{Name: name}
		}
	case *parser.BinaryOpExpr:
		return &parser.BinaryOpExpr{Left: replaceCallsWithRefs(e.Left, callToRef, groupBy), Op: e.Op, Right: replaceCallsWithRefs(e.Right, callToRef, groupBy)}
	case *parser.UnaryOpExpr:
		return &parser.UnaryOpExpr{Op: e.Op, Expr: replaceCallsWithRefs(e.Expr, callToRef, groupBy)}
	case *parser.CastExpr:
		return &parser.CastExpr{Expr: replaceCallsWithRefs(e.Expr, callToRef, groupBy), TargetType: e.TargetType}
	}
	return ex
}

func sortAggOutPairs(pairs []aggOutRow, orderBy []parser.OrderByItem, outCols, mergedCols []catalog.Column, callToRef map[string]string, groupBy []parser.Expression) {
	useOut := make([]bool, len(orderBy))
	exprs := make([]parser.Expression, len(orderBy))
	for i, ob := range orderBy {
		if cr, ok := ob.Expr.(*parser.ColumnRefExpr); ok && hasSchemaCol(outCols, cr) {
			useOut[i] = true
			exprs[i] = cr
		} else {
			exprs[i] = replaceCallsWithRefs(ob.Expr, callToRef, groupBy)
		}
	}
	type keyed struct {
		p    aggOutRow
		keys []any
	}
	items := make([]keyed, len(pairs))
	for i, p := range pairs {
		ks := make([]any, len(orderBy))
		for oi := range orderBy {
			if useOut[oi] {
				ks[oi], _ = executor.EvalRow(exprs[oi], outCols, p.out)
			} else {
				ks[oi], _ = executor.EvalRow(exprs[oi], mergedCols, p.merged)
			}
		}
		items[i] = keyed{p: p, keys: ks}
	}
	sort.SliceStable(items, func(i, j int) bool {
		for oi, ob := range orderBy {
			cmp := executor.CompareValues(items[i].keys[oi], items[j].keys[oi])
			if cmp != 0 {
				if ob.Desc {
					return cmp > 0
				}
				return cmp < 0
			}
		}
		return false
	})
	for i := range items {
		pairs[i] = items[i].p
	}
}

func buildFinalAggSchema(items []parser.SelectItem, specs []aggSpec) []catalog.Column {
	_ = specs
	cols := make([]catalog.Column, len(items))
	for i, it := range items {
		name := it.Alias
		if name == "" {
			if cr, ok := it.Expr.(*parser.ColumnRefExpr); ok {
				name = cr.Name
			} else if fc, ok := it.Expr.(*parser.FuncCallExpr); ok {
				name = strings.ToLower(fc.Name)
			} else {
				name = fmt.Sprintf("col_%d", i+1)
			}
		}
		dt := catalog.TypeFloat64
		if fc, ok := it.Expr.(*parser.FuncCallExpr); ok && strings.EqualFold(fc.Name, "COUNT") {
			dt = catalog.TypeInt64
		}
		cols[i] = catalog.Column{ID: uint32(i + 1), Slot: i, Name: name, Type: dt}
	}
	return cols
}

func asInt64Val(v any) int64 {
	switch x := v.(type) {
	case int64:
		return x
	case int:
		return int64(x)
	case float64:
		return int64(x)
	default:
		return 0
	}
}

func toF64Val(v any) float64 {
	switch x := v.(type) {
	case float64:
		return x
	case int64:
		return float64(x)
	case int:
		return float64(x)
	default:
		return 0
	}
}

func addAggNum(a, b any) any {
	ia, okA := a.(int64)
	ib, okB := b.(int64)
	if okA && okB {
		return ia + ib
	}
	return toF64Val(a) + toF64Val(b)
}

func asBoolTrue(v any) bool {
	b, ok := v.(bool)
	return ok && b
}
