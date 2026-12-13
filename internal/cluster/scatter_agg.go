package cluster

import (
	"fmt"
	"strings"
	"unsafe"

	"gosql/internal/catalog"
	"gosql/internal/sql/executor"
	"gosql/internal/sql/parser"
)

type aggSpec struct {
	fn       string // COUNT, SUM, MIN, MAX, AVG
	call     *parser.FuncCallExpr
	outIdx   int
	pIdxA    int // shard partial col 1 (or sum for AVG)
	pIdxB    int // shard partial col 2 (count for AVG)
	partName string
}

func stmtHasAggregates(items []parser.SelectItem) bool {
	for _, it := range items {
		if exprContainsAgg(it.Expr) {
			return true
		}
	}
	return false
}

func exprContainsAgg(ex parser.Expression) bool {
	switch e := ex.(type) {
	case *parser.FuncCallExpr:
		u := strings.ToUpper(e.Name)
		if u == "COUNT" || u == "SUM" || u == "AVG" || u == "MIN" || u == "MAX" {
			return true
		}
		for _, a := range e.Args {
			if exprContainsAgg(a) {
				return true
			}
		}
	case *parser.BinaryOpExpr:
		return exprContainsAgg(e.Left) || exprContainsAgg(e.Right)
	case *parser.UnaryOpExpr:
		return exprContainsAgg(e.Expr)
	case *parser.CastExpr:
		return exprContainsAgg(e.Expr)
	}
	return false
}

func collectAggCalls(ex parser.Expression, out *[]*parser.FuncCallExpr) {
	switch e := ex.(type) {
	case *parser.FuncCallExpr:
		u := strings.ToUpper(e.Name)
		if u == "COUNT" || u == "SUM" || u == "AVG" || u == "MIN" || u == "MAX" {
			*out = append(*out, e)
			return
		}
		for _, a := range e.Args {
			collectAggCalls(a, out)
		}
	case *parser.BinaryOpExpr:
		collectAggCalls(e.Left, out)
		collectAggCalls(e.Right, out)
	case *parser.UnaryOpExpr:
		collectAggCalls(e.Expr, out)
	case *parser.CastExpr:
		collectAggCalls(e.Expr, out)
	}
}

func (c *Coordinator) execDistributedAgg(db string, sel *parser.SelectStmt, readHLC uint64) (ShardResult, error) {
	var allCalls []*parser.FuncCallExpr
	for _, it := range sel.Items {
		collectAggCalls(it.Expr, &allCalls)
	}
	if sel.Having != nil {
		collectAggCalls(sel.Having, &allCalls)
	}
	for _, fc := range allCalls {
		if fc.Distinct {
			// Fall back to base row gather + full AggregateExecutor for COUNT(DISTINCT ...)
			return c.execFallbackFullAgg(db, sel, readHLC)
		}
	}

	var partialItems []parser.SelectItem
	for i, g := range sel.GroupBy {
		partialItems = append(partialItems, parser.SelectItem{Expr: g, Alias: fmt.Sprintf("_g%d", i)})
	}
	specs := make([]aggSpec, len(allCalls))
	for i, fc := range allCalls {
		fn := strings.ToUpper(fc.Name)
		pIdxA := len(partialItems)
		aliasA := fmt.Sprintf("_pa_%d", i)
		specs[i] = aggSpec{fn: fn, call: fc, outIdx: len(sel.GroupBy) + i, pIdxA: pIdxA, pIdxB: -1, partName: aliasA}
		if fn == "AVG" && len(fc.Args) > 0 {
			partialItems = append(partialItems, parser.SelectItem{
				Expr:  &parser.FuncCallExpr{Name: "SUM", Args: fc.Args},
				Alias: aliasA,
			})
			specs[i].pIdxB = len(partialItems)
			partialItems = append(partialItems, parser.SelectItem{
				Expr:  &parser.FuncCallExpr{Name: "COUNT", Args: fc.Args},
				Alias: fmt.Sprintf("_pc_%d", i),
			})
		} else {
			partialItems = append(partialItems, parser.SelectItem{Expr: fc, Alias: aliasA})
		}
	}

	sub := parser.SelectStmt{
		Items: partialItems, FromSchema: sel.FromSchema, From: sel.From,
		FromAlias: sel.FromAlias, Where: sel.Where, GroupBy: sel.GroupBy,
	}
	results, err := c.execSQLAllShards(db, formatSelectSQL(&sub), readHLC)
	if err != nil {
		return ShardResult{}, err
	}

	nGrp := len(sel.GroupBy)
	type groupState struct {
		grpVals []any
		aggs    []any
		cnts    []int64
	}
	groups := make(map[string]*groupState)
	var orderKeys []string

	kb := make([]byte, 0, 64)
	mergeInto := func(row []any) {
		kb = appendClusterKey(kb[:0], row[:nGrp])
		kv := unsafe.String(unsafe.SliceData(kb), len(kb))
		gs := groups[kv]
		if gs == nil {
			grp := make([]any, nGrp)
			copy(grp, row[:nGrp])
			ko := string(kb)
			gs = &groupState{grpVals: grp, aggs: make([]any, len(specs)), cnts: make([]int64, len(specs))}
			groups[ko] = gs
			orderKeys = append(orderKeys, ko)
		}
		for i, sp := range specs {
			v := row[sp.pIdxA]
			switch sp.fn {
			case "COUNT":
				gs.cnts[i] += asInt64Val(v)
				gs.aggs[i] = gs.cnts[i]
			case "SUM":
				if v != nil {
					if gs.aggs[i] == nil {
						gs.aggs[i] = v
					} else {
						gs.aggs[i] = addAggNum(gs.aggs[i], v)
					}
				}
			case "AVG":
				cPart := asInt64Val(row[sp.pIdxB])
				if cPart > 0 && v != nil {
					gs.cnts[i] += cPart
					if gs.aggs[i] == nil {
						gs.aggs[i] = toF64Val(v)
					} else {
						gs.aggs[i] = toF64Val(gs.aggs[i]) + toF64Val(v)
					}
				}
			case "MIN":
				if v != nil && (gs.aggs[i] == nil || executor.CompareValues(v, gs.aggs[i]) < 0) {
					gs.aggs[i] = v
				}
			case "MAX":
				if v != nil && (gs.aggs[i] == nil || executor.CompareValues(v, gs.aggs[i]) > 0) {
					gs.aggs[i] = v
				}
			}
		}
	}

	for _, r := range results {
		for _, row := range r.Rows {
			mergeInto(row)
		}
	}
	if nGrp == 0 && len(groups) == 0 {
		gs := &groupState{aggs: make([]any, len(specs)), cnts: make([]int64, len(specs))}
		for i, sp := range specs {
			if sp.fn == "COUNT" {
				gs.aggs[i] = int64(0)
			}
		}
		groups[""] = gs
		orderKeys = append(orderKeys, "")
	}

	mergedCols := make([]catalog.Column, nGrp+len(specs))
	for i := 0; i < nGrp; i++ {
		mergedCols[i] = catalog.Column{ID: uint32(i + 1), Slot: i, Name: fmt.Sprintf("_g%d", i)}
	}
	callToRef := make(map[string]string, len(specs))
	for i, sp := range specs {
		refName := fmt.Sprintf("_m_%d", i)
		mergedCols[nGrp+i] = catalog.Column{ID: uint32(nGrp + i + 1), Slot: nGrp + i, Name: refName}
		callToRef[formatExprSQL(sp.call)] = refName
	}

	outCols := buildFinalAggSchema(sel.Items, specs)
	rewrittenItems := make([]parser.Expression, len(sel.Items))
	for i, it := range sel.Items {
		rewrittenItems[i] = replaceCallsWithRefs(it.Expr, callToRef, sel.GroupBy)
	}
	var rewrittenHaving parser.Expression
	if sel.Having != nil {
		rewrittenHaving = replaceCallsWithRefs(sel.Having, callToRef, sel.GroupBy)
	}

	var pairs []aggOutRow
	for _, k := range orderKeys {
		gs := groups[k]
		mRow := make([]any, len(mergedCols))
		copy(mRow[:nGrp], gs.grpVals)
		for i, sp := range specs {
			if sp.fn == "AVG" {
				if gs.cnts[i] > 0 {
					mRow[nGrp+i] = toF64Val(gs.aggs[i]) / float64(gs.cnts[i])
				}
			} else {
				mRow[nGrp+i] = gs.aggs[i]
			}
		}
		if rewrittenHaving != nil {
			hv, herr := executor.EvalRow(rewrittenHaving, mergedCols, mRow)
			if herr != nil || !asBoolTrue(hv) {
				continue
			}
		}
		out := make([]any, len(outCols))
		for i, ex := range rewrittenItems {
			out[i], _ = executor.EvalRow(ex, mergedCols, mRow)
		}
		pairs = append(pairs, aggOutRow{out: out, merged: mRow})
	}
	if len(sel.OrderBy) > 0 && len(pairs) > 1 {
		sortAggOutPairs(pairs, sel.OrderBy, outCols, mergedCols, callToRef, sel.GroupBy)
	}
	outRows := make([][]any, len(pairs))
	for i := range pairs {
		outRows[i] = pairs[i].out
	}
	off := evalOptInt(sel.Offset)
	if off > 0 && int(off) < len(outRows) {
		outRows = outRows[off:]
	} else if off > 0 {
		outRows = nil
	}
	lim := evalOptInt(sel.Limit)
	if lim >= 0 && int(lim) < len(outRows) {
		outRows = outRows[:lim]
	}
	return ShardResult{Cols: outCols, Rows: outRows, Tag: fmt.Sprintf("SELECT %d", len(outRows))}, nil
}
