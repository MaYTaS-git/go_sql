package cluster

import (
	"encoding/binary"
	"fmt"
	"math"
	"slices"
	"unsafe"

	"gosql/internal/catalog"
	"gosql/internal/sql/executor"
	"gosql/internal/sql/parser"
)

func (c *Coordinator) handleClusterSelect(db, rawSQL string, sel *parser.SelectStmt, readHLC uint64) (ShardResult, error) {
	if sel.Where != nil {
		w, ch, err := c.expandExprSubqueries(db, sel.Where, readHLC)
		if err != nil {
			return ShardResult{}, err
		}
		if ch {
			cp := *sel
			cp.Where = w
			sel = &cp
			rawSQL = ""
		}
	}
	if sel.Having != nil {
		hv, ch, err := c.expandExprSubqueries(db, sel.Having, readHLC)
		if err != nil {
			return ShardResult{}, err
		}
		if ch {
			cp := *sel
			cp.Having = hv
			sel = &cp
			rawSQL = ""
		}
	}

	sqlText := rawSQL
	if sqlText == "" {
		sqlText = formatSelectSQL(sel)
	}

	if sel.From != "" && sel.FromSubquery == nil && len(sel.CTEs) == 0 && len(sel.Joins) == 0 && sel.Union == nil && len(sel.GroupBy) == 0 {
		if tbl, err := c.getTableFresh(db, sel.From); err == nil {
			if addr, ok := c.routeWhereSingleShard(tbl, sel.Where); ok {
				c.SingleShardOps.Add(1)
				return c.execSQLShard(addr, db, sqlText, readHLC)
			}
		}
	}

	c.ScatterOps.Add(1)
	if len(sel.Joins) > 0 && sel.Union == nil && len(sel.CTEs) == 0 {
		return c.execDistributedJoin(db, sqlText, sel, readHLC)
	}
	if len(sel.GroupBy) > 0 || stmtHasAggregates(sel.Items) {
		if sel.From != "" && len(sel.Joins) == 0 && sel.Union == nil && sel.FromSubquery == nil && len(sel.CTEs) == 0 {
			return c.execDistributedAgg(db, sel, readHLC)
		}
	}
	return c.execScatterScan(db, sqlText, sel, readHLC)
}

func (c *Coordinator) execScatterScan(db, rawSQL string, sel *parser.SelectStmt, readHLC uint64) (ShardResult, error) {
	if len(sel.CTEs) > 0 {
		return c.execSQLShard(c.nodes[0], db, rawSQL, readHLC)
	}
	if sel.Union != nil {
		return c.execDistributedUnion(db, sel, readHLC)
	}
	if sel.FromSubquery != nil {
		return c.execDistributedSubquery(db, sel, readHLC)
	}
	if sel.From == "" {
		return c.execSQLShard(c.nodes[0], db, rawSQL, readHLC)
	}
	sub := *sel
	sub.Offset = nil
	limitVal := evalOptInt(sel.Limit)
	offsetVal := evalOptInt(sel.Offset)
	if limitVal >= 0 {
		sub.Limit = &parser.LiteralExpr{Value: limitVal + max(0, offsetVal)}
	}
	appendSortKeys := len(sel.OrderBy) > 0 && !sel.Distinct && len(sel.Items) > 0 && !sel.Items[0].IsAll
	if appendSortKeys {
		itemsCopy := append([]parser.SelectItem(nil), sel.Items...)
		for oi, ob := range sel.OrderBy {
			itemsCopy = append(itemsCopy, parser.SelectItem{Expr: ob.Expr, Alias: fmt.Sprintf("_ok_%d", oi)})
		}
		sub.Items = itemsCopy
	}
	fragSQL := formatSelectSQL(&sub)
	results, err := c.execSQLAllShards(db, fragSQL, readHLC)
	if err != nil {
		return ShardResult{}, err
	}

	var cols []catalog.Column
	totalRows := 0
	for _, r := range results {
		if len(cols) == 0 && len(r.Cols) > 0 {
			cols = r.Cols
		}
		totalRows += len(r.Rows)
	}
	allRows := make([][]any, 0, totalRows)
	for _, r := range results {
		allRows = append(allRows, r.Rows...)
	}

	if sel.Distinct && len(allRows) > 1 {
		allRows = dedupClusterRows(cols, allRows)
	}
	if len(sel.OrderBy) > 0 && len(allRows) > 1 {
		if appendSortKeys {
			baseCnt := len(sel.Items)
			synthOrder := make([]parser.OrderByItem, len(sel.OrderBy))
			for oi, ob := range sel.OrderBy {
				synthOrder[oi] = parser.OrderByItem{Expr: &parser.ColumnRefExpr{Name: fmt.Sprintf("_ok_%d", oi)}, Desc: ob.Desc}
			}
			sortClusterRows(cols, allRows, synthOrder)
			if baseCnt < len(cols) {
				cols = cols[:baseCnt]
				for i := range allRows {
					allRows[i] = allRows[i][:baseCnt]
				}
			}
		} else {
			sortClusterRows(cols, allRows, sel.OrderBy)
		}
	}
	if offsetVal > 0 {
		if int(offsetVal) >= len(allRows) {
			allRows = nil
		} else {
			allRows = allRows[offsetVal:]
		}
	}
	if limitVal >= 0 && int(limitVal) < len(allRows) {
		allRows = allRows[:limitVal]
	}
	return ShardResult{Cols: cols, Rows: allRows, Tag: fmt.Sprintf("SELECT %d", len(allRows))}, nil
}

func appendClusterKey(buf []byte, vals []any) []byte {
	for _, v := range vals {
		if v == nil {
			buf = append(buf, 0)
			continue
		}
		switch x := v.(type) {
		case bool:
			if x {
				buf = append(buf, 1, 1)
			} else {
				buf = append(buf, 1, 0)
			}
		case int64:
			buf = append(buf, 2)
			buf = binary.LittleEndian.AppendUint64(buf, uint64(x))
		case int:
			buf = append(buf, 2)
			buf = binary.LittleEndian.AppendUint64(buf, uint64(int64(x)))
		case float64:
			buf = append(buf, 3)
			buf = binary.LittleEndian.AppendUint64(buf, math.Float64bits(x))
		case string:
			buf = append(buf, 4)
			buf = binary.LittleEndian.AppendUint32(buf, uint32(len(x)))
			buf = append(buf, x...)
		default:
			s := fmt.Sprint(x)
			buf = append(buf, 5)
			buf = binary.LittleEndian.AppendUint32(buf, uint32(len(s)))
			buf = append(buf, s...)
		}
	}
	return buf
}

func dedupClusterRows(cols []catalog.Column, rows [][]any) [][]any {
	seen := make(map[string]struct{}, len(rows))
	out := make([][]any, 0, len(rows))
	_ = cols
	kb := make([]byte, 0, 64)
	for _, r := range rows {
		kb = appendClusterKey(kb[:0], r)
		kv := unsafe.String(unsafe.SliceData(kb), len(kb))
		if _, ok := seen[kv]; !ok {
			seen[string(kb)] = struct{}{}
			out = append(out, r)
		}
	}
	return out
}

func sortClusterRows(cols []catalog.Column, rows [][]any, orderBy []parser.OrderByItem) {
	nObs := len(orderBy)
	type keyed struct {
		row  []any
		keys []any
	}
	keySlab := make([]any, len(rows)*nObs)
	items := make([]keyed, len(rows))
	for i, r := range rows {
		ks := keySlab[i*nObs : (i+1)*nObs]
		for oi, ob := range orderBy {
			v, _ := executor.EvalRow(ob.Expr, cols, r)
			ks[oi] = v
		}
		items[i] = keyed{row: r, keys: ks}
	}
	slices.SortStableFunc(items, func(a, b keyed) int {
		for oi, ob := range orderBy {
			cmp := executor.CompareValues(a.keys[oi], b.keys[oi])
			if cmp != 0 {
				if ob.Desc {
					return -cmp
				}
				return cmp
			}
		}
		return 0
	})
	for i := range items {
		rows[i] = items[i].row
	}
}

func evalOptInt(expr parser.Expression) int64 {
	if expr == nil {
		return -1
	}
	v, err := executor.EvalRow(expr, nil, nil)
	if err != nil {
		return -1
	}
	switch x := v.(type) {
	case int64:
		return x
	case int:
		return int64(x)
	default:
		return -1
	}
}
