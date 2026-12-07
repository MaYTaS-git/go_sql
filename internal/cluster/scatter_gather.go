package cluster

import (
	"fmt"
	"sort"
	"strings"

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
	var allRows [][]any
	for _, r := range results {
		if len(cols) == 0 && len(r.Cols) > 0 {
			cols = r.Cols
		}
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

func dedupClusterRows(cols []catalog.Column, rows [][]any) [][]any {
	seen := make(map[string]struct{}, len(rows))
	out := make([][]any, 0, len(rows))
	_ = cols
	for _, r := range rows {
		var sb strings.Builder
		for i, v := range r {
			if i > 0 {
				sb.WriteByte(0x1F)
			}
			sb.WriteString(fmt.Sprint(v))
		}
		k := sb.String()
		if _, ok := seen[k]; !ok {
			seen[k] = struct{}{}
			out = append(out, r)
		}
	}
	return out
}

func sortClusterRows(cols []catalog.Column, rows [][]any, orderBy []parser.OrderByItem) {
	type keyed struct {
		row  []any
		keys []any
	}
	items := make([]keyed, len(rows))
	for i, r := range rows {
		ks := make([]any, len(orderBy))
		for oi, ob := range orderBy {
			v, _ := executor.EvalRow(ob.Expr, cols, r)
			ks[oi] = v
		}
		items[i] = keyed{row: r, keys: ks}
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
