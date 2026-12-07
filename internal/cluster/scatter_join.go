package cluster

import (
	"fmt"
	"strings"

	"gosql/internal/catalog"
	"gosql/internal/sql/executor"
	"gosql/internal/sql/parser"
	"gosql/internal/sql/planner"
)

func (c *Coordinator) execDistributedJoin(db, rawSQL string, sel *parser.SelectStmt, readHLC uint64) (ShardResult, error) {
	if res, ok, err := c.tryColocatedJoin(db, rawSQL, sel, readHLC); ok {
		return res, err
	}
	leftRows, leftCols, err := c.gatherJoinSource(db, sel.From, sel.FromSubquery, sel.FromAlias, readHLC)
	if err != nil {
		return ShardResult{}, err
	}
	var pipe executor.Executor = executor.NewValuesExecutor(leftCols, leftRows)

	for _, j := range sel.Joins {
		rRows, rCols, err := c.gatherJoinSource(db, j.Table, j.FromSubquery, j.Alias, readHLC)
		if err != nil {
			_ = pipe.Close()
			return ShardResult{}, err
		}
		rightExec := executor.NewValuesExecutor(rCols, rRows)
		lKey, rKey := planner.ExtractJoinEquiPair(j.On)
		lKey, rKey = alignJoinKeys(pipe.Schema(), rCols, lKey, rKey)
		pipe = executor.NewTypedHashJoinExecutorWithOn(pipe, rightExec, j.Type, lKey, rKey, j.On)
	}
	return execSelectOverPipe(pipe, sel)
}

func execSelectOverPipe(pipe executor.Executor, sel *parser.SelectStmt) (ShardResult, error) {
	if sel.Where != nil {
		pipe = executor.NewFilterExecutor(pipe, sel.Where)
	}
	if len(sel.GroupBy) > 0 || stmtHasAggregates(sel.Items) {
		pipe = executor.NewAggregateExecutorWithHaving(pipe, sel.GroupBy, sel.Items, sel.Having)
	} else {
		pipe = executor.NewProjectionExecutor(pipe, sel.Items)
	}
	return applyTailAndDrain(pipe, sel.OrderBy, sel.Distinct, sel.Limit, sel.Offset)
}

func applyTailAndDrain(pipe executor.Executor, orderBy []parser.OrderByItem, distinct bool, limExpr, offExpr parser.Expression) (ShardResult, error) {
	if distinct {
		pipe = executor.NewDistinctExecutor(pipe)
	}
	if len(orderBy) > 0 {
		pipe = executor.NewSortExecutor(pipe, orderBy)
	}
	lim := evalOptInt(limExpr)
	off := evalOptInt(offExpr)
	if lim >= 0 || off > 0 {
		pipe = executor.NewLimitExecutor(pipe, lim, max(0, off))
	}
	defer pipe.Close()
	if err := pipe.Init(); err != nil {
		return ShardResult{}, err
	}
	outCols := pipe.Schema()
	var rows [][]any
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
			executor.CloneRowStrings(r)
			rows = append(rows, r)
		}
	}
	return ShardResult{Cols: outCols, Rows: rows, Tag: fmt.Sprintf("SELECT %d", len(rows))}, nil
}

func (c *Coordinator) gatherJoinSource(db, tblName string, sub *parser.SelectStmt, alias string, readHLC uint64) ([][]any, []catalog.Column, error) {
	if sub != nil {
		res, err := c.handleClusterSelect(db, "", sub, readHLC)
		if err != nil {
			return nil, nil, err
		}
		cols := make([]catalog.Column, len(res.Cols))
		copy(cols, res.Cols)
		if alias != "" {
			for i := range cols {
				cols[i].TableName = alias
			}
		}
		return res.Rows, cols, nil
	}
	tbl, err := c.getTableFresh(db, tblName)
	if err != nil {
		return nil, nil, err
	}
	return c.gatherTableRows(db, tbl, alias, readHLC)
}

func (c *Coordinator) execDistributedSubquery(db string, sel *parser.SelectStmt, readHLC uint64) (ShardResult, error) {
	rows, cols, err := c.gatherJoinSource(db, "", sel.FromSubquery, sel.FromAlias, readHLC)
	if err != nil {
		return ShardResult{}, err
	}
	return execSelectOverPipe(executor.NewValuesExecutor(cols, rows), sel)
}

func (c *Coordinator) execDistributedUnion(db string, sel *parser.SelectStmt, readHLC uint64) (ShardResult, error) {
	leftSel := *sel
	leftSel.Union = nil
	leftSel.UnionAll = false
	leftSel.OrderBy = nil
	leftSel.Limit = nil
	leftSel.Offset = nil
	lRes, err := c.handleClusterSelect(db, "", &leftSel, readHLC)
	if err != nil {
		return ShardResult{}, err
	}
	rRes, err := c.handleClusterSelect(db, "", sel.Union, readHLC)
	if err != nil {
		return ShardResult{}, err
	}
	cols := lRes.Cols
	if len(cols) == 0 {
		cols = rRes.Cols
	}
	combined := make([][]any, 0, len(lRes.Rows)+len(rRes.Rows))
	combined = append(combined, lRes.Rows...)
	combined = append(combined, rRes.Rows...)
	return applyTailAndDrain(executor.NewValuesExecutor(cols, combined), sel.OrderBy, !sel.UnionAll, sel.Limit, sel.Offset)
}

func (c *Coordinator) tryColocatedJoin(db, rawSQL string, sel *parser.SelectStmt, readHLC uint64) (ShardResult, bool, error) {
	if len(sel.Joins) != 1 || sel.From == "" || sel.FromSubquery != nil || sel.Joins[0].Table == "" || sel.Joins[0].FromSubquery != nil ||
		!strings.EqualFold(sel.Joins[0].Type, "INNER") || len(sel.GroupBy) > 0 || stmtHasAggregates(sel.Items) {
		return ShardResult{}, false, nil
	}
	t1, err1 := c.getTableFresh(db, sel.From)
	t2, err2 := c.getTableFresh(db, sel.Joins[0].Table)
	if err1 != nil || err2 != nil {
		return ShardResult{}, false, nil
	}
	if len(t1.ShardKey) != 1 || len(t2.ShardKey) != 1 {
		if t1.ID != t2.ID {
			return ShardResult{}, false, nil
		}
	}
	sk1, sk2 := t1.EffectiveShardKey(), t2.EffectiveShardKey()
	if len(sk1) != 1 || len(sk2) != 1 {
		return ShardResult{}, false, nil
	}
	c1, _, _ := t1.GetColumnByID(sk1[0])
	c2, _, _ := t2.GetColumnByID(sk2[0])
	if c1.Type != c2.Type {
		return ShardResult{}, false, nil
	}
	lk, rk := planner.ExtractJoinEquiPair(sel.Joins[0].On)
	lc, ok1 := lk.(*parser.ColumnRefExpr)
	rc, ok2 := rk.(*parser.ColumnRefExpr)
	if !ok1 || !ok2 {
		return ShardResult{}, false, nil
	}
	if !((strings.EqualFold(lc.Name, c1.Name) && strings.EqualFold(rc.Name, c2.Name)) ||
		(strings.EqualFold(lc.Name, c2.Name) && strings.EqualFold(rc.Name, c1.Name))) {
		return ShardResult{}, false, nil
	}
	sub := *sel
	sub.Offset = nil
	limitVal := evalOptInt(sel.Limit)
	offsetVal := evalOptInt(sel.Offset)
	if limitVal >= 0 {
		sub.Limit = &parser.LiteralExpr{Value: limitVal + max(0, offsetVal)}
	}
	results, err := c.execSQLAllShards(db, formatSelectSQL(&sub), readHLC)
	if err != nil {
		return ShardResult{}, true, err
	}
	var cols []catalog.Column
	var allRows [][]any
	for _, r := range results {
		if len(cols) == 0 && len(r.Cols) > 0 {
			cols = r.Cols
		}
		allRows = append(allRows, r.Rows...)
	}
	if len(sel.OrderBy) > 0 && len(allRows) > 1 {
		sortClusterRows(cols, allRows, sel.OrderBy)
	}
	if offsetVal > 0 && int(offsetVal) < len(allRows) {
		allRows = allRows[offsetVal:]
	} else if offsetVal > 0 {
		allRows = nil
	}
	if limitVal >= 0 && int(limitVal) < len(allRows) {
		allRows = allRows[:limitVal]
	}
	return ShardResult{Cols: cols, Rows: allRows, Tag: fmt.Sprintf("SELECT %d", len(allRows))}, true, nil
}

func (c *Coordinator) gatherTableRows(db string, tbl *catalog.Table, alias string, readHLC uint64) ([][]any, []catalog.Column, error) {
	results, err := c.execSQLAllShards(db, "SELECT * FROM "+tbl.Name, readHLC)
	if err != nil {
		return nil, nil, err
	}
	cols := make([]catalog.Column, len(tbl.Columns))
	for i, col := range tbl.Columns {
		col.TableName = tbl.Name
		if alias != "" {
			col.TableName = alias
		}
		col.Slot = i
		cols[i] = col
	}
	var allRows [][]any
	for _, r := range results {
		allRows = append(allRows, r.Rows...)
	}
	return allRows, cols, nil
}

func alignJoinKeys(lSchema, rSchema []catalog.Column, lk, rk parser.Expression) (parser.Expression, parser.Expression) {
	lc, ok1 := lk.(*parser.ColumnRefExpr)
	rc, ok2 := rk.(*parser.ColumnRefExpr)
	if ok1 && ok2 {
		if !hasSchemaCol(lSchema, lc) && hasSchemaCol(lSchema, rc) && hasSchemaCol(rSchema, lc) {
			return rc, lc
		}
	}
	return lk, rk
}

func hasSchemaCol(schema []catalog.Column, cr *parser.ColumnRefExpr) bool {
	for _, c := range schema {
		if strings.EqualFold(c.Name, cr.Name) && (cr.Table == "" || strings.EqualFold(c.TableName, cr.Table)) {
			return true
		}
	}
	return false
}
