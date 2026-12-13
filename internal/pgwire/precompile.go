package pgwire

import (
	"strings"

	"gosql/internal/catalog"
	"gosql/internal/sql/parser"
	"gosql/internal/sql/planner"
	"gosql/internal/storage"
)

type sessionPointEntry struct {
	stmt    *parser.SelectStmt
	db      string
	epoch   uint64
	tbl     *catalog.Table
	outCols []catalog.Column
	colIdx  []int
	rowDesc []byte
}

func hashColIdx(tableID uint32, colIdx []int) uint64 {
	h := uint64(tableID)*0x9e3779b97f4a7c15 ^ uint64(len(colIdx)+1)
	for _, idx := range colIdx {
		h = (h * 1099511628211) ^ uint64(idx+1)
	}
	return h
}

func lookupSessionPoint(s *Session, stmt *parser.SelectStmt, epoch uint64) (*sessionPointEntry, bool) {
	if s == nil || stmt == nil {
		return nil, false
	}
	for i := range s.pointSlots {
		e := &s.pointSlots[i]
		if e.stmt == stmt && e.epoch == epoch && e.db == s.Database && e.tbl != nil {
			return e, true
		}
	}
	return nil, false
}

func storeSessionPoint(s *Session, stmt *parser.SelectStmt, epoch uint64, tbl *catalog.Table, outCols []catalog.Column, colIdx []int) *sessionPointEntry {
	if s == nil || stmt == nil || tbl == nil {
		return nil
	}
	var ownedCols []catalog.Column
	var ownedIdx []int
	if colIdx != nil {
		ownedCols = append([]catalog.Column(nil), outCols...)
		ownedIdx = append([]int(nil), colIdx...)
	} else {
		ownedCols = outCols
	}
	e := &s.pointSlots[s.pointNext&7]
	*e = sessionPointEntry{
		stmt:    stmt,
		db:      s.Database,
		epoch:   epoch,
		tbl:     tbl,
		outCols: ownedCols,
		colIdx:  ownedIdx,
		rowDesc: appendRowDescriptionFormats(nil, ownedCols, nil),
	}
	s.pointNext++
	return e
}

// ensureFastTable resolves the target *catalog.Table for stmt once per catalog DDL epoch
// using a single atomic epoch check instead of reacquiring catalog locks every Execute.
func ensureFastTable(stmt *PreparedStmt, tblName, dbName string, session *Session) (*catalog.Table, bool) {
	if stmt == nil {
		tbl, err := session.Catalog.GetTable(dbName, tblName)
		return tbl, err == nil
	}
	curEpoch := session.Catalog.Epoch()
	if stmt.FastTable != nil && stmt.FastEpoch == curEpoch {
		return stmt.FastTable, true
	}
	tbl, err := session.Catalog.GetTable(dbName, tblName)
	if err != nil {
		return nil, false
	}
	precompilePreparedTable(stmt, tbl, curEpoch)
	return tbl, true
}

func precompilePreparedTable(stmt *PreparedStmt, tbl *catalog.Table, curEpoch uint64) {
	if stmt == nil || tbl == nil {
		return
	}
	stmt.FastTable = tbl
	stmt.FastEpoch = curEpoch
	stmt.FastColIdx = nil
	stmt.FastOutCols = nil
	stmt.FastRowDesc = nil
	stmt.FastEligible = false

	if sel, ok := stmt.AST.(*parser.SelectStmt); ok {
		if sel.From != "" && sel.FromSubquery == nil && len(sel.CTEs) == 0 && len(sel.Joins) == 0 &&
			len(sel.GroupBy) == 0 && sel.Having == nil && len(sel.OrderBy) == 0 && sel.Union == nil &&
			sel.Where != nil && sel.Offset == nil && !sel.Distinct &&
			(sel.FromSchema == "" || strings.EqualFold(sel.FromSchema, "public")) {
			outCols, colIdx, ok := resolveSimpleProjection(tbl, sel.Items)
			if ok {
				stmt.FastOutCols = outCols
				stmt.FastColIdx = colIdx
				stmt.FastEligible = true
				stmt.FastRowDesc = appendRowDescriptionFormats(nil, outCols, nil)
			}
		}
	}
}

func previewResultCols(query string, ast parser.Statement, session *Session) []catalog.Column {
	return previewResultColsWithTable(query, ast, nil, session)
}

func previewResultColsWithTable(query string, ast parser.Statement, tbl *catalog.Table, session *Session) []catalog.Column {
	_ = query
	if ast == nil {
		return nil
	}
	switch s := ast.(type) {
	case *parser.ShowStmt:
		name := strings.ToLower(strings.TrimSpace(s.Target))
		if strings.Contains(name, "isolation") {
			name = "transaction_isolation"
		}
		return []catalog.Column{{ID: 1, Name: name, Type: catalog.TypeString}}
	case *parser.ExplainStmt:
		return []catalog.Column{{ID: 1, Name: "QUERY PLAN", Type: catalog.TypeString}}
	case *parser.InsertStmt:
		if tbl != nil {
			return returningSchemaFromTable(tbl, s.Returning)
		}
		return returningSchema(session.Catalog, session.Database, s.TableName, s.Returning)
	case *parser.UpdateStmt:
		if tbl != nil {
			return returningSchemaFromTable(tbl, s.Returning)
		}
		return returningSchema(session.Catalog, session.Database, s.TableName, s.Returning)
	case *parser.DeleteStmt:
		if tbl != nil {
			return returningSchemaFromTable(tbl, s.Returning)
		}
		return returningSchema(session.Catalog, session.Database, s.TableName, s.Returning)
	case *parser.SelectStmt:
		if cols, ok := previewSimpleSelectColsWithTable(s, tbl, session); ok {
			return cols
		}
		maxP := planner.MaxParamIndex(s)
		boundStmt := parser.Statement(s)
		if maxP > 0 {
			dummy := make([]any, maxP)
			for i := range dummy {
				dummy[i] = int64(0)
			}
			if b, err := planner.BindStatementParams(s, dummy); err == nil {
				boundStmt = b
			}
		}
		txn := storage.NewTxn(session.Engine, session.Clock, true)
		defer txn.Rollback()
		plan, err := planner.NewPlanner(session.Catalog, session.Engine).BuildPhysicalPlan(boundStmt, session.Database, txn)
		if err != nil {
			return nil
		}
		defer plan.Close()
		cols := make([]catalog.Column, len(plan.Schema()))
		copy(cols, plan.Schema())
		return cols
	}
	return nil
}

func previewSimpleSelectCols(s *parser.SelectStmt, session *Session) ([]catalog.Column, bool) {
	return previewSimpleSelectColsWithTable(s, nil, session)
}

func previewSimpleSelectColsWithTable(s *parser.SelectStmt, tbl *catalog.Table, session *Session) ([]catalog.Column, bool) {
	if s.From == "" || s.FromSubquery != nil || len(s.CTEs) > 0 || len(s.Joins) > 0 ||
		len(s.GroupBy) > 0 || s.Having != nil || s.Union != nil {
		return nil, false
	}
	if s.FromSchema != "" && !strings.EqualFold(s.FromSchema, "public") {
		return nil, false
	}
	if tbl == nil {
		var err error
		tbl, err = session.Catalog.GetTable(session.Database, s.From)
		if err != nil {
			return nil, false
		}
	}
	outCols, _, ok := resolveSimpleProjection(tbl, s.Items)
	if !ok {
		return nil, false
	}
	return outCols, true
}

func buildSlotToOut(table *catalog.Table) []int {
	return table.GetSlotToOut()
}

func resolveSimpleProjection(tbl *catalog.Table, items []parser.SelectItem) ([]catalog.Column, []int, bool) {
	return resolveSimpleProjectionInto(tbl, items, nil, nil)
}

func resolveSimpleProjectionInto(tbl *catalog.Table, items []parser.SelectItem, outCols []catalog.Column, colIdx []int) ([]catalog.Column, []int, bool) {
	if len(items) == 1 && items[0].IsAll {
		return tbl.Columns, nil, true
	}
	outCols = outCols[:0]
	colIdx = colIdx[:0]
	for _, it := range items {
		if it.IsAll {
			for i, c := range tbl.Columns {
				outCols = append(outCols, c)
				colIdx = append(colIdx, i)
			}
			continue
		}
		cr, ok := it.Expr.(*parser.ColumnRefExpr)
		if !ok {
			return nil, nil, false
		}
		if cr.Name == "*" {
			for i, c := range tbl.Columns {
				outCols = append(outCols, c)
				colIdx = append(colIdx, i)
			}
			continue
		}
		col, idx, found := tbl.GetColumn(cr.Name)
		if !found {
			return nil, nil, false
		}
		outC := *col
		if it.Alias != "" {
			outC.Name = it.Alias
		}
		outCols = append(outCols, outC)
		colIdx = append(colIdx, idx)
	}
	return outCols, colIdx, true
}
