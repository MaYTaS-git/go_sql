package pgwire

import (
	"fmt"
	"io"
	"strings"

	"gosql/internal/catalog"
	"gosql/internal/sql/parser"
	"gosql/internal/sql/planner"
	"gosql/internal/storage"
)

func previewResultCols(query string, ast parser.Statement, session *Session) []catalog.Column {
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
		return returningSchema(session.Catalog, session.Database, s.TableName, s.Returning)
	case *parser.UpdateStmt:
		return returningSchema(session.Catalog, session.Database, s.TableName, s.Returning)
	case *parser.DeleteStmt:
		return returningSchema(session.Catalog, session.Database, s.TableName, s.Returning)
	case *parser.SelectStmt:
		if cols, ok := previewSimpleSelectCols(s, session); ok {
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

func executePortal(w io.Writer, portal *Portal, maxRows int, session *Session) error {
	if portal.Stmt.AST == nil {
		return WriteEmptyQueryResponse(w)
	}

	if session.InError {
		if !isAllowedInAbortedTxn(portal.Stmt.AST) {
			_ = WriteErrorResponse(w, "ERROR", "25P02", "current transaction is aborted, commands ignored until end of transaction block")
			return fmt.Errorf("transaction aborted")
		}
	}

	if portal.BoundAST == nil && portal.ActivePlan == nil {
		handled, err := tryExecuteFastPortal(w, portal, maxRows, session)
		if err != nil {
			if session.InTxn {
				session.InError = true
			}
			return err
		}
		if handled {
			return nil
		}
		bound, err := planner.BindStatementParams(portal.Stmt.AST, portal.Params)
		if err != nil {
			_ = WriteErrorResponse(w, "ERROR", "08P01", err.Error())
			session.InPipeErr = true
			return err
		}
		portal.BoundAST = bound
	}

	stmt := portal.BoundAST
	if stmt == nil {
		stmt = portal.Stmt.AST
	}

	sel, isSelect := stmt.(*parser.SelectStmt)
	if session.Coord != nil {
		done, err := handleClusterPortal(w, portal, maxRows, isSelect, stmt, session)
		if done || err != nil {
			return err
		}
	} else if !isSelect {
		if err := executeStatement(w, stmt, portal.ResultFormats, false, session); err != nil {
			if session.InTxn {
				session.InError = true
			}
			return err
		}
		return nil
	}

	if portal.ActivePlan == nil {
		if maxRows == 0 {
			handled, err := tryExecutePointSelect(w, sel, portal.ResultFormats, false, session)
			if err != nil {
				if session.InTxn {
					session.InError = true
				}
				return err
			}
			if handled {
				return nil
			}
		}

		txn, isImp := session.GetOrStartTxn(true)
		plan, err := planner.NewPlanner(session.Catalog, session.Engine).BuildPhysicalPlan(sel, session.Database, txn)
		if err != nil {
			if isImp {
				_ = txn.Rollback()
			}
			if session.InTxn {
				session.InError = true
			}
			_ = WriteErrorResponse(w, "ERROR", mapPlanErrCode(err), err.Error())
			return err
		}
		if err := plan.Init(); err != nil {
			_ = plan.Close()
			if isImp {
				_ = txn.Rollback()
			}
			if session.InTxn {
				session.InError = true
			}
			code := mapPlanErrCode(err)
			if code == "42000" {
				code = "XX000"
			}
			_ = WriteErrorResponse(w, "ERROR", code, err.Error())
			return err
		}
		portal.ActivePlan = plan
		portal.ActiveTxn = txn
		portal.IsImplicitTxn = isImp
		portal.Schema = plan.Schema()
		portal.PendingChunk = nil
		portal.PendingRow = 0
		portal.RowsSent = 0
	}

	sentThisCall := 0
	for {
		if session.isCanceled() {
			if portal.ActivePlan != nil {
				_ = portal.ActivePlan.Close()
				portal.ActivePlan = nil
			}
			if portal.IsImplicitTxn && portal.ActiveTxn != nil {
				_ = portal.ActiveTxn.Rollback()
			}
			err := fmt.Errorf("canceling statement due to user request")
			_ = WriteErrorResponse(w, "ERROR", "57014", err.Error())
			return err
		}
		if portal.PendingChunk == nil || portal.PendingRow >= portal.PendingChunk.Length {
			chunk, err := portal.ActivePlan.Next()
			if err != nil {
				_ = portal.ActivePlan.Close()
				portal.ActivePlan = nil
				if portal.IsImplicitTxn && portal.ActiveTxn != nil {
					_ = portal.ActiveTxn.Rollback()
				}
				if session.InTxn {
					session.InError = true
				}
				_ = WriteErrorResponse(w, "ERROR", "XX000", err.Error())
				return err
			}
			if chunk == nil {
				_ = portal.ActivePlan.Close()
				portal.ActivePlan = nil
				portal.PendingChunk = nil
				if portal.IsImplicitTxn && portal.ActiveTxn != nil {
					_ = commitTxnWithSync(portal.ActiveTxn, session.Engine, session.Catalog, session.Database)
				}
				_ = WriteCommandComplete(w, fmt.Sprintf("SELECT %d", portal.RowsSent))
				return nil
			}
			portal.PendingChunk = chunk
			portal.PendingRow = 0
		}

		for portal.PendingRow < portal.PendingChunk.Length {
			if err := WriteDataRowFromChunk(w, portal.PendingChunk, portal.PendingRow, portal.Schema, portal.ResultFormats, &session.RowScratch); err != nil {
				_ = portal.ActivePlan.Close()
				portal.ActivePlan = nil
				if portal.IsImplicitTxn && portal.ActiveTxn != nil {
					_ = portal.ActiveTxn.Rollback()
				}
				return err
			}
			portal.PendingRow++
			portal.RowsSent++
			sentThisCall++
			if maxRows > 0 && sentThisCall >= maxRows {
				_ = WritePortalSuspended(w)
				return nil
			}
		}
	}
}

func previewSimpleSelectCols(s *parser.SelectStmt, session *Session) ([]catalog.Column, bool) {
	if s.From == "" || s.FromSubquery != nil || len(s.CTEs) > 0 || len(s.Joins) > 0 ||
		len(s.GroupBy) > 0 || s.Having != nil || s.Union != nil {
		return nil, false
	}
	if s.FromSchema != "" && !strings.EqualFold(s.FromSchema, "public") {
		return nil, false
	}
	tbl, err := session.Catalog.GetTable(session.Database, s.From)
	if err != nil {
		return nil, false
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
