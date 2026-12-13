package pgwire

import (
	"fmt"
	"io"

	"gosql/internal/sql/parser"
	"gosql/internal/sql/planner"
)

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
				_ = WriteCommandCompleteCount(w, "SELECT", portal.RowsSent)
				return nil
			}
			portal.PendingChunk = chunk
			portal.PendingRow = 0
		}

		for portal.PendingRow < portal.PendingChunk.Length {
			avail := portal.PendingChunk.Length - portal.PendingRow
			if maxRows > 0 && sentThisCall+avail > maxRows {
				avail = maxRows - sentThisCall
			}
			endRow := portal.PendingRow + avail
			if err := WriteDataChunkRange(w, portal.PendingChunk, portal.PendingRow, endRow, portal.Schema, portal.ResultFormats, &session.RowScratch); err != nil {
				_ = portal.ActivePlan.Close()
				portal.ActivePlan = nil
				if portal.IsImplicitTxn && portal.ActiveTxn != nil {
					_ = portal.ActiveTxn.Rollback()
				}
				return err
			}
			portal.PendingRow = endRow
			portal.RowsSent += avail
			sentThisCall += avail
			if maxRows > 0 && sentThisCall >= maxRows {
				_ = WritePortalSuspended(w)
				return nil
			}
		}
	}
}
