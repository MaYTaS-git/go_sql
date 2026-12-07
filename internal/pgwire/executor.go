package pgwire

import (
	"errors"
	"fmt"
	"io"
	"strings"

	"gosql/internal/catalog"
	"gosql/internal/sql/parser"
	"gosql/internal/sql/planner"
	"gosql/internal/storage"
)

// DispatchQuery parses and executes one or more semicolon-separated SQL statements in Simple Query mode.
func DispatchQuery(w io.Writer, queryStr string, session *Session) error {
	trimmed := strings.TrimSpace(queryStr)
	if session.Coord != nil {
		session.LastRawSQL = trimmed
	}
	if trimmed == "" || trimmed == ";" {
		return WriteEmptyQueryResponse(w)
	}

	if ast, ok := planner.GlobalPlanCache.Get(trimmed); ok {
		return dispatchSingleStmt(w, ast, session)
	}

	stmts, err := parser.ParseAllSQL(trimmed)
	if err != nil {
		_ = handleSyntaxError(w, trimmed, err)
		if session.InTxn {
			session.InError = true
		}
		return err
	}
	if len(stmts) == 0 {
		return WriteEmptyQueryResponse(w)
	}
	if len(stmts) == 1 && !strings.Contains(strings.TrimSuffix(trimmed, ";"), ";") {
		planner.GlobalPlanCache.Put(trimmed, stmts[0])
	}

	for _, stmt := range stmts {
		if err := dispatchSingleStmt(w, stmt, session); err != nil {
			return err
		}
	}
	return nil
}

// ExecuteBoundStmt executes an already parsed/bound AST statement using the session context.
func ExecuteBoundStmt(w io.Writer, stmt parser.Statement, session *Session) error {
	return dispatchSingleStmt(w, stmt, session)
}

func dispatchSingleStmt(w io.Writer, stmt parser.Statement, session *Session) error {
	if session.InError && !isAllowedInAbortedTxn(stmt) {
		_ = WriteErrorResponse(w, "ERROR", "25P02", "current transaction is aborted, commands ignored until end of transaction block")
		return fmt.Errorf("transaction aborted")
	}
	if err := executeStatement(w, stmt, nil, true, session); err != nil {
		if session.InTxn {
			session.InError = true
		}
		return err
	}
	return nil
}

func executeStatement(w io.Writer, stmt parser.Statement, resultFormats []int16, sendDesc bool, session *Session) error {
	if rejectWriteOnReplica(w, stmt, session) {
		return storage.ErrReadOnlyReplica
	}
	if session != nil && session.Coord != nil {
		return handleClusterStatement(w, stmt, resultFormats, sendDesc, session)
	}
	switch s := stmt.(type) {
	case *parser.TxnStmt:
		return handleTxnStmt(w, s, session)
	case *parser.SetStmt:
		return handleSetStmt(w, s, session)
	case *parser.ShowStmt:
		return handleShowStmt(w, s, resultFormats, sendDesc, session)
	case *parser.NoOpStmt:
		if strings.EqualFold(s.Tag, "DISCARD") {
			session.deallocateStmt("", true)
			session.closeAllPortals()
		}
		return WriteCommandComplete(w, s.Tag)
	case *parser.DeallocateStmt:
		session.deallocateStmt(s.Name, s.All)
		if s.All {
			return WriteCommandComplete(w, "DEALLOCATE ALL")
		}
		return WriteCommandComplete(w, "DEALLOCATE")
	case *parser.ExplainStmt:
		return handleExplainStmt(w, s, resultFormats, sendDesc, session)
	case *parser.CreateDatabaseStmt:
		return handleCreateDatabase(w, s, session)
	case *parser.DropDatabaseStmt:
		return handleDropDatabase(w, s, session)
	case *parser.TruncateStmt:
		return HandleTruncate(w, s, session)
	case *parser.CreateTableStmt:
		return HandleCreateTable(w, s, session)
	case *parser.DropTableStmt:
		return HandleDropTable(w, s, session)
	case *parser.CreateIndexStmt:
		return HandleCreateIndex(w, s, session)
	case *parser.DropIndexStmt:
		return HandleDropIndex(w, s, session)
	case *parser.AlterTableStmt:
		return HandleAlterTable(w, s, session)
	case *parser.InsertStmt:
		return HandleInsert(w, s, resultFormats, sendDesc, session)
	case *parser.UpdateStmt:
		return HandleUpdate(w, s, resultFormats, sendDesc, session)
	case *parser.DeleteStmt:
		return HandleDelete(w, s, resultFormats, sendDesc, session)
	case *parser.CopyStmt:
		return handleCopyStmt(w, s, session)
	case *parser.AnalyzeStmt:
		return handleAnalyzeStmt(w, s, session)
	case *parser.SelectStmt:
		return handleSelectStmt(w, s, resultFormats, sendDesc, session)
	default:
		err := fmt.Errorf("unsupported statement type: %T", stmt)
		_ = WriteErrorResponse(w, "ERROR", "42601", err.Error())
		return err
	}
}

func handleSelectStmt(w io.Writer, stmt *parser.SelectStmt, resultFormats []int16, sendDesc bool, session *Session) error {
	handled, err := tryExecutePointSelect(w, stmt, resultFormats, sendDesc, session)
	if err != nil {
		return err
	}
	if handled {
		return nil
	}

	txn, isImplicit := session.GetOrStartTxn(true)
	plan, err := planner.NewPlanner(session.Catalog, session.Engine).BuildPhysicalPlan(stmt, session.Database, txn)
	if err != nil {
		if isImplicit {
			_ = txn.Rollback()
		}
		_ = WriteErrorResponse(w, "ERROR", mapPlanErrCode(err), err.Error())
		return err
	}
	defer plan.Close()

	if err := plan.Init(); err != nil {
		if isImplicit {
			_ = txn.Rollback()
		}
		code := mapPlanErrCode(err)
		if code == "42000" {
			code = "XX000"
		}
		_ = WriteErrorResponse(w, "ERROR", code, err.Error())
		return err
	}

	schema := plan.Schema()
	if sendDesc {
		if err := WriteRowDescriptionFormats(w, schema, resultFormats); err != nil {
			if isImplicit {
				_ = txn.Rollback()
			}
			return err
		}
	}

	rowCount := 0
	for {
		if session.isCanceled() {
			if isImplicit {
				_ = txn.Rollback()
			}
			err := fmt.Errorf("canceling statement due to user request")
			_ = WriteErrorResponse(w, "ERROR", "57014", err.Error())
			return err
		}
		chunk, err := plan.Next()
		if err != nil {
			if isImplicit {
				_ = txn.Rollback()
			}
			_ = WriteErrorResponse(w, "ERROR", "XX000", err.Error())
			return err
		}
		if chunk == nil {
			break
		}
		if err := WriteDataChunk(w, chunk, schema, resultFormats, &session.RowScratch); err != nil {
			if isImplicit {
				_ = txn.Rollback()
			}
			return err
		}
		rowCount += chunk.Length
	}

	if isImplicit {
		if err := commitTxnWithSync(txn, session.Engine, session.Catalog, session.Database); err != nil {
			_ = WriteErrorResponse(w, "ERROR", mapStorageErrCode(err), err.Error())
			return err
		}
	}
	return WriteCommandComplete(w, fmt.Sprintf("SELECT %d", rowCount))
}

func handleSyntaxError(w io.Writer, query string, err error) error {
	_ = query
	return WriteDetailedErrorResponse(w, "ERROR", "42601", err.Error(), "", "Check SQL syntax near the failing token.", 0)
}

func mapStorageErrCode(err error) string {
	switch {
	case errors.Is(err, storage.ErrSerializationConflict):
		return "40001"
	case errors.Is(err, storage.ErrDuplicateKey):
		return "23505"
	case errors.Is(err, storage.ErrReadOnlyReplica):
		return "25006"
	default:
		return "XX000"
	}
}

func isAllowedInAbortedTxn(stmt parser.Statement) bool {
	tx, ok := stmt.(*parser.TxnStmt)
	if !ok {
		return false
	}
	switch strings.ToUpper(tx.Action) {
	case "ROLLBACK", "ROLLBACK_TO", "ROLLBACK TO", "COMMIT", "END":
		return true
	default:
		return false
	}
}

func sendSingleStringRow(w io.Writer, colName, value string, formats []int16, sendDesc bool, tag string, scratch *[]byte) error {
	cols := []catalog.Column{{ID: 1, Name: colName, Type: catalog.TypeString}}
	if sendDesc {
		if err := WriteRowDescriptionFormats(w, cols, formats); err != nil {
			return err
		}
	}
	if err := WriteDataRowFormats(w, []any{value}, cols, formats, scratch); err != nil {
		return err
	}
	return WriteCommandComplete(w, tag)
}

func handleAnalyzeStmt(w io.Writer, stmt *parser.AnalyzeStmt, session *Session) error {
	dbName := session.Database
	if stmt.Schema != "" && !strings.EqualFold(stmt.Schema, "public") {
		dbName = stmt.Schema
	}
	txn, isImp := session.GetOrStartTxn(true)
	if isImp {
		defer txn.Rollback()
	}

	var targets []string
	if stmt.TableName != "" {
		targets = []string{stmt.TableName}
	} else {
		names, err := session.Catalog.ListTables(dbName)
		if err == nil {
			targets = names
		}
	}

	for _, tName := range targets {
		tbl, err := session.Catalog.GetTable(dbName, tName)
		if err != nil {
			_ = WriteErrorResponse(w, "ERROR", "42P01", err.Error())
			return err
		}
		if _, err := planner.ComputeTableStats(tbl, session.Engine, txn); err != nil {
			_ = WriteErrorResponse(w, "ERROR", "XX000", err.Error())
			return err
		}
	}
	return WriteCommandComplete(w, "ANALYZE")
}
