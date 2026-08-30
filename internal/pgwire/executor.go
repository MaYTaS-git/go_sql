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

// DispatchQuery parses and executes a SQL string over the connection.
func DispatchQuery(w io.Writer, queryStr string, session *Session) error {
	trimmed := strings.TrimSpace(queryStr)
	if trimmed == "" || trimmed == ";" {
		return WriteEmptyQueryResponse(w)
	}

	// Handle standard client metadata & settings queries
	if handled, err := handleSystemQueries(w, trimmed, session); handled {
		return err
	}

	// Check LRU AST statement plan cache
	stmt, ok := planner.GlobalPlanCache.Get(trimmed)
	if !ok {
		var err error
		stmt, err = parser.ParseSQL(trimmed)
		if err != nil {
			return handleSyntaxError(w, trimmed, err)
		}
		planner.GlobalPlanCache.Put(trimmed, stmt)
	}

	switch s := stmt.(type) {
	case *parser.CreateTableStmt:
		return HandleCreateTable(w, s, session.Database, session.Catalog, session.Engine)

	case *parser.DropTableStmt:
		return HandleDropTable(w, s, session.Database, session.Catalog, session.Engine)

	case *parser.InsertStmt:
		tx, isImplicit := session.GetOrStartTxn(false)
		return HandleInsert(w, s, session.Database, session.Catalog, tx, isImplicit)

	case *parser.DeleteStmt:
		tx, isImplicit := session.GetOrStartTxn(false)
		return HandleDelete(w, s, session.Database, session.Catalog, tx, session.Engine, isImplicit)

	case *parser.SelectStmt:
		tx, isImplicit := session.GetOrStartTxn(true)
		err := handleSelect(w, s, session, tx)
		if isImplicit {
			_ = tx.Rollback()
		}
		return err

	case *parser.TxnStmt:
		return handleTxnStmt(w, s, session)

	case *parser.SetStmt:
		return WriteCommandComplete(w, "SET")

	case *parser.ShowStmt:
		return handleShowStmt(w, s)

	default:
		return WriteErrorResponse(w, "ERROR", "0A000", fmt.Sprintf("unsupported statement: %T", stmt))
	}
}

func handleSyntaxError(w io.Writer, query string, err error) error {
	msg := fmt.Sprintf("syntax error: %v", err)
	hint := "Check SQL syntax near token, or inspect documentation for valid SQL commands."
	return WriteDetailedErrorResponse(w, "ERROR", "42601", msg, "", hint, 0)
}

func handleSelect(w io.Writer, stmt *parser.SelectStmt, session *Session, tx *storage.Txn) error {
	p := planner.NewPlanner(session.Catalog, session.Engine)
	plan, err := p.BuildPhysicalPlan(stmt, session.Database, tx)
	if err != nil {
		// Provide dev-friendly table lookup error with "Did you mean?"
		tables, _ := session.Catalog.ListTables(session.Database)
		suggestion := parser.FindClosestMatch(stmt.From, tables)
		hint := ""
		if suggestion != "" {
			hint = fmt.Sprintf("Did you mean %q?", suggestion)
		}
		detail := fmt.Sprintf("Available tables in database %q: %v", session.Database, tables)
		return WriteDetailedErrorResponse(w, "ERROR", "42P01", err.Error(), detail, hint, 0)
	}

	if err := plan.Init(); err != nil {
		return WriteErrorResponse(w, "ERROR", "XX000", err.Error())
	}
	defer plan.Close()

	schema := plan.Schema()
	if err := WriteRowDescription(w, schema); err != nil {
		return err
	}

	totalRows := 0
	rowBuf := make([]any, len(schema))

	for {
		chunk, err := plan.Next()
		if err != nil {
			return WriteErrorResponse(w, "ERROR", "XX000", err.Error())
		}
		if chunk == nil {
			break
		}

		for i := 0; i < chunk.Length; i++ {
			chunk.GetRow(i, rowBuf)
			if err := WriteDataRow(w, rowBuf); err != nil {
				return err
			}
			totalRows++
		}
	}

	return WriteCommandComplete(w, fmt.Sprintf("SELECT %d", totalRows))
}

func handleTxnStmt(w io.Writer, stmt *parser.TxnStmt, session *Session) error {
	switch strings.ToUpper(stmt.Action) {
	case "BEGIN", "START":
		if session.InTxn {
			return WriteCommandComplete(w, "BEGIN")
		}
		session.InTxn = true
		session.ActiveTxn = storage.NewTxn(session.Engine, session.Clock, false)
		return WriteCommandComplete(w, "BEGIN")

	case "COMMIT":
		if session.InTxn && session.ActiveTxn != nil {
			err := session.ActiveTxn.Commit()
			session.InTxn = false
			session.ActiveTxn = nil
			if err != nil {
				return WriteErrorResponse(w, "ERROR", "XX000", err.Error())
			}
		}
		return WriteCommandComplete(w, "COMMIT")

	case "ROLLBACK":
		if session.InTxn && session.ActiveTxn != nil {
			_ = session.ActiveTxn.Rollback()
			session.InTxn = false
			session.ActiveTxn = nil
		}
		return WriteCommandComplete(w, "ROLLBACK")

	default:
		return WriteCommandComplete(w, stmt.Action)
	}
}

func handleShowStmt(w io.Writer, stmt *parser.ShowStmt) error {
	schema := []catalog.Column{{ID: 1, Name: strings.ToLower(stmt.Target), Type: catalog.TypeString}}
	if err := WriteRowDescription(w, schema); err != nil {
		return err
	}
	_ = WriteDataRow(w, []any{"default"})
	return WriteCommandComplete(w, "SHOW")
}

func handleSystemQueries(w io.Writer, query string, session *Session) (bool, error) {
	upper := strings.ToUpper(query)
	if strings.Contains(upper, "PG_DATABASE") {
		cols := []catalog.Column{{ID: 1, Name: "datname", Type: catalog.TypeString}}
		_ = WriteRowDescription(w, cols)
		_ = WriteDataRow(w, []any{"postgres"})
		_ = WriteCommandComplete(w, "SELECT 1")
		return true, nil
	}
	if strings.Contains(upper, "PG_TABLES") || strings.Contains(upper, "INFORMATION_SCHEMA.TABLES") {
		cols := []catalog.Column{
			{ID: 1, Name: "schemaname", Type: catalog.TypeString},
			{ID: 2, Name: "tablename", Type: catalog.TypeString},
		}
		_ = WriteRowDescription(w, cols)
		tables, _ := session.Catalog.ListTables(session.Database)
		for _, t := range tables {
			_ = WriteDataRow(w, []any{"public", t})
		}
		_ = WriteCommandComplete(w, fmt.Sprintf("SELECT %d", len(tables)))
		return true, nil
	}
	return false, nil
}
