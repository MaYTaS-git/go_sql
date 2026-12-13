package pgwire

import (
	"fmt"
	"io"
	"strings"

	"gosql/internal/catalog"
	"gosql/internal/sql/parser"
)

func handleShowStmt(w io.Writer, stmt *parser.ShowStmt, formats []int16, sendDesc bool, session *Session) error {
	target := strings.ToLower(strings.TrimSpace(stmt.Target))
	if target == "tables" {
		tables, err := session.Catalog.ListTables(session.Database)
		if err != nil {
			_ = WriteErrorResponse(w, "ERROR", "3D000", err.Error())
			return err
		}
		cols := []catalog.Column{{ID: 1, Name: "table_name", Type: catalog.TypeString}}
		if sendDesc {
			if err := WriteRowDescriptionFormats(w, cols, formats); err != nil {
				return err
			}
		}
		for _, t := range tables {
			if err := WriteDataRowFormats(w, []any{t}, cols, formats, &session.RowScratch); err != nil {
				return err
			}
		}
		return WriteCommandCompleteCount(w, "SELECT", len(tables))
	}

	val := ""
	colName := target
	switch {
	case target == "server_version":
		val = "16.0"
	case target == "server_version_num":
		val = "160000"
	case target == "standard_conforming_strings":
		val = "on"
	case target == "client_encoding" || target == "server_encoding":
		val = "UTF8"
	case strings.Contains(target, "isolation"):
		colName = "transaction_isolation"
		val = "repeatable read"
	case target == "timezone":
		val = "UTC"
	case target == "integer_datetimes":
		val = "on"
	case target == "is_superuser":
		val = "on"
	case target == "search_path":
		val = "\"$user\", public"
	case target == "max_identifier_length":
		val = "63"
	}
	return sendSingleStringRow(w, colName, val, formats, sendDesc, "SHOW", &session.RowScratch)
}

func handleExplainStmt(w io.Writer, stmt *parser.ExplainStmt, formats []int16, sendDesc bool, session *Session) error {
	var desc string
	switch inner := stmt.Inner.(type) {
	case *parser.SelectStmt:
		desc = fmt.Sprintf("Vectorized Plan (table=%q, joins=%d, order=%d)", inner.From, len(inner.Joins), len(inner.OrderBy))
	default:
		desc = fmt.Sprintf("Execution Plan (%T)", stmt.Inner)
	}
	return sendSingleStringRow(w, "QUERY PLAN", desc, formats, sendDesc, "SELECT 1", &session.RowScratch)
}
