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

func tryExecutePointSelect(w io.Writer, s *parser.SelectStmt, formats []int16, sendDesc bool, session *Session) (bool, error) {
	return tryExecutePointSelectPrepared(w, s, nil, nil, formats, sendDesc, session)
}

func tryExecutePointSelectPrepared(w io.Writer, s *parser.SelectStmt, params []any, prep *PreparedStmt, formats []int16, sendDesc bool, session *Session) (bool, error) {
	var tbl *catalog.Table
	var outCols []catalog.Column
	var colIdx []int
	var colStack [32]catalog.Column
	var idxStack [32]int

	if prep != nil && prep.FastEligible && prep.FastEpoch == session.Catalog.Epoch() && prep.FastTable != nil {
		tbl = prep.FastTable
		outCols = prep.FastOutCols
		colIdx = prep.FastColIdx
	} else {
		if s.From == "" || s.FromSubquery != nil || len(s.CTEs) > 0 || len(s.Joins) > 0 ||
			len(s.GroupBy) > 0 || s.Having != nil || len(s.OrderBy) > 0 || s.Union != nil ||
			s.Where == nil || s.Offset != nil || s.Distinct {
			return false, nil
		}
		if s.FromSchema != "" && !strings.EqualFold(s.FromSchema, "public") {
			return false, nil
		}
		var ok bool
		tbl, ok = ensureFastTable(prep, s.From, session.Database, session)
		if !ok {
			return false, nil
		}
		if prep != nil && prep.FastEligible {
			outCols = prep.FastOutCols
			colIdx = prep.FastColIdx
		} else {
			outCols, colIdx, ok = resolveSimpleProjectionInto(tbl, s.Items, colStack[:0], idxStack[:0])
			if !ok {
				return false, nil
			}
		}
	}

	if s.Limit != nil {
		lit, ok := s.Limit.(*parser.LiteralExpr)
		if !ok {
			return false, nil
		}
		n, ok := lit.Value.(int64)
		if !ok || n < 1 {
			return false, nil
		}
	}

	var pkStack [64]byte
	pkBytes := planner.ExtractSinglePKBytesParamsInto(pkStack[:0], tbl, s.Where, params)
	if pkBytes == nil {
		return false, nil
	}
	var err error

	var raw []byte
	var found bool
	if !session.InTxn || session.ActiveTxn == nil {
		raw, found, err = session.Engine.GetRawRowInto(tbl.ID, pkBytes, session.Clock.Last(), session.RowRawBuf[:0])
		if raw != nil {
			session.RowRawBuf = raw
		}
	} else {
		raw, found, err = session.ActiveTxn.GetRawRow(tbl.ID, pkBytes)
	}
	if err != nil {
		_ = WriteErrorResponse(w, "ERROR", "XX000", err.Error())
		return true, err
	}

	if sendDesc {
		if err := session.WritePointRowDesc(w, tbl, outCols, colIdx, formats, prep); err != nil {
			return true, err
		}
	}

	if !found {
		return true, WriteCommandComplete(w, "SELECT 0")
	}

	handledRow, err := WriteDataRowFromRawPayload(w, raw, tbl, outCols, colIdx, formats, &session.RowScratch)
	if err != nil {
		return true, err
	}
	if handledRow {
		return true, WriteCommandComplete(w, "SELECT 1")
	}

	need := len(tbl.Columns)
	if cap(session.RowBuf) < need {
		session.RowBuf = make([]any, need)
	} else {
		session.RowBuf = session.RowBuf[:need]
	}
	if err := storage.DecodeRowSlotsInto(raw, tbl.GetSlotToOut(), session.RowBuf); err != nil {
		_ = WriteErrorResponse(w, "ERROR", "XX000", err.Error())
		return true, err
	}

	var projVals []any
	if len(outCols) == len(tbl.Columns) && colIdx == nil {
		projVals = session.RowBuf
	} else {
		projVals = make([]any, len(outCols))
		for i, src := range colIdx {
			projVals[i] = session.RowBuf[src]
		}
	}

	if err := WriteDataRowFormats(w, projVals, outCols, formats, &session.RowScratch); err != nil {
		return true, err
	}
	return true, WriteCommandComplete(w, "SELECT 1")
}

func handleTxnStmt(w io.Writer, stmt *parser.TxnStmt, session *Session) error {
	action := strings.ToUpper(stmt.Action)
	switch action {
	case "BEGIN", "START":
		if !session.InTxn {
			tx := storage.NewTxn(session.Engine, session.Clock, false)
			tx.SetExplicit(true)
			session.ActiveTxn = tx
			session.InTxn = true
			session.InError = false
		}
		return WriteCommandComplete(w, "BEGIN")

	case "COMMIT", "END":
		if !session.InTxn || session.ActiveTxn == nil {
			return WriteCommandComplete(w, "COMMIT")
		}
		if session.InError {
			_ = session.ActiveTxn.Rollback()
			session.ActiveTxn = nil
			session.InTxn = false
			session.InError = false
			return WriteCommandComplete(w, "ROLLBACK")
		}
		err := commitTxnWithSync(session.ActiveTxn, session.Engine, session.Catalog, session.Database)
		session.ActiveTxn = nil
		session.InTxn = false
		session.InError = false
		if err != nil {
			_ = WriteErrorResponse(w, "ERROR", mapStorageErrCode(err), err.Error())
			return err
		}
		return WriteCommandComplete(w, "COMMIT")

	case "ROLLBACK":
		if session.ActiveTxn != nil {
			_ = session.ActiveTxn.Rollback()
		}
		session.ActiveTxn = nil
		session.InTxn = false
		session.InError = false
		return WriteCommandComplete(w, "ROLLBACK")

	case "SAVEPOINT":
		if !session.InTxn || session.ActiveTxn == nil {
			err := fmt.Errorf("SAVEPOINT can only be used in transaction blocks")
			_ = WriteErrorResponse(w, "ERROR", "25P01", err.Error())
			return err
		}
		if err := session.ActiveTxn.Savepoint(stmt.Name); err != nil {
			_ = WriteErrorResponse(w, "ERROR", "XX000", err.Error())
			return err
		}
		return WriteCommandComplete(w, "SAVEPOINT")

	case "ROLLBACK_TO", "ROLLBACK TO":
		if !session.InTxn || session.ActiveTxn == nil {
			err := fmt.Errorf("ROLLBACK TO SAVEPOINT can only be used in transaction blocks")
			_ = WriteErrorResponse(w, "ERROR", "25P01", err.Error())
			return err
		}
		if err := session.ActiveTxn.RollbackTo(stmt.Name); err != nil {
			_ = WriteErrorResponse(w, "ERROR", "3B001", err.Error())
			return err
		}
		session.InError = false
		return WriteCommandComplete(w, "ROLLBACK")

	case "RELEASE":
		if !session.InTxn || session.ActiveTxn == nil {
			err := fmt.Errorf("RELEASE SAVEPOINT can only be used in transaction blocks")
			_ = WriteErrorResponse(w, "ERROR", "25P01", err.Error())
			return err
		}
		if err := session.ActiveTxn.ReleaseSavepoint(stmt.Name); err != nil {
			_ = WriteErrorResponse(w, "ERROR", "3B001", err.Error())
			return err
		}
		return WriteCommandComplete(w, "RELEASE")

	default:
		err := fmt.Errorf("unsupported transaction action %q", stmt.Action)
		_ = WriteErrorResponse(w, "ERROR", "42601", err.Error())
		return err
	}
}

func handleSetStmt(w io.Writer, stmt *parser.SetStmt, session *Session) error {
	if strings.EqualFold(stmt.Name, "database") {
		if _, err := session.Catalog.ListTables(stmt.Value); err != nil {
			_ = WriteErrorResponse(w, "ERROR", "3D000", err.Error())
			return err
		}
		session.Database = strings.ToLower(stmt.Value)
	}
	return WriteCommandComplete(w, "SET")
}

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
		return WriteCommandComplete(w, fmt.Sprintf("SELECT %d", len(tables)))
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
