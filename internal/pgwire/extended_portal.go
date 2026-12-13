package pgwire

import (
	"encoding/binary"
	"fmt"
	"io"

	"gosql/internal/sql/parser"
	"gosql/internal/storage"
	"gosql/internal/telemetry"
)

func handleDescribe(w io.Writer, payload []byte, session *Session) {
	if len(payload) < 2 {
		_ = WriteErrorResponse(w, "ERROR", "08P01", "malformed Describe message")
		session.InPipeErr = true
		return
	}
	kind := payload[0]
	off := 1
	name, _ := readCString(payload, &off)

	if kind == 'S' {
		stmt, ok := session.Statements[name]
		if !ok {
			_ = WriteErrorResponse(w, "ERROR", "26000", fmt.Sprintf("prepared statement %q does not exist", name))
			session.InPipeErr = true
			return
		}
		_ = WriteParameterDescription(w, stmt.ParamOIDs)
		if len(stmt.FastRowDesc) > 0 && stmt.FastEpoch == session.Catalog.Epoch() {
			_, _ = w.Write(stmt.FastRowDesc)
		} else if len(stmt.ResultCols) > 0 {
			_ = WriteRowDescription(w, stmt.ResultCols)
		} else {
			_ = WriteNoData(w)
		}
		return
	}

	if kind == 'P' {
		portal, ok := session.getPortal(name)
		if !ok {
			_ = WriteErrorResponse(w, "ERROR", "34000", fmt.Sprintf("portal %q does not exist", name))
			session.InPipeErr = true
			return
		}
		if len(portal.Schema) > 0 {
			_ = WriteRowDescriptionFormats(w, portal.Schema, portal.ResultFormats)
		} else {
			_ = WriteNoData(w)
		}
		return
	}

	_ = WriteErrorResponse(w, "ERROR", "08P01", fmt.Sprintf("unknown Describe target %c", kind))
	session.InPipeErr = true
}

func handleExecute(w io.Writer, payload []byte, session *Session) {
	off := 0
	portalName, _ := readCString(payload, &off)
	var maxRows uint32
	if off+4 <= len(payload) {
		maxRows = binary.BigEndian.Uint32(payload[off : off+4])
	}

	portal, ok := session.getPortal(portalName)
	if !ok {
		_ = WriteErrorResponse(w, "ERROR", "34000", fmt.Sprintf("portal %q does not exist", portalName))
		session.InPipeErr = true
		return
	}

	telemetry.TotalQueries.Add(1)
	if portal.Stmt.Query == "" || portal.Stmt.Query == ";" {
		_ = WriteEmptyQueryResponse(w)
		return
	}

	if err := executePortal(w, portal, int(maxRows), session); err != nil {
		session.InPipeErr = true
	}
}

func handleClose(w io.Writer, payload []byte, session *Session) {
	if len(payload) < 2 {
		_ = WriteErrorResponse(w, "ERROR", "08P01", "malformed Close message")
		session.InPipeErr = true
		return
	}
	kind := payload[0]
	off := 1
	name, _ := readCString(payload, &off)
	if kind == 'S' {
		session.deallocateStmt(name, false)
	} else if kind == 'P' {
		session.closePortal(name)
	}
	_ = WriteCloseComplete(w)
}

func tryExecuteFastPortal(w io.Writer, portal *Portal, maxRows int, session *Session) (bool, error) {
	if rejectWriteOnReplica(w, portal.Stmt.AST, session) {
		return true, storage.ErrReadOnlyReplica
	}
	if session != nil && session.Coord != nil {
		return false, nil
	}
	switch s := portal.Stmt.AST.(type) {
	case *parser.SelectStmt:
		if maxRows != 0 {
			return false, nil
		}
		return tryExecutePointSelectPrepared(w, s, portal.Params, portal.Stmt, portal.ResultFormats, false, session)
	case *parser.InsertStmt:
		tbl, ok := ensureFastTable(portal.Stmt, s.TableName, session.Database, session)
		if !ok {
			return false, nil
		}
		return tryFastInsertParams(w, s, tbl, portal.Params, portal.ResultFormats, false, session)
	case *parser.UpdateStmt:
		tbl, ok := ensureFastTable(portal.Stmt, s.TableName, session.Database, session)
		if !ok {
			return false, nil
		}
		return tryFastPointUpdateParams(w, s, tbl, portal.Params, session)
	case *parser.DeleteStmt:
		tbl, ok := ensureFastTable(portal.Stmt, s.TableName, session.Database, session)
		if !ok {
			return false, nil
		}
		return tryFastPointDeleteParams(w, s, tbl, portal.Params, session)
	}
	return false, nil
}
