package pgwire

import (
	"encoding/binary"
	"fmt"
	"io"
	"strings"

	"gosql/internal/catalog"
	"gosql/internal/sql/parser"
	"gosql/internal/sql/planner"
	"gosql/internal/telemetry"
)

func handleParse(w io.Writer, payload []byte, session *Session) {
	off := 0
	stmtName, ok1 := readCString(payload, &off)
	query, ok2 := readCString(payload, &off)
	if !ok1 || !ok2 || off+2 > len(payload) {
		_ = WriteErrorResponse(w, "ERROR", "08P01", "malformed Parse message")
		session.InPipeErr = true
		return
	}

	numParams := int(binary.BigEndian.Uint16(payload[off : off+2]))
	off += 2
	explicitOIDs := make([]uint32, numParams)
	for i := range numParams {
		if off+4 > len(payload) {
			break
		}
		explicitOIDs[i] = binary.BigEndian.Uint32(payload[off : off+4])
		off += 4
	}

	trimmed := strings.TrimSpace(query)
	if trimmed == "" || trimmed == ";" {
		session.Statements[stmtName] = &PreparedStmt{Name: stmtName, Query: trimmed}
		_ = WriteParseComplete(w)
		return
	}

	var ast parser.Statement
	if handled := isFastSystemQuery(trimmed); !handled {
		var found bool
		ast, found = planner.GlobalPlanCache.Get(trimmed)
		if !found {
			var err error
			ast, err = parser.ParseSQL(trimmed)
			if err != nil {
				_ = handleSyntaxError(w, trimmed, err)
				session.InPipeErr = true
				return
			}
			planner.GlobalPlanCache.Put(trimmed, ast)
		}
	}

	maxParam := planner.MaxParamIndex(ast)
	paramCount := max(numParams, maxParam)
	inferredOIDs := inferParamOIDs(ast, session.Database, session.Catalog, paramCount, explicitOIDs)
	resCols := previewResultCols(trimmed, ast, session)

	session.Statements[stmtName] = &PreparedStmt{
		Name:       stmtName,
		Query:      trimmed,
		AST:        ast,
		ParamOIDs:  inferredOIDs,
		ResultCols: resCols,
	}
	_ = WriteParseComplete(w)
}

func handleBind(w io.Writer, payload []byte, session *Session) {
	off := 0
	portalName, ok1 := readCString(payload, &off)
	stmtName, ok2 := readCString(payload, &off)
	if !ok1 || !ok2 || off+2 > len(payload) {
		_ = WriteErrorResponse(w, "ERROR", "08P01", "malformed Bind message")
		session.InPipeErr = true
		return
	}

	stmt, exists := session.Statements[stmtName]
	if !exists {
		_ = WriteErrorResponse(w, "ERROR", "26000", fmt.Sprintf("prepared statement %q does not exist", stmtName))
		session.InPipeErr = true
		return
	}

	numFmt := int(binary.BigEndian.Uint16(payload[off : off+2]))
	off += 2
	paramFmts := make([]int16, numFmt)
	for i := range numFmt {
		if off+2 > len(payload) {
			break
		}
		paramFmts[i] = int16(binary.BigEndian.Uint16(payload[off : off+2]))
		off += 2
	}

	if off+2 > len(payload) {
		_ = WriteErrorResponse(w, "ERROR", "08P01", "malformed Bind param count")
		session.InPipeErr = true
		return
	}
	numVals := int(binary.BigEndian.Uint16(payload[off : off+2]))
	off += 2

	params := make([]any, numVals)
	for i := range numVals {
		if off+4 > len(payload) {
			break
		}
		vLen := int(int32(binary.BigEndian.Uint32(payload[off : off+4])))
		off += 4
		if vLen == -1 {
			params[i] = nil
			continue
		}
		if off+vLen > len(payload) {
			_ = WriteErrorResponse(w, "ERROR", "08P01", "truncated Bind param value")
			session.InPipeErr = true
			return
		}
		raw := payload[off : off+vLen]
		off += vLen
		var fmtCode int16
		if len(paramFmts) == 1 {
			fmtCode = paramFmts[0]
		} else if i < len(paramFmts) {
			fmtCode = paramFmts[i]
		}
		var oid uint32
		if i < len(stmt.ParamOIDs) {
			oid = stmt.ParamOIDs[i]
		}
		params[i] = decodeBindParam(raw, fmtCode, catalog.OID(oid))
	}

	var resFmts []int16
	if off+2 <= len(payload) {
		numRes := int(binary.BigEndian.Uint16(payload[off : off+2]))
		off += 2
		resFmts = make([]int16, numRes)
		for i := range numRes {
			if off+2 > len(payload) {
				break
			}
			resFmts[i] = int16(binary.BigEndian.Uint16(payload[off : off+2]))
			off += 2
		}
	}

	var boundAST parser.Statement
	if stmt.AST != nil {
		var err error
		boundAST, err = planner.BindStatementParams(stmt.AST, params)
		if err != nil {
			_ = WriteErrorResponse(w, "ERROR", "08P01", err.Error())
			session.InPipeErr = true
			return
		}
	}

	if old, ok := session.Portals[portalName]; ok && old.ActivePlan != nil {
		_ = old.ActivePlan.Close()
	}
	session.Portals[portalName] = &Portal{
		Name:          portalName,
		Stmt:          stmt,
		BoundAST:      boundAST,
		Params:        params,
		ResultFormats: resFmts,
		Schema:        stmt.ResultCols,
	}
	_ = WriteBindComplete(w)
}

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
		if len(stmt.ResultCols) > 0 {
			_ = WriteRowDescription(w, stmt.ResultCols)
		} else {
			_ = WriteNoData(w)
		}
		return
	}

	if kind == 'P' {
		portal, ok := session.Portals[name]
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

	portal, ok := session.Portals[portalName]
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
		delete(session.Statements, name)
	} else if kind == 'P' {
		if p, ok := session.Portals[name]; ok {
			if p.ActivePlan != nil {
				_ = p.ActivePlan.Close()
			}
			delete(session.Portals, name)
		}
	}
	_ = WriteCloseComplete(w)
}
