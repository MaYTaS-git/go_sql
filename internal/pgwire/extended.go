package pgwire

import (
	"encoding/binary"
	"fmt"
	"io"
	"strings"

	"gosql/internal/catalog"
	"gosql/internal/sql/parser"
	"gosql/internal/sql/planner"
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
	var explicitStack [16]uint32
	var explicitOIDs []uint32
	if numParams > 0 {
		if numParams <= len(explicitStack) {
			explicitOIDs = explicitStack[:numParams]
		} else {
			explicitOIDs = make([]uint32, numParams)
		}
		for i := range numParams {
			if off+4 > len(payload) {
				break
			}
			explicitOIDs[i] = binary.BigEndian.Uint32(payload[off : off+4])
			off += 4
		}
	}

	trimmed := strings.TrimSpace(query)
	if trimmed == "" || trimmed == ";" {
		session.putStatement(stmtName, &PreparedStmt{Name: stmtName, Query: trimmed})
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

	var targetTable string
	switch s := ast.(type) {
	case *parser.SelectStmt:
		targetTable = s.From
	case *parser.InsertStmt:
		targetTable = s.TableName
	case *parser.UpdateStmt:
		targetTable = s.TableName
	case *parser.DeleteStmt:
		targetTable = s.TableName
	}
	var resolvedTbl *catalog.Table
	if targetTable != "" && session.Catalog != nil {
		if t, tErr := session.Catalog.GetTable(session.Database, targetTable); tErr == nil {
			resolvedTbl = t
		}
	}

	maxParam := planner.MaxParamIndex(ast)
	paramCount := max(numParams, maxParam)
	inferredOIDs := inferParamOIDsWithTable(ast, resolvedTbl, session.Database, session.Catalog, paramCount, explicitOIDs)
	resCols := previewResultColsWithTable(trimmed, ast, resolvedTbl, session)

	prep := &PreparedStmt{
		Name:       stmtName,
		Query:      trimmed,
		AST:        ast,
		MaxParam:   maxParam,
		ParamOIDs:  inferredOIDs,
		ResultCols: resCols,
	}
	if resolvedTbl != nil && session.Catalog != nil {
		precompilePreparedTable(prep, resolvedTbl, session.Catalog.Epoch())
	}
	session.putStatement(stmtName, prep)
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

	isUnnamed := portalName == ""
	numFmt := int(binary.BigEndian.Uint16(payload[off : off+2]))
	off += 2
	var paramFmts []int16
	if numFmt > 0 {
		if isUnnamed {
			if cap(session.BindParamFmts) < numFmt {
				session.BindParamFmts = make([]int16, numFmt)
			}
			paramFmts = session.BindParamFmts[:numFmt]
		} else {
			paramFmts = make([]int16, numFmt)
		}
		for i := range numFmt {
			if off+2 > len(payload) {
				break
			}
			paramFmts[i] = int16(binary.BigEndian.Uint16(payload[off : off+2]))
			off += 2
		}
	}

	if off+2 > len(payload) {
		_ = WriteErrorResponse(w, "ERROR", "08P01", "malformed Bind param count")
		session.InPipeErr = true
		return
	}
	numVals := int(binary.BigEndian.Uint16(payload[off : off+2]))
	off += 2

	var params []any
	if numVals > 0 {
		if isUnnamed {
			if cap(session.BindParams) < numVals {
				session.BindParams = make([]any, numVals)
			}
			params = session.BindParams[:numVals]
		} else {
			params = make([]any, numVals)
		}
	}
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
		if numRes > 0 {
			if isUnnamed {
				if cap(session.BindResFmts) < numRes {
					session.BindResFmts = make([]int16, numRes)
				}
				resFmts = session.BindResFmts[:numRes]
			} else {
				resFmts = make([]int16, numRes)
			}
			for i := range numRes {
				if off+2 > len(payload) {
					break
				}
				resFmts[i] = int16(binary.BigEndian.Uint16(payload[off : off+2]))
				off += 2
			}
		}
	}

	var boundAST parser.Statement
	if stmt.AST != nil {
		if numVals < stmt.MaxParam {
			var err error
			if boundAST, err = planner.BindStatementParams(stmt.AST, params); err != nil {
				_ = WriteErrorResponse(w, "ERROR", "08P01", err.Error())
				session.InPipeErr = true
				return
			}
		} else if stmt.MaxParam == 0 && len(params) == 0 {
			boundAST = stmt.AST
		}
	}

	if isUnnamed {
		if session.hasUnnamedPortal {
			session.resetPortalResources(&session.unnamedPortal)
		}
		session.unnamedPortal = Portal{
			Name:          "",
			Stmt:          stmt,
			BoundAST:      boundAST,
			Params:        params,
			ResultFormats: resFmts,
			Schema:        stmt.ResultCols,
		}
		session.hasUnnamedPortal = true
	} else {
		p := &Portal{
			Name:          portalName,
			Stmt:          stmt,
			BoundAST:      boundAST,
			Params:        params,
			ResultFormats: resFmts,
			Schema:        stmt.ResultCols,
		}
		if !session.putPortal(portalName, p) {
			_ = WriteErrorResponse(w, "ERROR", "53000", "too many open portals")
			session.InPipeErr = true
			return
		}
	}
	_ = WriteBindComplete(w)
}
