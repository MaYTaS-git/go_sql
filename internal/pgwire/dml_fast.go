package pgwire

import (
	"errors"
	"fmt"
	"io"

	"gosql/internal/catalog"
	"gosql/internal/sql/executor"
	"gosql/internal/sql/parser"
	"gosql/internal/sql/planner"
	"gosql/internal/storage"
)

func tryFastInsert(w io.Writer, stmt *parser.InsertStmt, tbl *catalog.Table, session *Session) (bool, error) {
	return tryFastInsertParams(w, stmt, tbl, nil, nil, false, session)
}

func tryFastInsertParams(w io.Writer, stmt *parser.InsertStmt, tbl *catalog.Table, params []any, formats []int16, sendDesc bool, session *Session) (bool, error) {
	if stmt.OnConflict != nil || len(tbl.Indexes) > 0 || len(tbl.Columns) > 32 {
		return false, nil
	}
	if (session.InTxn || len(stmt.Values) > 1) && len(stmt.Returning) == 0 {
		return tryFastBatchInsertParams(w, stmt, tbl, params, session)
	}
	if session.InTxn || len(stmt.Values) != 1 {
		return false, nil
	}

	var retColStack [32]catalog.Column
	var retIdxStack [32]int
	var retCols []catalog.Column
	var retIdx []int
	hasRet := len(stmt.Returning) > 0
	if hasRet {
		if len(stmt.Returning) > 32 {
			return false, nil
		}
		var okRet bool
		retCols, retIdx, okRet = resolveSimpleProjectionInto(tbl, stmt.Returning, retColStack[:0], retIdxStack[:0])
		if !okRet || len(retCols) > 32 {
			return false, nil
		}
	}

	var posStack [32]int
	posLen := 0
	if len(stmt.Columns) > 0 {
		if len(stmt.Columns) > len(posStack) {
			return false, nil
		}
		for _, cName := range stmt.Columns {
			_, idx, ok := tbl.GetColumn(cName)
			if !ok {
				err := fmt.Errorf("column %q of relation %q does not exist", cName, stmt.TableName)
				_ = WriteErrorResponse(w, "ERROR", "42703", err.Error())
				return true, err
			}
			posStack[posLen] = idx
			posLen++
		}
	} else {
		posLen = len(tbl.Columns)
		for i := 0; i < posLen; i++ {
			posStack[i] = i
		}
	}

	valExprs := stmt.Values[0]
	if len(valExprs) != posLen {
		err := fmt.Errorf("INSERT has more expressions than target columns")
		_ = WriteErrorResponse(w, "ERROR", "42601", err.Error())
		return true, err
	}

	var valsStack [32]any
	var specStack [32]bool
	rowVals := valsStack[:len(tbl.Columns)]
	for i, expr := range valExprs {
		v, okFast, err := evalFastParamExpr(expr, nil, nil, params)
		if !okFast {
			return false, nil
		}
		if err != nil {
			_ = WriteErrorResponse(w, "ERROR", "42000", err.Error())
			return true, err
		}
		pos := posStack[i]
		rowVals[pos] = v
		specStack[pos] = true
	}

	for i := range tbl.Columns {
		c := &tbl.Columns[i]
		if (!specStack[i] || rowVals[i] == nil) && c.IsSerial {
			if rowVals[i] == nil {
				rowVals[i] = tbl.NextAutoID()
			}
		} else if !specStack[i] && c.DefaultValue != nil {
			rowVals[i] = resolveDefaultRuntime(c.DefaultValue)
		}
		rowVals[i] = coerceValueForColumn(rowVals[i], c.Type)
		if !c.Nullable && rowVals[i] == nil {
			err := fmt.Errorf("null value in column %q of relation %q violates not-null constraint", c.Name, tbl.Name)
			_ = WriteErrorResponse(w, "ERROR", "23502", err.Error())
			return true, err
		}
	}

	var pkStack [64]byte
	pkBytes := encodePKForRowInto(pkStack[:0], tbl, rowVals)
	session.RowScratch = encodeRowBySlotsInto(session.RowScratch[:0], tbl, rowVals)

	var err error
	if len(tbl.PrimaryKey) > 0 {
		err = session.Engine.PutCommittedRowIfAbsent(tbl.ID, pkBytes, session.RowScratch, session.Clock)
	} else {
		err = session.Engine.PutCommittedRow(tbl.ID, pkBytes, session.RowScratch, session.Clock)
	}
	if err != nil {
		if errors.Is(err, storage.ErrDuplicateKey) {
			err = fmt.Errorf("%w: relation %q", storage.ErrDuplicateKey, tbl.Name)
			_ = WriteErrorResponse(w, "ERROR", "23505", err.Error())
			return true, err
		}
		_ = WriteErrorResponse(w, "ERROR", mapStorageErrCode(err), err.Error())
		return true, err
	}
	planner.GlobalStats.AdjustRowDelta(tbl.ID, 1)

	if hasRet {
		if sendDesc {
			if err := WriteRowDescriptionFormats(w, retCols, formats); err != nil {
				return true, err
			}
		}
		var retValStack [32]any
		var outVals []any
		if retIdx == nil {
			outVals = rowVals
		} else {
			outVals = retValStack[:len(retIdx)]
			for i, src := range retIdx {
				outVals[i] = rowVals[src]
			}
		}
		if err := WriteDataRowFormats(w, outVals, retCols, formats, &session.RowScratch); err != nil {
			return true, err
		}
	}
	return true, WriteCommandComplete(w, "INSERT 0 1")
}

func tryFastPointUpdate(w io.Writer, stmt *parser.UpdateStmt, tbl *catalog.Table, session *Session) (bool, error) {
	return tryFastPointUpdateParams(w, stmt, tbl, nil, session)
}

func tryFastPointUpdateParams(w io.Writer, stmt *parser.UpdateStmt, tbl *catalog.Table, params []any, session *Session) (bool, error) {
	if stmt.Where == nil || len(stmt.Returning) > 0 || session.InTxn ||
		len(tbl.Indexes) > 0 || len(tbl.Columns) > 32 || len(tbl.PrimaryKey) != 1 {
		return false, nil
	}

	var pkStack [64]byte
	pkBytes := planner.ExtractSinglePKBytesParamsInto(pkStack[:0], tbl, stmt.Where, params)
	if pkBytes == nil {
		return false, nil
	}

	raw, found, err := session.Engine.GetRawRowInto(tbl.ID, pkBytes, session.Clock.Last(), session.RowRawBuf[:0])
	if raw != nil {
		session.RowRawBuf = raw
	}
	if err != nil {
		_ = WriteErrorResponse(w, "ERROR", "XX000", err.Error())
		return true, err
	}
	if !found {
		return true, WriteCommandComplete(w, "UPDATE 0")
	}

	var oldStack [32]any
	var newStack [32]any
	oldVals := oldStack[:len(tbl.Columns)]
	newVals := newStack[:len(tbl.Columns)]
	if err := storage.DecodeRowSlotsInto(raw, tbl.GetSlotToOut(), oldVals); err != nil {
		_ = WriteErrorResponse(w, "ERROR", "XX000", err.Error())
		return true, err
	}
	copy(newVals, oldVals)

	for _, a := range stmt.Assignments {
		col, idx, ok := tbl.GetColumn(a.Column)
		if !ok {
			err := fmt.Errorf("column %q of relation %q does not exist", a.Column, tbl.Name)
			_ = WriteErrorResponse(w, "ERROR", "42703", err.Error())
			return true, err
		}
		v, okFast, err := evalFastParamExpr(a.Value, tbl.Columns, oldVals, params)
		if !okFast {
			return false, nil
		}
		if err != nil {
			_ = WriteErrorResponse(w, "ERROR", "42000", err.Error())
			return true, err
		}
		v = coerceValueForColumn(v, col.Type)
		if !col.Nullable && v == nil {
			err := fmt.Errorf("null value in column %q violates not-null constraint", col.Name)
			_ = WriteErrorResponse(w, "ERROR", "23502", err.Error())
			return true, err
		}
		newVals[idx] = v
	}

	session.RowScratch = encodeRowBySlotsInto(session.RowScratch[:0], tbl, newVals)
	if err := session.Engine.PutCommittedRow(tbl.ID, pkBytes, session.RowScratch, session.Clock); err != nil {
		_ = WriteErrorResponse(w, "ERROR", mapStorageErrCode(err), err.Error())
		return true, err
	}
	return true, WriteCommandComplete(w, "UPDATE 1")
}

func tryFastPointDelete(w io.Writer, stmt *parser.DeleteStmt, tbl *catalog.Table, session *Session) (bool, error) {
	return tryFastPointDeleteParams(w, stmt, tbl, nil, session)
}

func tryFastPointDeleteParams(w io.Writer, stmt *parser.DeleteStmt, tbl *catalog.Table, params []any, session *Session) (bool, error) {
	if stmt.Where == nil || len(stmt.Returning) > 0 || session.InTxn ||
		len(tbl.Indexes) > 0 || len(tbl.PrimaryKey) != 1 {
		return false, nil
	}

	var pkStack [64]byte
	pkBytes := planner.ExtractSinglePKBytesParamsInto(pkStack[:0], tbl, stmt.Where, params)
	if pkBytes == nil {
		return false, nil
	}

	deleted, err := session.Engine.DeleteCommittedRowIfExists(tbl.ID, pkBytes, session.Clock)
	if err != nil {
		_ = WriteErrorResponse(w, "ERROR", "XX000", err.Error())
		return true, err
	}
	if !deleted {
		return true, WriteCommandComplete(w, "DELETE 0")
	}
	planner.GlobalStats.AdjustRowDelta(tbl.ID, -1)
	return true, WriteCommandComplete(w, "DELETE 1")
}

func evalFastParamExpr(expr parser.Expression, cols []catalog.Column, row []any, params []any) (any, bool, error) {
	switch e := expr.(type) {
	case *parser.LiteralExpr:
		return e.Value, true, nil
	case *parser.ParamExpr:
		if e.Index >= 1 && e.Index <= len(params) {
			return params[e.Index-1], true, nil
		}
		return nil, false, nil
	case *parser.BinaryOpExpr:
		if v, okArith, err := evalFastArithUpdate(expr, cols, row, params); okArith {
			return v, true, err
		}
		if len(params) > 0 && exprHasParam(expr) {
			return nil, false, nil
		}
		v, err := executor.EvalRow(expr, cols, row)
		return v, true, err
	default:
		if len(params) > 0 && exprHasParam(expr) {
			return nil, false, nil
		}
		v, err := executor.EvalRow(expr, cols, row)
		return v, true, err
	}
}

func exprHasParam(expr parser.Expression) bool {
	if expr == nil {
		return false
	}
	switch e := expr.(type) {
	case *parser.ParamExpr:
		return true
	case *parser.BinaryOpExpr:
		return exprHasParam(e.Left) || exprHasParam(e.Right)
	case *parser.UnaryOpExpr:
		return exprHasParam(e.Expr)
	case *parser.CastExpr:
		return exprHasParam(e.Expr)
	case *parser.FuncCallExpr:
		for _, a := range e.Args {
			if exprHasParam(a) {
				return true
			}
		}
	}
	return false
}
