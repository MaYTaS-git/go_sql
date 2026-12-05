package pgwire

import (
	"fmt"
	"io"

	"gosql/internal/catalog"
	"gosql/internal/sql/executor"
	"gosql/internal/sql/parser"
	"gosql/internal/sql/planner"
	"gosql/internal/storage"
)

func tryFastBatchInsertParams(w io.Writer, stmt *parser.InsertStmt, tbl *catalog.Table, params []any, session *Session) (bool, error) {
	if stmt.OnConflict != nil || len(stmt.Returning) > 0 || len(tbl.Indexes) > 0 || len(tbl.Columns) > 32 || len(stmt.Values) == 0 {
		return false, nil
	}
	if !session.InTxn && len(stmt.Values) == 1 {
		return false, nil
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

	// Pre-validate fast literal/param cells before opening/mutating transaction state.
	for _, valExprs := range stmt.Values {
		if len(valExprs) != posLen {
			err := fmt.Errorf("INSERT has more expressions than target columns")
			_ = WriteErrorResponse(w, "ERROR", "42601", err.Error())
			return true, err
		}
		for _, expr := range valExprs {
			switch expr.(type) {
			case *parser.LiteralExpr, *parser.ParamExpr:
			default:
				if len(params) > 0 && exprHasParam(expr) {
					return false, nil
				}
			}
		}
	}

	if !session.InTxn && len(stmt.Values) > 1 {
		return execDirectBatchInsert(w, stmt, tbl, posStack[:posLen], params, session)
	}

	txn, isImplicit := session.GetOrStartTxn(false)
	rollbackIfImp := func() {
		if isImplicit {
			_ = txn.Rollback()
		}
	}

	var seenBatchPK map[string]struct{}
	if len(stmt.Values) > 1 && len(tbl.PrimaryKey) > 0 {
		seenBatchPK = make(map[string]struct{}, len(stmt.Values))
	}

	var valsStack [32]any
	var specStack [32]bool
	var pkStack [64]byte
	rowVals := valsStack[:len(tbl.Columns)]
	spec := specStack[:len(tbl.Columns)]
	affected := 0

	for _, valExprs := range stmt.Values {
		clear(rowVals)
		clear(spec)
		for i, expr := range valExprs {
			v, okFast, err := evalFastParamExpr(expr, nil, nil, params)
			if !okFast {
				rollbackIfImp()
				return false, nil
			}
			if err != nil {
				rollbackIfImp()
				_ = WriteErrorResponse(w, "ERROR", "42000", err.Error())
				return true, err
			}
			pos := posStack[i]
			rowVals[pos] = v
			spec[pos] = true
		}

		for i := range tbl.Columns {
			c := &tbl.Columns[i]
			if (!spec[i] || rowVals[i] == nil) && c.IsSerial {
				if rowVals[i] == nil {
					rowVals[i] = tbl.NextAutoID()
				}
			} else if !spec[i] && c.DefaultValue != nil {
				rowVals[i] = resolveDefaultRuntime(c.DefaultValue)
			}
			rowVals[i] = coerceValueForColumn(rowVals[i], c.Type)
			if !c.Nullable && rowVals[i] == nil {
				rollbackIfImp()
				err := fmt.Errorf("null value in column %q of relation %q violates not-null constraint", c.Name, tbl.Name)
				_ = WriteErrorResponse(w, "ERROR", "23502", err.Error())
				return true, err
			}
		}

		pkBytes := encodePKForRowInto(pkStack[:0], tbl, rowVals)
		if len(tbl.PrimaryKey) > 0 {
			if seenBatchPK != nil {
				if _, dup := seenBatchPK[string(pkBytes)]; dup {
					rollbackIfImp()
					err := fmt.Errorf("%w: relation %q", storage.ErrDuplicateKey, tbl.Name)
					_ = WriteErrorResponse(w, "ERROR", "23505", err.Error())
					return true, err
				}
			}
			if _, found, _ := txn.GetRawRow(tbl.ID, pkBytes); found {
				rollbackIfImp()
				err := fmt.Errorf("%w: relation %q", storage.ErrDuplicateKey, tbl.Name)
				_ = WriteErrorResponse(w, "ERROR", "23505", err.Error())
				return true, err
			}
			if seenBatchPK != nil {
				seenBatchPK[string(pkBytes)] = struct{}{}
			}
		}

		session.RowScratch = encodeRowBySlotsInto(session.RowScratch[:0], tbl, rowVals)
		if err := txn.PutRawRow(tbl.ID, pkBytes, session.RowScratch); err != nil {
			rollbackIfImp()
			_ = WriteErrorResponse(w, "ERROR", "XX000", err.Error())
			return true, err
		}
		affected++
	}

	if isImplicit {
		if err := txn.Commit(); err != nil {
			_ = WriteErrorResponse(w, "ERROR", mapStorageErrCode(err), err.Error())
			return true, err
		}
	}
	planner.GlobalStats.AdjustRowDelta(tbl.ID, int64(affected))
	return true, WriteCommandComplete(w, fmt.Sprintf("INSERT 0 %d", affected))
}

func evalFastArithUpdate(expr parser.Expression, cols []catalog.Column, row []any, params []any) (any, bool, error) {
	bin, ok := expr.(*parser.BinaryOpExpr)
	if !ok || (bin.Op != "+" && bin.Op != "-") {
		return nil, false, nil
	}
	cr, okC := bin.Left.(*parser.ColumnRefExpr)
	if !okC {
		return nil, false, nil
	}
	colIdx := -1
	for i := range cols {
		if len(cols[i].Name) == len(cr.Name) && (cols[i].Name == cr.Name || equalFoldASCII(cols[i].Name, cr.Name)) {
			colIdx = i
			break
		}
	}
	if colIdx < 0 || colIdx >= len(row) || row[colIdx] == nil {
		return nil, false, nil
	}
	var rhs any
	switch r := bin.Right.(type) {
	case *parser.LiteralExpr:
		rhs = r.Value
	case *parser.ParamExpr:
		if r.Index < 1 || r.Index > len(params) {
			return nil, false, nil
		}
		rhs = params[r.Index-1]
	default:
		return nil, false, nil
	}
	if lv, okL := row[colIdx].(int64); okL {
		if rv, okR := rhs.(int64); okR {
			if bin.Op == "+" {
				return lv + rv, true, nil
			}
			return lv - rv, true, nil
		}
	}
	if lv, okL := row[colIdx].(float64); okL {
		var rv float64
		switch x := rhs.(type) {
		case float64:
			rv = x
		case int64:
			rv = float64(x)
		default:
			return nil, false, nil
		}
		if bin.Op == "+" {
			return lv + rv, true, nil
		}
		return lv - rv, true, nil
	}
	return nil, false, nil
}

func equalFoldASCII(a, b string) bool {
	if len(a) != len(b) {
		return false
	}
	for i := 0; i < len(a); i++ {
		ca, cb := a[i], b[i]
		if ca >= 'A' && ca <= 'Z' {
			ca += 'a' - 'A'
		}
		if cb >= 'A' && cb <= 'Z' {
			cb += 'a' - 'A'
		}
		if ca != cb {
			return false
		}
	}
	return true
}

var _ = executor.EvalRow
