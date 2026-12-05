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

func handleRawInsert(w io.Writer, stmt *parser.InsertStmt, tbl *catalog.Table, session *Session) (bool, error) {
	if len(stmt.RawTuples) == 0 {
		return false, nil
	}
	if session.InTxn || len(tbl.Indexes) > 0 || len(tbl.Columns) > 32 || stmt.OnConflict != nil || len(stmt.Returning) > 0 {
		cp := *stmt
		cp.Values = rawTuplesToExprsPg(stmt.RawTuples)
		cp.RawTuples = nil
		return true, HandleInsert(w, &cp, nil, false, session)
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

	sc := pgBatchPool.Get().(*pgBatchScratch)
	sc.pkSlab = sc.pkSlab[:0]
	sc.plSlab = sc.plSlab[:0]
	sc.spans = sc.spans[:0]
	sc.rows = sc.rows[:0]
	defer func() {
		clear(sc.rows)
		pgBatchPool.Put(sc)
	}()

	var valsStack [32]any
	var specStack [32]bool
	rowVals := valsStack[:len(tbl.Columns)]
	spec := specStack[:len(tbl.Columns)]
	pos := posStack[:posLen]

	for _, rawRow := range stmt.RawTuples {
		if len(rawRow) != posLen {
			err := fmt.Errorf("INSERT has more expressions than target columns")
			_ = WriteErrorResponse(w, "ERROR", "42601", err.Error())
			return true, err
		}
		clear(rowVals)
		clear(spec)
		for i, v := range rawRow {
			p := pos[i]
			rowVals[p] = v
			spec[p] = true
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
				err := fmt.Errorf("null value in column %q of relation %q violates not-null constraint", c.Name, tbl.Name)
				_ = WriteErrorResponse(w, "ERROR", "23502", err.Error())
				return true, err
			}
		}
		pkStart := len(sc.pkSlab)
		sc.pkSlab = appendPKForRow(sc.pkSlab, tbl, rowVals)
		pkLen := len(sc.pkSlab) - pkStart
		plStart := len(sc.plSlab)
		sc.plSlab = appendRowBySlots(sc.plSlab, tbl, rowVals)
		plLen := len(sc.plSlab) - plStart
		sc.spans = append(sc.spans, pgBatchSpan{pkOff: pkStart, pkLen: pkLen, plOff: plStart, plLen: plLen})
	}

	for i := range sc.spans {
		sp := sc.spans[i]
		sc.rows = append(sc.rows, storage.BatchRow{
			PKBytes: sc.pkSlab[sp.pkOff : sp.pkOff+sp.pkLen],
			Payload: sc.plSlab[sp.plOff : sp.plOff+sp.plLen],
		})
	}
	checkAbsent := len(tbl.PrimaryKey) > 0
	prevSeq, newSeq, commitTS, err := session.Engine.CommitDirectBatch(tbl.ID, sc.rows, checkAbsent, session.Clock)
	if err != nil {
		_ = WriteErrorResponse(w, "ERROR", mapStorageErrCode(err), err.Error())
		return true, err
	}
	executor.GlobalColumnCache.AppendRawBatch(session.Engine.ID(), tbl, prevSeq, newSeq, commitTS, sc.rows)
	planner.GlobalStats.AdjustRowDelta(tbl.ID, int64(len(sc.rows)))
	return true, WriteCommandComplete(w, fmt.Sprintf("INSERT 0 %d", len(sc.rows)))
}

func rawTuplesToExprsPg(raw [][]any) [][]parser.Expression {
	out := make([][]parser.Expression, len(raw))
	for r, row := range raw {
		exprs := make([]parser.Expression, len(row))
		lits := make([]parser.LiteralExpr, len(row))
		for c, v := range row {
			lits[c].Value = v
			exprs[c] = &lits[c]
		}
		out[r] = exprs
	}
	return out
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
