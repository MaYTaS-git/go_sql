package pgwire

import (
	"fmt"
	"io"
	"strings"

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
			rowVals[i] = resolveInsertColVal(tbl, c, spec[i], rowVals[i])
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

func mapPlanErrCode(err error) string {
	if err == nil {
		return "42000"
	}
	msg := err.Error()
	if strings.Contains(msg, "column ") && (strings.Contains(msg, "does not exist") || strings.Contains(msg, "not found")) {
		return "42703"
	}
	if strings.Contains(msg, "does not exist") {
		return "42P01"
	}
	return "42000"
}

func mapRuntimeErrCode(err error) string {
	code := mapPlanErrCode(err)
	if code == "42000" {
		return "XX000"
	}
	return code
}

// SyncCatalogSequences advances each table's serial/auto-ID counter past the highest persisted integer PK.
func SyncCatalogSequences(cat *catalog.Catalog, engine *storage.Engine) {
	if cat == nil || engine == nil {
		return
	}
	dbs := cat.ListDatabases()
	for _, dbName := range dbs {
		tblNames, err := cat.ListTables(dbName)
		if err != nil {
			continue
		}
		for _, tn := range tblNames {
			tbl, err := cat.GetTable(dbName, tn)
			if err != nil {
				continue
			}
			needsSync := len(tbl.PrimaryKey) == 0
			if !needsSync && len(tbl.PrimaryKey) == 1 {
				if idx := tbl.PKColIndex(); idx >= 0 && tbl.Columns[idx].IsSerial {
					needsSync = true
				}
			}
			if !needsSync {
				continue
			}
			if maxID, ok := engine.MaxTableInt64PK(tbl.ID); ok && maxID > 0 {
				tbl.EnsureAutoIDAtLeast(maxID)
			}
		}
	}
}
