package pgwire

import (
	"fmt"
	"io"
	"sync"

	"gosql/internal/catalog"
	"gosql/internal/sql/executor"
	"gosql/internal/sql/parser"
	"gosql/internal/sql/planner"
	"gosql/internal/storage"
)

type pgBatchSpan struct {
	pkOff, pkLen int
	plOff, plLen int
}

type pgBatchScratch struct {
	pkSlab []byte
	plSlab []byte
	spans  []pgBatchSpan
	rows   []storage.BatchRow
}

var pgBatchPool = sync.Pool{
	New: func() any {
		return &pgBatchScratch{
			pkSlab: make([]byte, 0, 16384),
			plSlab: make([]byte, 0, 65536),
			spans:  make([]pgBatchSpan, 0, 1024),
			rows:   make([]storage.BatchRow, 0, 1024),
		}
	},
}

func execDirectBatchInsert(w io.Writer, stmt *parser.InsertStmt, tbl *catalog.Table, pos []int, params []any, session *Session) (bool, error) {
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
	for _, valExprs := range stmt.Values {
		clear(rowVals)
		clear(spec)
		for i, expr := range valExprs {
			v, okFast, err := evalFastParamExpr(expr, nil, nil, params)
			if !okFast {
				return false, nil
			}
			if err != nil {
				_ = WriteErrorResponse(w, "ERROR", "42000", err.Error())
				return true, err
			}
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

func appendPKForRow(dst []byte, tbl *catalog.Table, vals []any) []byte {
	if len(tbl.PrimaryKey) == 0 {
		return storage.EncodeInt64(dst, tbl.NextAutoID())
	}
	for _, pkID := range tbl.PrimaryKey {
		for i, c := range tbl.Columns {
			if c.ID == pkID {
				dst = storage.EncodeKeyValue(dst, vals[i])
				break
			}
		}
	}
	return dst
}

func appendRowBySlots(dst []byte, tbl *catalog.Table, vals []any) []byte {
	slots := tbl.SlotCount()
	var stack [32]any
	var slotVals []any
	if slots <= len(stack) {
		slotVals = stack[:slots]
	} else {
		slotVals = make([]any, slots)
	}
	for i, v := range vals {
		sl := tbl.GetSlot(i)
		if sl >= 0 && sl < len(slotVals) {
			slotVals[sl] = v
		}
	}
	return storage.EncodeRowPayloadInto(dst, slotVals)
}
