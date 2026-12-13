package pgwire

import (
	"encoding/binary"
	"fmt"
	"io"

	"gosql/internal/catalog"
	"gosql/internal/sql/parser"
	"gosql/internal/storage"
)

func trySpliceFastPointUpdate(w io.Writer, stmt *parser.UpdateStmt, tbl *catalog.Table, params []any, raw, pkBytes []byte, session *Session) (handled bool, spliced bool, err error) {
	nAssign := len(stmt.Assignments)
	if nAssign == 0 || nAssign > 16 || tbl.SlotCount() > 32 {
		return false, false, nil
	}
	var upVals [16]any
	for ai, a := range stmt.Assignments {
		switch ex := a.Value.(type) {
		case *parser.LiteralExpr:
			upVals[ai] = ex.Value
		case *parser.ParamExpr:
			if ex.Index < 1 || ex.Index > len(params) {
				return false, false, nil
			}
			upVals[ai] = params[ex.Index-1]
		default:
			return false, false, nil
		}
	}

	var spanStack [32][2]int
	spans, sErr := storage.FindRowSlotSpans(raw, spanStack[:0])
	if sErr != nil || len(spans) != tbl.SlotCount() {
		return false, false, nil
	}

	var slotAssign [32]int8
	for ai, a := range stmt.Assignments {
		col, idx, ok := tbl.GetColumn(a.Column)
		if !ok {
			qErr := fmt.Errorf("column %q of relation %q does not exist", a.Column, tbl.Name)
			_ = WriteErrorResponse(w, "ERROR", "42703", qErr.Error())
			return true, true, qErr
		}
		sl := tbl.GetSlot(idx)
		if sl < 0 || sl >= len(spans) {
			return false, false, nil
		}
		v := coerceValueForColumn(upVals[ai], col.Type)
		if !col.Nullable && v == nil {
			qErr := fmt.Errorf("null value in column %q violates not-null constraint", col.Name)
			_ = WriteErrorResponse(w, "ERROR", "23502", qErr.Error())
			return true, true, qErr
		}
		upVals[ai] = v
		slotAssign[sl] = int8(ai + 1)
	}

	dst := session.RowScratch[:0]
	dst = binary.BigEndian.AppendUint16(dst, uint16(len(spans)))
	for s, sp := range spans {
		if ai := slotAssign[s]; ai > 0 {
			dst = storage.AppendEncodedValue(dst, upVals[ai-1])
		} else {
			dst = append(dst, raw[sp[0]:sp[1]]...)
		}
	}
	session.RowScratch = dst
	if wErr := session.Engine.PutCommittedRow(tbl.ID, pkBytes, session.RowScratch, session.Clock); wErr != nil {
		_ = WriteErrorResponse(w, "ERROR", mapStorageErrCode(wErr), wErr.Error())
		return true, true, wErr
	}
	return true, true, WriteCommandComplete(w, "UPDATE 1")
}
