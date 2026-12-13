package gosql

import (
	"strings"

	"gosql/internal/catalog"
	"gosql/internal/sql/executor"
	"gosql/internal/sql/parser"
	"gosql/internal/sql/planner"
	"gosql/internal/storage"
)

func (db *DB) tryFastExec(stmt parser.Statement, args []any) (int64, bool, error) {
	if del, ok := stmt.(*parser.DeleteStmt); ok && len(del.Returning) == 0 && del.Where != nil {
		tbl, err := db.cat.GetTable("postgres", del.TableName)
		if err == nil && len(tbl.Indexes) == 0 && len(tbl.PrimaryKey) == 1 {
			var pkBuf [64]byte
			if pk := planner.ExtractSinglePKBytesParamsInto(pkBuf[:0], tbl, del.Where, args); pk != nil {
				deleted, dErr := db.engine.DeleteCommittedRowIfExists(tbl.ID, pk, db.clock)
				if dErr != nil {
					return 0, true, dErr
				}
				if !deleted {
					return 0, true, nil
				}
				planner.GlobalStats.AdjustRowDelta(tbl.ID, -1)
				return 1, true, nil
			}
		}
	}
	ins, ok := stmt.(*parser.InsertStmt)
	if !ok || ins.OnConflict != nil || len(ins.Returning) > 0 || len(ins.Values) != 1 {
		return 0, false, nil
	}
	tbl, err := db.cat.GetTable("postgres", ins.TableName)
	if err != nil || len(tbl.Indexes) > 0 || len(tbl.Columns) > 32 {
		return 0, false, nil
	}
	var posStack [32]int
	posLen := 0
	if len(ins.Columns) > 0 {
		if len(ins.Columns) != len(ins.Values[0]) {
			return 0, false, nil
		}
		for _, cname := range ins.Columns {
			_, idx, found := tbl.GetColumn(cname)
			if !found {
				return 0, false, nil
			}
			posStack[posLen] = idx
			posLen++
		}
	} else {
		posLen = len(tbl.Columns)
		if len(ins.Values[0]) != posLen {
			return 0, false, nil
		}
		for i := 0; i < posLen; i++ {
			posStack[i] = i
		}
	}
	var vals [32]any
	row := vals[:len(tbl.Columns)]
	for i, ex := range ins.Values[0] {
		switch e := ex.(type) {
		case *parser.LiteralExpr:
			row[posStack[i]] = e.Value
		case *parser.ParamExpr:
			if e.Index < 1 || e.Index > len(args) {
				return 0, false, nil
			}
			row[posStack[i]] = args[e.Index-1]
		default:
			return 0, false, nil
		}
	}
	for i := range tbl.Columns {
		c := &tbl.Columns[i]
		if !c.Nullable && row[i] == nil && !c.IsSerial {
			return 0, false, nil
		}
		if c.IsSerial {
			if row[i] == nil {
				row[i] = tbl.NextAutoID()
			} else if iv, ok := asInt64Val(row[i]); ok {
				tbl.EnsureAutoIDAtLeast(iv)
			}
		}
	}
	var pkStack [64]byte
	var pk []byte
	if len(tbl.PrimaryKey) == 1 {
		pkIdx := tbl.PKColIndex()
		if pkIdx >= 0 {
			pk = storage.EncodeKeyValue(pkStack[:0], row[pkIdx])
		}
	}
	if pk == nil {
		return 0, false, nil
	}
	var slotVals [32]any
	slots := tbl.SlotCount()
	for i, v := range row {
		sl := tbl.GetSlot(i)
		if sl >= 0 && sl < slots {
			slotVals[sl] = v
		}
	}
	var plStack [256]byte
	payload := storage.EncodeRowPayloadInto(plStack[:0], slotVals[:slots])

	prevSeq, newSeq, commitTS, err := db.engine.PutCommittedRowIfAbsentVer(tbl.ID, pk, payload, db.clock)
	if err != nil {
		return 0, true, err
	}
	executor.GlobalColumnCache.AppendRawRow(db.engine.ID(), tbl, prevSeq, newSeq, commitTS, payload)
	planner.GlobalStats.AdjustRowDelta(tbl.ID, 1)
	return 1, true, nil
}

func (db *DB) tryPointQuery(sel *parser.SelectStmt, args []any) (*Rows, bool, error) {
	if sel.From == "" || sel.FromSubquery != nil || len(sel.CTEs) > 0 || len(sel.Joins) > 0 ||
		len(sel.GroupBy) > 0 || sel.Having != nil || len(sel.OrderBy) > 0 || sel.Union != nil ||
		sHasSelectDisqualifiers(sel) || sel.Where == nil {
		return nil, false, nil
	}
	tbl, err := db.cat.GetTable("postgres", sel.From)
	if err != nil || len(tbl.Columns) > 32 {
		return nil, false, nil
	}
	return db.execPointQueryTable(tbl, sel.Items, sel.Where, args)
}

func sHasSelectDisqualifiers(sel *parser.SelectStmt) bool {
	return sel.Offset != nil || sel.Distinct || (sel.FromSchema != "" && !strings.EqualFold(sel.FromSchema, "public"))
}

func (db *DB) execPointQueryCompiled(tbl *catalog.Table, outCols []catalog.Column, colIdx []int, items []parser.SelectItem, pk []byte) (*Rows, error) {
	r := &Rows{rawTable: tbl, rawItems: items, cols: outCols, numCols: len(outCols)}
	raw, found, err := db.engine.GetRawRowInto(tbl.ID, pk, db.clock.Last(), r.rawBuf[:0])
	if err != nil {
		return nil, err
	}
	if !found {
		r.singleDone = true
		return r, nil
	}
	r.rawPayload = raw
	r.colIdx = colIdx
	r.hasRaw = true
	return r, nil
}

func (db *DB) execPointQueryTable(tbl *catalog.Table, items []parser.SelectItem, where parser.Expression, args []any) (*Rows, bool, error) {
	var pkStack [64]byte
	pk := planner.ExtractSinglePKBytesParamsInto(pkStack[:0], tbl, where, args)
	if pk == nil {
		return nil, false, nil
	}
	r := &Rows{rawTable: tbl, rawItems: items}
	var idxDst []int
	if len(items) <= len(r.colIdxBuf) {
		idxDst = r.colIdxBuf[:0]
	}
	numCols, colIdx, fastCols, ok := resolveProjIdxInto(tbl, items, idxDst)
	if !ok {
		return nil, false, nil
	}
	raw, found, err := db.engine.GetRawRowInto(tbl.ID, pk, db.clock.Last(), r.rawBuf[:0])
	if err != nil {
		return nil, true, err
	}
	r.cols = fastCols
	r.numCols = numCols
	if !found {
		r.singleDone = true
		return r, true, nil
	}
	r.rawPayload = raw
	r.colIdx = colIdx
	r.hasRaw = true
	return r, true, nil
}

var _ = (*catalog.Table)(nil)
