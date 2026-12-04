package gosql

import (
	"gosql/internal/catalog"
	"gosql/internal/sql/parser"
	"gosql/internal/sql/planner"
	"gosql/internal/storage"
)

func (db *DB) tryFastExec(stmt parser.Statement, args []any) (int64, bool, error) {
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
		if c.IsSerial && row[i] == nil {
			row[i] = tbl.NextAutoID()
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

	if err := db.engine.PutCommittedRowIfAbsent(tbl.ID, pk, payload, db.clock); err != nil {
		return 0, true, err
	}
	planner.GlobalStats.AdjustRowDelta(tbl.ID, 1)
	return 1, true, nil
}

func (db *DB) tryPointQuery(sel *parser.SelectStmt, args []any) (*Rows, bool, error) {
	if sel.From == "" || sel.FromSubquery != nil || len(sel.Joins) > 0 || len(sel.GroupBy) > 0 || sel.Where == nil {
		return nil, false, nil
	}
	tbl, err := db.cat.GetTable("postgres", sel.From)
	if err != nil || len(tbl.Columns) > 32 {
		return nil, false, nil
	}
	var pkStack [64]byte
	pk := planner.ExtractSinglePKBytesParamsInto(pkStack[:0], tbl, sel.Where, args)
	if pk == nil {
		return nil, false, nil
	}
	var rawBuf [256]byte
	raw, found, err := db.engine.GetRawRowInto(tbl.ID, pk, db.clock.Last(), rawBuf[:0])
	if err != nil {
		return nil, true, err
	}
	if !found {
		return &Rows{cols: tbl.Columns, singleDone: true}, true, nil
	}
	row := make([]any, len(tbl.Columns))
	if err := storage.DecodeRowSlotsInto(raw, tbl.GetSlotToOut(), row); err != nil {
		return nil, true, err
	}
	outCols, outVals := projectSimpleRow(tbl, sel.Items, row)
	return &Rows{
		cols:      outCols,
		singleRow: outVals,
	}, true, nil
}

var _ = (*catalog.Table)(nil)
