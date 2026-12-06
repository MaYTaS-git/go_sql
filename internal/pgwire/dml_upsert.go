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

// HandleDelete executes DELETE statements with single-PK fast path, index cleanup, and RETURNING.
func HandleDelete(w io.Writer, stmt *parser.DeleteStmt, formats []int16, sendDesc bool, session *Session) error {
	tbl, err := session.Catalog.GetTable(session.Database, stmt.TableName)
	if err != nil {
		_ = WriteErrorResponse(w, "ERROR", "42P01", err.Error())
		return err
	}
	if handled, err := tryFastPointDelete(w, stmt, tbl, session); handled {
		return err
	}
	txn, isImplicit := session.GetOrStartTxn(false)
	rollbackIfImp := func() {
		if isImplicit {
			_ = txn.Rollback()
		}
	}

	slotToOut := tbl.GetSlotToOut()
	targets, err := collectMatchingRows(tbl, stmt.Where, slotToOut, txn, session.Engine)
	if err != nil {
		rollbackIfImp()
		_ = WriteErrorResponse(w, "ERROR", mapRuntimeErrCode(err), err.Error())
		return err
	}

	var returningRows [][]any
	for _, t := range targets {
		for _, idx := range tbl.Indexes {
			if idxB, ok := encodeIndexBytes(tbl, idx, t.vals); ok {
				_ = txn.DeleteIndexEntry(tbl.ID, idx.ID, idxB, t.pkBytes)
			}
		}
		if err := txn.DeleteRow(tbl.ID, t.pkBytes); err != nil {
			rollbackIfImp()
			_ = WriteErrorResponse(w, "ERROR", "XX000", err.Error())
			return err
		}
		if len(stmt.Returning) > 0 {
			returningRows = append(returningRows, t.vals)
		}
	}

	if isImplicit {
		if err := txn.Commit(); err != nil {
			_ = WriteErrorResponse(w, "ERROR", mapStorageErrCode(err), err.Error())
			return err
		}
		if hasHNSWIndex(tbl) {
			for _, t := range targets {
				executor.GlobalHNSW.DeletePK(session.Engine, tbl.ID, t.pkBytes)
			}
		}
	}
	if len(stmt.Returning) > 0 {
		if err := emitReturningRows(w, tbl, returningRows, stmt.Returning, formats, sendDesc, &session.RowScratch); err != nil {
			return err
		}
	}
	return WriteCommandComplete(w, fmt.Sprintf("DELETE %d", len(targets)))
}

func returningSchema(cat *catalog.Catalog, dbName, tableName string, items []parser.SelectItem) []catalog.Column {
	if len(items) == 0 {
		return nil
	}
	tbl, err := cat.GetTable(dbName, tableName)
	if err != nil {
		return nil
	}
	return returningSchemaFromTable(tbl, items)
}

func returningSchemaFromTable(tbl *catalog.Table, items []parser.SelectItem) []catalog.Column {
	if len(items) == 0 {
		return nil
	}
	var cols []catalog.Column
	for idx, it := range items {
		if it.IsAll {
			cols = append(cols, tbl.Columns...)
			continue
		}
		if cr, ok := it.Expr.(*parser.ColumnRefExpr); ok {
			if cr.Name == "*" {
				cols = append(cols, tbl.Columns...)
				continue
			}
			if c, _, ok := tbl.GetColumn(cr.Name); ok {
				cp := *c
				if it.Alias != "" {
					cp.Name = it.Alias
				}
				cols = append(cols, cp)
				continue
			}
		}
		name := it.Alias
		if name == "" {
			name = fmt.Sprintf("col_%d", idx+1)
		}
		cols = append(cols, catalog.Column{ID: uint32(idx + 1), Name: name, Type: catalog.TypeUnknown})
	}
	return cols
}

func emitReturningRows(w io.Writer, tbl *catalog.Table, rows [][]any, items []parser.SelectItem, formats []int16, sendDesc bool, scratch *[]byte) error {
	cols := returningSchemaFromTable(tbl, items)
	if sendDesc {
		if err := WriteRowDescriptionFormats(w, cols, formats); err != nil {
			return err
		}
	}
	for _, row := range rows {
		var out []any
		for _, it := range items {
			if it.IsAll {
				out = append(out, row...)
				continue
			}
			if cr, ok := it.Expr.(*parser.ColumnRefExpr); ok && cr.Name == "*" {
				out = append(out, row...)
				continue
			}
			v, err := executor.EvalRow(it.Expr, tbl.Columns, row)
			if err != nil {
				return err
			}
			out = append(out, v)
		}
		if err := WriteDataRowFormats(w, out, cols, formats, scratch); err != nil {
			return err
		}
	}
	return nil
}

func applyUpsertUpdate(tbl *catalog.Table, pkBytes []byte, excluded []any, assigns []parser.Assignment, slotToOut []int, tx *storage.Txn, engine *storage.Engine) ([]any, error) {
	raw, found, err := tx.GetRawRow(tbl.ID, pkBytes)
	if err != nil || !found {
		return nil, fmt.Errorf("conflict target row disappeared")
	}
	oldVals := make([]any, len(tbl.Columns))
	if err := storage.DecodeRowSlotsInto(raw, slotToOut, oldVals); err != nil {
		return nil, err
	}
	newVals := make([]any, len(tbl.Columns))
	copy(newVals, oldVals)

	extSchema := make([]catalog.Column, 0, len(tbl.Columns)*2)
	extSchema = append(extSchema, tbl.Columns...)
	for _, c := range tbl.Columns {
		cp := c
		cp.TableName = "excluded"
		extSchema = append(extSchema, cp)
	}
	extRow := make([]any, 0, len(oldVals)+len(excluded))
	extRow = append(extRow, oldVals...)
	extRow = append(extRow, excluded...)

	for _, a := range assigns {
		c, idx, ok := tbl.GetColumn(a.Column)
		if !ok {
			return nil, fmt.Errorf("column %q does not exist", a.Column)
		}
		v, err := executor.EvalRow(a.Value, extSchema, extRow)
		if err != nil {
			return nil, err
		}
		v = coerceValueForColumn(v, c.Type)
		if !c.Nullable && v == nil {
			return nil, fmt.Errorf("null value in column %q violates not-null constraint", c.Name)
		}
		newVals[idx] = v
		extRow[idx] = v
	}

	for _, idx := range tbl.Indexes {
		if oldIdxB, ok := encodeIndexBytes(tbl, idx, oldVals); ok {
			_ = tx.DeleteIndexEntry(tbl.ID, idx.ID, oldIdxB, pkBytes)
		}
		if newIdxB, ok := encodeIndexBytes(tbl, idx, newVals); ok {
			if dup, _, _ := checkUniqueIndexConflict(tbl, idx, newIdxB, pkBytes, tx, engine); dup {
				return nil, fmt.Errorf("%w: unique index %q", storage.ErrDuplicateKey, idx.Name)
			}
			_ = tx.PutIndexEntry(tbl.ID, idx.ID, newIdxB, pkBytes)
		}
	}
	if err := tx.PutRawRow(tbl.ID, pkBytes, encodeRowBySlots(tbl, newVals)); err != nil {
		return nil, err
	}
	if hasHNSWIndex(tbl) {
		executor.GlobalHNSW.UpsertRow(engine, tbl.ID, pkBytes, newVals)
	}
	return newVals, nil
}

func hasHNSWIndex(tbl *catalog.Table) bool {
	for i := range tbl.Indexes {
		if tbl.Indexes[i].Method == "hnsw" {
			return true
		}
	}
	return false
}

func collectMatchingRows(tbl *catalog.Table, where parser.Expression, slotToOut []int, tx *storage.Txn, engine *storage.Engine) ([]scannedRow, error) {
	if pkBytes := planner.ExtractSinglePKBytes(tbl, where); pkBytes != nil {
		raw, found, err := tx.GetRawRow(tbl.ID, pkBytes)
		if err != nil || !found {
			return nil, err
		}
		vals := make([]any, len(tbl.Columns))
		if err := storage.DecodeRowSlotsInto(raw, slotToOut, vals); err != nil {
			return nil, err
		}
		return []scannedRow{{pkBytes: pkBytes, vals: vals}}, nil
	}

	allRows, err := scanLiveTableRows(tbl, tx, engine)
	if err != nil {
		return nil, err
	}
	if where == nil {
		return allRows, nil
	}
	var out []scannedRow
	for _, r := range allRows {
		match, err := executor.EvalRow(where, tbl.Columns, r.vals)
		if err != nil {
			return nil, err
		}
		if b, ok := match.(bool); ok && b {
			out = append(out, r)
		}
	}
	return out, nil
}
