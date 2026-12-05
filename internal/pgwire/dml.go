package pgwire

import (
	"fmt"
	"io"

	"gosql/internal/sql/executor"
	"gosql/internal/sql/parser"
	"gosql/internal/storage"
)

// HandleInsert executes INSERT statements with defaults, constraints, index maintenance, ON CONFLICT, and RETURNING.
func HandleInsert(w io.Writer, stmt *parser.InsertStmt, formats []int16, sendDesc bool, session *Session) error {
	tbl, err := session.Catalog.GetTable(session.Database, stmt.TableName)
	if err != nil {
		_ = WriteErrorResponse(w, "ERROR", "42P01", err.Error())
		return err
	}
	if handled, err := tryFastInsert(w, stmt, tbl, session); handled {
		return err
	}

	colPositions := make([]int, 0, len(tbl.Columns))
	if len(stmt.Columns) > 0 {
		for _, cName := range stmt.Columns {
			_, idx, ok := tbl.GetColumn(cName)
			if !ok {
				err := fmt.Errorf("column %q of relation %q does not exist", cName, stmt.TableName)
				_ = WriteErrorResponse(w, "ERROR", "42703", err.Error())
				return err
			}
			colPositions = append(colPositions, idx)
		}
	} else {
		for i := range tbl.Columns {
			colPositions = append(colPositions, i)
		}
	}

	txn, isImplicit := session.GetOrStartTxn(false)
	rollbackIfImp := func() {
		if isImplicit {
			_ = txn.Rollback()
		}
	}

	slotToOut := tbl.GetSlotToOut()
	seenBatchPK := make(map[string]struct{}, len(stmt.Values))
	seenBatchUnique := make(map[string]struct{})
	var returningRows [][]any
	type hnswUp struct {
		pk   []byte
		vals []any
	}
	var hnswOps []hnswUp
	trackHNSW := len(tbl.Indexes) > 0 && hasHNSWIndex(tbl)
	affectedCount := 0

	for _, valExprs := range stmt.Values {
		if len(valExprs) != len(colPositions) {
			rollbackIfImp()
			err := fmt.Errorf("INSERT has more expressions than target columns")
			_ = WriteErrorResponse(w, "ERROR", "42601", err.Error())
			return err
		}

		rowVals := make([]any, len(tbl.Columns))
		specified := make([]bool, len(tbl.Columns))
		for i, expr := range valExprs {
			v, err := executor.EvalRow(expr, nil, nil)
			if err != nil {
				rollbackIfImp()
				_ = WriteErrorResponse(w, "ERROR", "42000", err.Error())
				return err
			}
			pos := colPositions[i]
			rowVals[pos] = v
			specified[pos] = true
		}

		for i, c := range tbl.Columns {
			if (!specified[i] || rowVals[i] == nil) && c.IsSerial {
				if rowVals[i] == nil {
					rowVals[i] = tbl.NextAutoID()
				}
			} else if !specified[i] && c.DefaultValue != nil {
				rowVals[i] = resolveDefaultRuntime(c.DefaultValue)
			}
			rowVals[i] = coerceValueForColumn(rowVals[i], c.Type)
			if !c.Nullable && rowVals[i] == nil {
				rollbackIfImp()
				err := fmt.Errorf("null value in column %q of relation %q violates not-null constraint", c.Name, tbl.Name)
				_ = WriteErrorResponse(w, "ERROR", "23502", err.Error())
				return err
			}
		}

		pkBytes := encodePKForRow(tbl, rowVals)
		var conflictPK []byte
		if len(tbl.PrimaryKey) > 0 {
			if _, dup := seenBatchPK[string(pkBytes)]; dup {
				conflictPK = pkBytes
			} else if _, found, _ := txn.GetRawRow(tbl.ID, pkBytes); found {
				conflictPK = pkBytes
			}
		}

		if conflictPK == nil {
			for _, idx := range tbl.Indexes {
				if !idx.IsUnique {
					continue
				}
				idxBytes, ok := encodeIndexBytes(tbl, idx, rowVals)
				if !ok {
					continue
				}
				uKey := fmt.Sprintf("%d:%x", idx.ID, idxBytes)
				if _, dup := seenBatchUnique[uKey]; dup {
					rollbackIfImp()
					err := fmt.Errorf("%w: unique index %q", storage.ErrDuplicateKey, idx.Name)
					_ = WriteErrorResponse(w, "ERROR", "23505", err.Error())
					return err
				}
				if dup, foundPK, _ := checkUniqueIndexConflict(tbl, idx, idxBytes, pkBytes, txn, session.Engine); dup {
					conflictPK = foundPK
					break
				}
				seenBatchUnique[uKey] = struct{}{}
			}
		}

		if conflictPK != nil {
			if stmt.OnConflict == nil {
				rollbackIfImp()
				err := fmt.Errorf("%w: relation %q", storage.ErrDuplicateKey, tbl.Name)
				_ = WriteErrorResponse(w, "ERROR", "23505", err.Error())
				return err
			}
			if stmt.OnConflict.DoNothing {
				continue
			}
			updated, err := applyUpsertUpdate(tbl, conflictPK, rowVals, stmt.OnConflict.Assignments, slotToOut, txn, session.Engine)
			if err != nil {
				rollbackIfImp()
				_ = WriteErrorResponse(w, "ERROR", mapStorageErrCode(err), err.Error())
				return err
			}
			affectedCount++
			if len(stmt.Returning) > 0 {
				returningRows = append(returningRows, updated)
			}
			continue
		}

		seenBatchPK[string(pkBytes)] = struct{}{}
		payload := encodeRowBySlots(tbl, rowVals)
		if err := txn.PutRawRow(tbl.ID, pkBytes, payload); err != nil {
			rollbackIfImp()
			_ = WriteErrorResponse(w, "ERROR", "XX000", err.Error())
			return err
		}
		for _, idx := range tbl.Indexes {
			if idxBytes, ok := encodeIndexBytes(tbl, idx, rowVals); ok {
				if err := txn.PutIndexEntry(tbl.ID, idx.ID, idxBytes, pkBytes); err != nil {
					rollbackIfImp()
					_ = WriteErrorResponse(w, "ERROR", "XX000", err.Error())
					return err
				}
			}
		}
		affectedCount++
		if trackHNSW {
			hnswOps = append(hnswOps, hnswUp{pk: pkBytes, vals: rowVals})
		}
		if len(stmt.Returning) > 0 {
			returningRows = append(returningRows, rowVals)
		}
	}

	if isImplicit {
		if err := txn.Commit(); err != nil {
			_ = WriteErrorResponse(w, "ERROR", mapStorageErrCode(err), err.Error())
			return err
		}
		for _, op := range hnswOps {
			executor.GlobalHNSW.UpsertRow(session.Engine, tbl.ID, op.pk, op.vals)
		}
	}

	if len(stmt.Returning) > 0 {
		if err := emitReturningRows(w, tbl, returningRows, stmt.Returning, formats, sendDesc, &session.RowScratch); err != nil {
			return err
		}
	}
	return WriteCommandComplete(w, fmt.Sprintf("INSERT 0 %d", affectedCount))
}

// HandleUpdate executes UPDATE statements with single-PK fast path, constraint checks, secondary index updates, and RETURNING.
func HandleUpdate(w io.Writer, stmt *parser.UpdateStmt, formats []int16, sendDesc bool, session *Session) error {
	tbl, err := session.Catalog.GetTable(session.Database, stmt.TableName)
	if err != nil {
		_ = WriteErrorResponse(w, "ERROR", "42P01", err.Error())
		return err
	}
	if handled, err := tryFastPointUpdate(w, stmt, tbl, session); handled {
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
		_ = WriteErrorResponse(w, "ERROR", "XX000", err.Error())
		return err
	}

	var returningRows [][]any
	type hnswUp struct {
		pk   []byte
		vals []any
	}
	var hnswOps []hnswUp
	trackHNSW := len(tbl.Indexes) > 0 && hasHNSWIndex(tbl)
	for _, t := range targets {
		newVals := make([]any, len(t.vals))
		copy(newVals, t.vals)
		for _, a := range stmt.Assignments {
			col, idx, ok := tbl.GetColumn(a.Column)
			if !ok {
				rollbackIfImp()
				err := fmt.Errorf("column %q of relation %q does not exist", a.Column, tbl.Name)
				_ = WriteErrorResponse(w, "ERROR", "42703", err.Error())
				return err
			}
			v, err := executor.EvalRow(a.Value, tbl.Columns, t.vals)
			if err != nil {
				rollbackIfImp()
				_ = WriteErrorResponse(w, "ERROR", "42000", err.Error())
				return err
			}
			v = coerceValueForColumn(v, col.Type)
			if !col.Nullable && v == nil {
				rollbackIfImp()
				err := fmt.Errorf("null value in column %q violates not-null constraint", col.Name)
				_ = WriteErrorResponse(w, "ERROR", "23502", err.Error())
				return err
			}
			newVals[idx] = v
		}

		for _, idx := range tbl.Indexes {
			if oldB, ok := encodeIndexBytes(tbl, idx, t.vals); ok {
				_ = txn.DeleteIndexEntry(tbl.ID, idx.ID, oldB, t.pkBytes)
			}
			if newB, ok := encodeIndexBytes(tbl, idx, newVals); ok {
				if dup, _, _ := checkUniqueIndexConflict(tbl, idx, newB, t.pkBytes, txn, session.Engine); dup {
					rollbackIfImp()
					err := fmt.Errorf("%w: unique index %q", storage.ErrDuplicateKey, idx.Name)
					_ = WriteErrorResponse(w, "ERROR", "23505", err.Error())
					return err
				}
				_ = txn.PutIndexEntry(tbl.ID, idx.ID, newB, t.pkBytes)
			}
		}

		if err := txn.PutRawRow(tbl.ID, t.pkBytes, encodeRowBySlots(tbl, newVals)); err != nil {
			rollbackIfImp()
			_ = WriteErrorResponse(w, "ERROR", "XX000", err.Error())
			return err
		}
		if trackHNSW {
			hnswOps = append(hnswOps, hnswUp{pk: t.pkBytes, vals: newVals})
		}
		if len(stmt.Returning) > 0 {
			returningRows = append(returningRows, newVals)
		}
	}

	if isImplicit {
		if err := txn.Commit(); err != nil {
			_ = WriteErrorResponse(w, "ERROR", mapStorageErrCode(err), err.Error())
			return err
		}
		for _, op := range hnswOps {
			executor.GlobalHNSW.UpsertRow(session.Engine, tbl.ID, op.pk, op.vals)
		}
	}
	if len(stmt.Returning) > 0 {
		if err := emitReturningRows(w, tbl, returningRows, stmt.Returning, formats, sendDesc, &session.RowScratch); err != nil {
			return err
		}
	}
	return WriteCommandComplete(w, fmt.Sprintf("UPDATE %d", len(targets)))
}
