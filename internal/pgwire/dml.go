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

// HandleCreateTable processes CREATE TABLE statements and persists schema metadata.
func HandleCreateTable(w io.Writer, stmt *parser.CreateTableStmt, dbName string, cat *catalog.Catalog, engine *storage.Engine) error {
	var cols []catalog.Column
	var pkCols []uint32

	for i, c := range stmt.Columns {
		dt, err := catalog.ParseDataType(c.Type)
		if err != nil {
			return err
		}
		colID := uint32(i + 1)
		cols = append(cols, catalog.Column{
			ID:           colID,
			Name:         strings.ToLower(c.Name),
			Type:         dt,
			IsPrimaryKey: c.IsPrimaryKey,
			Nullable:     c.Nullable,
		})
		if c.IsPrimaryKey {
			pkCols = append(pkCols, colID)
		}
	}

	tbl := &catalog.Table{
		Name:       strings.ToLower(stmt.TableName),
		Columns:    cols,
		PrimaryKey: pkCols,
	}

	if err := cat.CreateTable(dbName, tbl); err != nil {
		if stmt.IfNotExists && strings.Contains(err.Error(), "already exists") {
			return WriteCommandComplete(w, "CREATE TABLE")
		}
		return err
	}

	if engine != nil {
		_ = cat.SaveToStorage(engine)
	}

	return WriteCommandComplete(w, "CREATE TABLE")
}

// HandleCreateIndex processes CREATE INDEX statements.
func HandleCreateIndex(w io.Writer, stmt *parser.CreateIndexStmt, dbName string, cat *catalog.Catalog, engine *storage.Engine) error {
	if err := cat.CreateIndex(dbName, stmt.TableName, stmt.IndexName, stmt.Columns, stmt.IsUnique); err != nil {
		return err
	}
	if engine != nil {
		_ = cat.SaveToStorage(engine)
	}
	return WriteCommandComplete(w, "CREATE INDEX")
}

// HandleDropIndex processes DROP INDEX statements.
func HandleDropIndex(w io.Writer, stmt *parser.DropIndexStmt, dbName string, cat *catalog.Catalog, engine *storage.Engine) error {
	// Remove index from table metadata
	tables, _ := cat.ListTables(dbName)
	for _, tName := range tables {
		tbl, err := cat.GetTable(dbName, tName)
		if err != nil {
			continue
		}
		for i, idx := range tbl.Indexes {
			if strings.EqualFold(idx.Name, stmt.IndexName) {
				tbl.Indexes = append(tbl.Indexes[:i], tbl.Indexes[i+1:]...)
				if engine != nil {
					_ = cat.SaveToStorage(engine)
				}
				return WriteCommandComplete(w, "DROP INDEX")
			}
		}
	}
	if stmt.IfExists {
		return WriteCommandComplete(w, "DROP INDEX")
	}
	return fmt.Errorf("index %q does not exist", stmt.IndexName)
}

// HandleAlterTable processes ALTER TABLE statements.
func HandleAlterTable(w io.Writer, stmt *parser.AlterTableStmt, dbName string, cat *catalog.Catalog, engine *storage.Engine) error {
	tbl, err := cat.GetTable(dbName, stmt.TableName)
	if err != nil {
		return err
	}

	if stmt.Action == "ADD_COLUMN" {
		dt, err := catalog.ParseDataType(stmt.Column.Type)
		if err != nil {
			return err
		}
		newCol := catalog.Column{
			Name:         strings.ToLower(stmt.Column.Name),
			Type:         dt,
			IsPrimaryKey: stmt.Column.IsPrimaryKey,
			Nullable:     stmt.Column.Nullable,
		}
		if err := tbl.AddColumn(newCol); err != nil {
			return err
		}
	} else if stmt.Action == "DROP_COLUMN" {
		if err := tbl.DropColumn(stmt.DropColumnName); err != nil {
			return err
		}
	}

	if engine != nil {
		_ = cat.SaveToStorage(engine)
	}
	return WriteCommandComplete(w, "ALTER TABLE")
}

// HandleDropTable processes DROP TABLE statements and updates catalog storage.
func HandleDropTable(w io.Writer, stmt *parser.DropTableStmt, dbName string, cat *catalog.Catalog, engine *storage.Engine) error {
	if err := cat.DropTable(dbName, stmt.TableName); err != nil {
		if stmt.IfExists && strings.Contains(err.Error(), "does not exist") {
			return WriteCommandComplete(w, "DROP TABLE")
		}
		return err
	}
	if engine != nil {
		_ = cat.SaveToStorage(engine)
	}
	return WriteCommandComplete(w, "DROP TABLE")
}

// HandleInsert processes INSERT statements.
func HandleInsert(w io.Writer, stmt *parser.InsertStmt, dbName string, cat *catalog.Catalog, tx *storage.Txn, isImplicitTxn bool) error {
	table, err := cat.GetTable(dbName, stmt.TableName)
	if err != nil {
		return err
	}

	dummySchema := []catalog.Column{{ID: 1, Name: "dummy", Type: catalog.TypeInt64}}
	dummyRow := []any{int64(0)}

	count := 0
	for _, rowExprs := range stmt.Values {
		rowVals := make([]any, len(table.Columns))

		for colIdx, expr := range rowExprs {
			targetColIdx := colIdx
			if len(stmt.Columns) > 0 && colIdx < len(stmt.Columns) {
				_, idx, ok := table.GetColumn(stmt.Columns[colIdx])
				if !ok {
					return fmt.Errorf("column %q does not exist in table %q", stmt.Columns[colIdx], table.Name)
				}
				targetColIdx = idx
			}

			val, err := executor.EvalRow(expr, dummySchema, dummyRow)
			if err != nil {
				return err
			}
			if targetColIdx < len(rowVals) {
				rowVals[targetColIdx] = val
			}
		}

		// Determine PK bytes
		var pkBytes []byte
		if len(table.PrimaryKey) > 0 {
			pkColIdx := int(table.PrimaryKey[0] - 1)
			if pkColIdx < len(rowVals) && rowVals[pkColIdx] != nil {
				pkBytes = encodePK(rowVals[pkColIdx])
			}
		}
		if len(pkBytes) == 0 {
			pkBytes = storage.EncodeUint64(nil, tx.ID+uint64(count))
		}

		if err := tx.PutRow(table.ID, pkBytes, rowVals); err != nil {
			return err
		}
		count++
	}

	if isImplicitTxn {
		if err := tx.Commit(); err != nil {
			return err
		}
	}

	return WriteCommandComplete(w, fmt.Sprintf("INSERT 0 %d", count))
}

// HandleUpdate processes UPDATE statements.
func HandleUpdate(w io.Writer, stmt *parser.UpdateStmt, dbName string, cat *catalog.Catalog, tx *storage.Txn, engine *storage.Engine, isImplicitTxn bool) error {
	table, err := cat.GetTable(dbName, stmt.TableName)
	if err != nil {
		return err
	}

	// Fast-path: O(1) Point Update by Primary Key
	if pkBytes := planner.ExtractSinglePKBytes(table, stmt.Where); pkBytes != nil {
		rowBuf, err := tx.GetRow(table.ID, pkBytes)
		if err != nil {
			return err
		}
		if rowBuf != nil {
			updatedRow := make([]any, len(rowBuf))
			copy(updatedRow, rowBuf)

			for _, assign := range stmt.Assignments {
				col, colIdx, ok := table.GetColumn(assign.Column)
				if !ok {
					return fmt.Errorf("column %q does not exist in table %q", assign.Column, table.Name)
				}
				newVal, err := executor.EvalRow(assign.Value, table.Columns, rowBuf)
				if err != nil {
					return err
				}
				_ = col
				updatedRow[colIdx] = newVal
			}

			if err := tx.PutRow(table.ID, pkBytes, updatedRow); err != nil {
				return err
			}
			if isImplicitTxn {
				if err := tx.Commit(); err != nil {
					return err
				}
			}
			return WriteCommandComplete(w, "UPDATE 1")
		}
		if isImplicitTxn {
			_ = tx.Commit()
		}
		return WriteCommandComplete(w, "UPDATE 0")
	}

	scan := executor.NewScanExecutor(table, tx, engine)
	var exec executor.Executor = scan
	if stmt.Where != nil {
		exec = executor.NewFilterExecutor(scan, stmt.Where)
	}

	if err := exec.Init(); err != nil {
		return err
	}
	defer exec.Close()

	count := 0
	rowBuf := make([]any, len(table.Columns))

	for {
		chunk, err := exec.Next()
		if err != nil {
			return err
		}
		if chunk == nil {
			break
		}
		for i := 0; i < chunk.Length; i++ {
			chunk.GetRow(i, rowBuf)
			updatedRow := make([]any, len(rowBuf))
			copy(updatedRow, rowBuf)

			// Apply assignments: col = expr
			for _, assign := range stmt.Assignments {
				col, colIdx, ok := table.GetColumn(assign.Column)
				if !ok {
					return fmt.Errorf("column %q does not exist in table %q", assign.Column, table.Name)
				}
				newVal, err := executor.EvalRow(assign.Value, table.Columns, rowBuf)
				if err != nil {
					return err
				}
				_ = col
				updatedRow[colIdx] = newVal
			}

			var pkBytes []byte
			if len(table.PrimaryKey) > 0 {
				pkIdx := int(table.PrimaryKey[0] - 1)
				pkBytes = encodePK(rowBuf[pkIdx])
			}
			if err := tx.PutRow(table.ID, pkBytes, updatedRow); err != nil {
				return err
			}
			count++
		}
	}

	if isImplicitTxn {
		if err := tx.Commit(); err != nil {
			return err
		}
	}

	return WriteCommandComplete(w, fmt.Sprintf("UPDATE %d", count))
}

// HandleDelete processes DELETE statements.
func HandleDelete(w io.Writer, stmt *parser.DeleteStmt, dbName string, cat *catalog.Catalog, tx *storage.Txn, engine *storage.Engine, isImplicitTxn bool) error {
	table, err := cat.GetTable(dbName, stmt.TableName)
	if err != nil {
		return err
	}

	// Fast-path: O(1) Point Delete by Primary Key
	if pkBytes := planner.ExtractSinglePKBytes(table, stmt.Where); pkBytes != nil {
		rowBuf, err := tx.GetRow(table.ID, pkBytes)
		if err != nil {
			return err
		}
		if rowBuf != nil {
			if err := tx.DeleteRow(table.ID, pkBytes); err != nil {
				return err
			}
			if isImplicitTxn {
				if err := tx.Commit(); err != nil {
					return err
				}
			}
			return WriteCommandComplete(w, "DELETE 1")
		}
		if isImplicitTxn {
			_ = tx.Commit()
		}
		return WriteCommandComplete(w, "DELETE 0")
	}

	scan := executor.NewScanExecutor(table, tx, engine)
	var exec executor.Executor = scan
	if stmt.Where != nil {
		exec = executor.NewFilterExecutor(scan, stmt.Where)
	}

	if err := exec.Init(); err != nil {
		return err
	}
	defer exec.Close()

	count := 0
	rowBuf := make([]any, len(table.Columns))

	for {
		chunk, err := exec.Next()
		if err != nil {
			return err
		}
		if chunk == nil {
			break
		}
		for i := 0; i < chunk.Length; i++ {
			chunk.GetRow(i, rowBuf)
			var pkBytes []byte
			if len(table.PrimaryKey) > 0 {
				pkIdx := int(table.PrimaryKey[0] - 1)
				pkBytes = encodePK(rowBuf[pkIdx])
			}
			if err := tx.DeleteRow(table.ID, pkBytes); err != nil {
				return err
			}
			count++
		}
	}

	if isImplicitTxn {
		if err := tx.Commit(); err != nil {
			return err
		}
	}

	return WriteCommandComplete(w, fmt.Sprintf("DELETE %d", count))
}

func encodePK(v any) []byte {
	if v == nil {
		return []byte{0}
	}
	switch val := v.(type) {
	case int:
		return storage.EncodeInt64(nil, int64(val))
	case int32:
		return storage.EncodeInt64(nil, int64(val))
	case int64:
		return storage.EncodeInt64(nil, val)
	case float64:
		return storage.EncodeFloat64(nil, val)
	case string:
		return storage.EncodeString(nil, val)
	default:
		return storage.EncodeString(nil, fmt.Sprintf("%v", val))
	}
}
