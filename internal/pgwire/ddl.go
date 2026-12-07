package pgwire

import (
	"fmt"
	"io"
	"strings"

	"gosql/internal/catalog"
	"gosql/internal/sql/executor"
	"gosql/internal/sql/parser"
	"gosql/internal/storage"
)

func handleCreateDatabase(w io.Writer, stmt *parser.CreateDatabaseStmt, session *Session) error {
	if err := session.Catalog.CreateDatabase(stmt.DatabaseName); err != nil {
		if stmt.IfNotExists {
			return WriteCommandComplete(w, "CREATE DATABASE")
		}
		_ = WriteErrorResponse(w, "ERROR", "42P04", err.Error())
		return err
	}
	_ = session.Catalog.SaveToStorage(session.Engine)
	return WriteCommandComplete(w, "CREATE DATABASE")
}

func handleDropDatabase(w io.Writer, stmt *parser.DropDatabaseStmt, session *Session) error {
	if err := session.Catalog.DropDatabase(stmt.DatabaseName); err != nil {
		if stmt.IfExists && strings.Contains(err.Error(), "does not exist") {
			return WriteCommandComplete(w, "DROP DATABASE")
		}
		_ = WriteErrorResponse(w, "ERROR", "3D000", err.Error())
		return err
	}
	_ = session.Catalog.SaveToStorage(session.Engine)
	return WriteCommandComplete(w, "DROP DATABASE")
}

// HandleTruncate deletes all rows and index entries for a table and resets its serial sequence.
func HandleTruncate(w io.Writer, stmt *parser.TruncateStmt, session *Session) error {
	tbl, err := session.Catalog.GetTable(session.Database, stmt.TableName)
	if err != nil {
		_ = WriteErrorResponse(w, "ERROR", "42P01", err.Error())
		return err
	}
	_ = session.Engine.DeleteRange(storage.EncodeTablePrefix(tbl.ID), storage.EncodeTableUpperBound(tbl.ID))
	_ = session.Engine.DeleteRange(storage.EncodeIndexTablePrefix(tbl.ID), storage.EncodeIndexTableUpperBound(tbl.ID))
	executor.GlobalHNSW.DropTable(session.Engine, tbl.ID)
	_ = session.Catalog.TruncateTableMeta(session.Database, stmt.TableName)
	_ = session.Catalog.SaveToStorage(session.Engine)
	return WriteCommandComplete(w, "TRUNCATE TABLE")
}

// HandleCreateTable handles CREATE TABLE DDL execution.
func HandleCreateTable(w io.Writer, stmt *parser.CreateTableStmt, session *Session) error {
	if stmt.IfNotExists {
		if _, err := session.Catalog.GetTable(session.Database, stmt.TableName); err == nil {
			return WriteCommandComplete(w, "CREATE TABLE")
		}
	}

	cols := make([]catalog.Column, 0, len(stmt.Columns))
	var pkColIDs []uint32
	for i, cDef := range stmt.Columns {
		dt, err := catalog.ParseDataType(cDef.Type)
		if err != nil {
			_ = WriteErrorResponse(w, "ERROR", "42704", err.Error())
			return err
		}
		colID := uint32(i + 1)
		isPK := cDef.IsPrimaryKey || containsCI(stmt.PrimaryKeys, cDef.Name)
		isSerial := cDef.IsSerial || catalog.IsSerialType(cDef.Type)
		nullable := cDef.Nullable
		if isPK {
			nullable = false
			pkColIDs = append(pkColIDs, colID)
		}
		defVal := evalDefaultMeta(cDef.DefaultValue)
		cols = append(cols, catalog.Column{
			ID:           colID,
			Slot:         i,
			Name:         cDef.Name,
			Type:         dt,
			IsPrimaryKey: isPK,
			IsUnique:     cDef.IsUnique,
			IsSerial:     isSerial,
			Nullable:     nullable,
			DefaultValue: defVal,
		})
	}

	var shardColIDs []uint32
	for _, sc := range stmt.ShardBy {
		found := false
		for _, c := range cols {
			if strings.EqualFold(c.Name, sc) {
				shardColIDs = append(shardColIDs, c.ID)
				found = true
				break
			}
		}
		if !found {
			err := fmt.Errorf("SHARD BY column %q does not exist in table %q", sc, stmt.TableName)
			_ = WriteErrorResponse(w, "ERROR", "42703", err.Error())
			return err
		}
	}

	tbl := &catalog.Table{
		Name:         stmt.TableName,
		Columns:      cols,
		PrimaryKey:   pkColIDs,
		ShardKey:     shardColIDs,
		NextColumnID: uint32(len(cols) + 1),
		NextIndexID:  1,
		NumSlots:     len(cols),
	}
	if err := session.Catalog.CreateTable(session.Database, tbl); err != nil {
		if stmt.IfNotExists {
			return WriteCommandComplete(w, "CREATE TABLE")
		}
		_ = WriteErrorResponse(w, "ERROR", "42P07", err.Error())
		return err
	}

	// Automatically back UNIQUE non-PK columns with a unique secondary index
	for _, c := range tbl.Columns {
		if c.IsUnique && !c.IsPrimaryKey {
			idxName := fmt.Sprintf("%s_%s_key", strings.ToLower(tbl.Name), strings.ToLower(c.Name))
			_, _ = session.Catalog.CreateIndexReturning(session.Database, tbl.Name, idxName, []string{c.Name}, true)
		}
	}

	_ = session.Catalog.SaveToStorage(session.Engine)
	return WriteCommandComplete(w, "CREATE TABLE")
}

// HandleDropTable handles DROP TABLE DDL execution and reclaims disk key ranges.
func HandleDropTable(w io.Writer, stmt *parser.DropTableStmt, session *Session) error {
	tbl, lookupErr := session.Catalog.GetTable(session.Database, stmt.TableName)
	if lookupErr != nil {
		if stmt.IfExists {
			return WriteCommandComplete(w, "DROP TABLE")
		}
		_ = WriteErrorResponse(w, "ERROR", "42P01", lookupErr.Error())
		return lookupErr
	}
	if err := session.Catalog.DropTable(session.Database, stmt.TableName); err != nil {
		if stmt.IfExists {
			return WriteCommandComplete(w, "DROP TABLE")
		}
		_ = WriteErrorResponse(w, "ERROR", "42P01", err.Error())
		return err
	}
	_ = session.Engine.DeleteRange(storage.EncodeTablePrefix(tbl.ID), storage.EncodeTableUpperBound(tbl.ID))
	_ = session.Engine.DeleteRange(storage.EncodeIndexTablePrefix(tbl.ID), storage.EncodeIndexTableUpperBound(tbl.ID))
	executor.GlobalHNSW.DropTable(session.Engine, tbl.ID)
	_ = session.Catalog.SaveToStorage(session.Engine)
	return WriteCommandComplete(w, "DROP TABLE")
}

func evalDefaultMeta(expr parser.Expression) any {
	if expr == nil {
		return nil
	}
	if fn, ok := expr.(*parser.FuncCallExpr); ok {
		upper := strings.ToUpper(fn.Name)
		if upper == "NOW" || upper == "CURRENT_TIMESTAMP" || upper == "STATEMENT_TIMESTAMP" || upper == "CLOCK_TIMESTAMP" {
			return "__FUNC_NOW__"
		}
	}
	v, err := executor.EvalRow(expr, nil, nil)
	if err != nil {
		return nil
	}
	return v
}

func containsCI(slice []string, target string) bool {
	for _, s := range slice {
		if strings.EqualFold(s, target) {
			return true
		}
	}
	return false
}
