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

// HandleCreateIndex registers a secondary index and backfills all existing rows.
func HandleCreateIndex(w io.Writer, stmt *parser.CreateIndexStmt, session *Session) error {
	tbl, err := session.Catalog.GetTable(session.Database, stmt.TableName)
	if err != nil {
		_ = WriteErrorResponse(w, "ERROR", "42P01", err.Error())
		return err
	}
	if stmt.IfNotExists {
		for _, idx := range tbl.Indexes {
			if strings.EqualFold(idx.Name, stmt.IndexName) {
				return WriteCommandComplete(w, "CREATE INDEX")
			}
		}
	}

	method := ""
	if strings.EqualFold(stmt.Using, "hnsw") {
		method = "hnsw"
	} else if stmt.Using == "" && len(stmt.Columns) == 1 {
		if c, _, ok := tbl.GetColumn(stmt.Columns[0]); ok && c.Type == catalog.TypeVector {
			method = "hnsw"
		}
	}

	idx, err := session.Catalog.CreateIndexTypedReturning(session.Database, stmt.TableName, stmt.IndexName, stmt.Columns, stmt.IsUnique, method)
	if err != nil {
		code := "42P07"
		if strings.Contains(err.Error(), "column") {
			code = "42703"
		}
		_ = WriteErrorResponse(w, "ERROR", code, err.Error())
		return err
	}

	tx := storage.NewTxn(session.Engine, session.Clock, false)
	rows, scanErr := scanLiveTableRows(tbl, tx, session.Engine)
	if scanErr != nil {
		_ = tx.Rollback()
		session.Catalog.RemoveIndexByID(session.Database, stmt.TableName, idx.ID)
		_ = WriteErrorResponse(w, "ERROR", "XX000", scanErr.Error())
		return scanErr
	}

	if method == "hnsw" {
		_ = tx.Rollback()
		pks := make([][]byte, len(rows))
		vals := make([][]any, len(rows))
		for i := range rows {
			pks[i] = rows[i].pkBytes
			vals[i] = rows[i].vals
		}
		executor.GlobalHNSW.RegisterAndBuild(session.Engine, tbl, *idx, executor.MetricCosine, pks, vals)
		_ = session.Catalog.SaveToStorage(session.Engine)
		return WriteCommandComplete(w, "CREATE INDEX")
	}

	seen := make(map[string]struct{}, len(rows))
	for _, r := range rows {
		idxBytes, ok := encodeIndexBytes(tbl, *idx, r.vals)
		if !ok {
			continue
		}
		if idx.IsUnique {
			if _, dup := seen[string(idxBytes)]; dup {
				_ = tx.Rollback()
				session.Catalog.RemoveIndexByID(session.Database, stmt.TableName, idx.ID)
				err := fmt.Errorf("%w: duplicate value in unique index %q", storage.ErrDuplicateKey, idx.Name)
				_ = WriteErrorResponse(w, "ERROR", "23505", err.Error())
				return err
			}
			seen[string(idxBytes)] = struct{}{}
		}
		if err := tx.PutIndexEntry(tbl.ID, idx.ID, idxBytes, r.pkBytes); err != nil {
			_ = tx.Rollback()
			session.Catalog.RemoveIndexByID(session.Database, stmt.TableName, idx.ID)
			_ = WriteErrorResponse(w, "ERROR", "XX000", err.Error())
			return err
		}
	}
	if err := tx.Commit(); err != nil {
		session.Catalog.RemoveIndexByID(session.Database, stmt.TableName, idx.ID)
		_ = WriteErrorResponse(w, "ERROR", mapStorageErrCode(err), err.Error())
		return err
	}

	_ = session.Catalog.SaveToStorage(session.Engine)
	return WriteCommandComplete(w, "CREATE INDEX")
}

// HandleDropIndex removes a secondary index by name from the active database.
func HandleDropIndex(w io.Writer, stmt *parser.DropIndexStmt, session *Session) error {
	tblID, idxID, method, found := session.Catalog.DropIndex(session.Database, stmt.IndexName)
	if found {
		prefix := storage.EncodeIndexPrefix(tblID, idxID, nil)
		if upper := storage.PrefixUpperBound(prefix); upper != nil {
			_ = session.Engine.DeleteRange(prefix, upper)
		}
		if method == "hnsw" {
			executor.GlobalHNSW.DropIndex(session.Engine, tblID, idxID)
		}
		_ = session.Catalog.SaveToStorage(session.Engine)
		return WriteCommandComplete(w, "DROP INDEX")
	}
	if stmt.IfExists {
		return WriteCommandComplete(w, "DROP INDEX")
	}
	err := fmt.Errorf("index %q does not exist", stmt.IndexName)
	_ = WriteErrorResponse(w, "ERROR", "42704", err.Error())
	return err
}

// HandleAlterTable modifies columns of an existing table using stable storage slots.
func HandleAlterTable(w io.Writer, stmt *parser.AlterTableStmt, session *Session) error {
	switch stmt.Action {
	case "ADD_COLUMN", "ADD COLUMN":
		dt, err := catalog.ParseDataType(stmt.Column.Type)
		if err != nil {
			_ = WriteErrorResponse(w, "ERROR", "42704", err.Error())
			return err
		}
		if err := session.Catalog.AlterTableAddColumn(session.Database, stmt.TableName, catalog.Column{
			Name:         stmt.Column.Name,
			Type:         dt,
			IsPrimaryKey: stmt.Column.IsPrimaryKey,
			IsUnique:     stmt.Column.IsUnique,
			IsSerial:     stmt.Column.IsSerial || catalog.IsSerialType(stmt.Column.Type),
			Nullable:     stmt.Column.Nullable,
			DefaultValue: evalDefaultMeta(stmt.Column.DefaultValue),
		}); err != nil {
			code := "42701"
			if strings.Contains(err.Error(), "does not exist") {
				code = "42P01"
			}
			_ = WriteErrorResponse(w, "ERROR", code, err.Error())
			return err
		}
	case "DROP_COLUMN", "DROP COLUMN":
		if err := session.Catalog.AlterTableDropColumn(session.Database, stmt.TableName, stmt.DropColumnName); err != nil {
			code := "42703"
			if strings.Contains(err.Error(), "table ") && strings.Contains(err.Error(), "does not exist") {
				code = "42P01"
			}
			_ = WriteErrorResponse(w, "ERROR", code, err.Error())
			return err
		}
	default:
		err := fmt.Errorf("unsupported ALTER TABLE action %q", stmt.Action)
		_ = WriteErrorResponse(w, "ERROR", "42601", err.Error())
		return err
	}
	_ = session.Catalog.SaveToStorage(session.Engine)
	return WriteCommandComplete(w, "ALTER TABLE")
}
