package cluster

import (
	"errors"
	"fmt"
	"strings"

	"gosql/internal/catalog"
	"gosql/internal/sql/executor"
	"gosql/internal/sql/parser"
	"gosql/internal/sql/planner"
	"gosql/internal/storage"
)

// ShardBackend executes local shard SQL statements and manages 2PC prepare/commit/abort lifecycles.
type ShardBackend interface {
	ExecuteSQL(db, sql string, readHLC uint64) (ShardResult, error)
	PrepareSQL(txnID, db string, stmts []string, readHLC uint64) (prepHLC uint64, err error)
	Commit2PC(txnID string, commitHLC uint64) error
	Abort2PC(txnID string) error
	ApplyCatalogBytes(data []byte) error
	GetCatalogBytes() ([]byte, error)
}

// DefaultShardBackend provides a self-contained SQL+2PC executor for tests or embedded shard nodes.
type DefaultShardBackend struct {
	Engine  *storage.Engine
	Catalog *catalog.Catalog
	Clock   *storage.Clock
}

// NewDefaultShardBackend wraps engine, catalog, and clock into a ShardBackend.
func NewDefaultShardBackend(engine *storage.Engine, cat *catalog.Catalog, clock *storage.Clock) *DefaultShardBackend {
	return &DefaultShardBackend{Engine: engine, Catalog: cat, Clock: clock}
}

func classifyErrState(err error) string {
	if err != nil {
		msg := err.Error()
		if idx := strings.Index(msg, "SQLSTATE "); idx >= 0 && len(msg) >= idx+14 {
			return msg[idx+9 : idx+14]
		}
	}
	switch {
	case errors.Is(err, storage.ErrDuplicateKey):
		return "23505"
	case errors.Is(err, storage.ErrSerializationConflict):
		return "40001"
	case errors.Is(err, storage.ErrReadOnlyReplica):
		return "25006"
	default:
		return "XX000"
	}
}

// ExecuteSQL parses and runs a single SQL statement locally on this shard.
func (b *DefaultShardBackend) ExecuteSQL(db, sqlStr string, readHLC uint64) (ShardResult, error) {
	stmt, err := parser.ParseSQL(sqlStr)
	if err != nil {
		return ShardResult{ErrStr: err.Error(), SQLState: "42601"}, err
	}
	if sel, ok := stmt.(*parser.SelectStmt); ok {
		return b.execSelect(db, sel, readHLC)
	}
	tx := storage.NewTxn(b.Engine, b.Clock, false)
	if readHLC > 0 {
		tx.SetReadTS(readHLC)
	}
	tag, err := b.execMutStmt(db, stmt, tx)
	if err != nil {
		_ = tx.Rollback()
		return ShardResult{ErrStr: err.Error(), SQLState: classifyErrState(err)}, err
	}
	if err := tx.Commit(); err != nil {
		return ShardResult{ErrStr: err.Error(), SQLState: classifyErrState(err)}, err
	}
	return ShardResult{Tag: tag}, nil
}

// PrepareSQL runs DML statements into a temporary transaction, validates conflicts, and writes a 2PC prepare intent.
func (b *DefaultShardBackend) PrepareSQL(txnID, db string, stmts []string, readHLC uint64) (uint64, error) {
	tx := storage.NewTxn(b.Engine, b.Clock, false)
	tx.SetExplicit(true)
	if readHLC > 0 {
		tx.SetReadTS(readHLC)
	}
	for _, s := range stmts {
		stmt, err := parser.ParseSQL(s)
		if err != nil {
			_ = tx.Rollback()
			return 0, err
		}
		if _, err := b.execMutStmt(db, stmt, tx); err != nil {
			_ = tx.Rollback()
			return 0, err
		}
	}
	rows, idxs, err := tx.ExportPreparedMutations()
	_ = tx.Rollback()
	if err != nil {
		return 0, err
	}
	return b.Engine.Prepare2PC(txnID, b.Clock, rows, idxs)
}

// Commit2PC materializes a prepared transaction at commitHLC.
func (b *DefaultShardBackend) Commit2PC(txnID string, commitHLC uint64) error {
	tables, err := b.Engine.Commit2PCTables(txnID, commitHLC, b.Clock)
	if err == nil {
		for _, tid := range tables {
			executor.GlobalHNSW.InvalidateTable(b.Engine, tid)
		}
	}
	return err
}

// Abort2PC rolls back a prepared transaction.
func (b *DefaultShardBackend) Abort2PC(txnID string) error {
	return b.Engine.Abort2PC(txnID)
}

// ApplyCatalogBytes replaces the shard's catalog snapshot atomically and saves it to storage.
func (b *DefaultShardBackend) ApplyCatalogBytes(data []byte) error {
	if err := b.Catalog.RestoreFromBytes(data); err != nil {
		return err
	}
	return b.Catalog.SaveToStorage(b.Engine)
}

// GetCatalogBytes serializes this shard's canonical catalog metadata.
func (b *DefaultShardBackend) GetCatalogBytes() ([]byte, error) {
	return b.Catalog.Serialize()
}

func (b *DefaultShardBackend) execSelect(db string, sel *parser.SelectStmt, readHLC uint64) (ShardResult, error) {
	tx := storage.NewTxn(b.Engine, b.Clock, true)
	if readHLC > 0 {
		tx.SetReadTS(readHLC)
	}
	defer tx.Rollback()
	plan, err := planner.NewPlanner(b.Catalog, b.Engine).BuildPhysicalPlan(sel, db, tx)
	if err != nil {
		return ShardResult{ErrStr: err.Error(), SQLState: "42000"}, err
	}
	defer plan.Close()
	if err := plan.Init(); err != nil {
		return ShardResult{ErrStr: err.Error(), SQLState: "XX000"}, err
	}
	schema := plan.Schema()
	var rows [][]any
	for {
		ch, err := plan.Next()
		if err != nil {
			return ShardResult{ErrStr: err.Error(), SQLState: "XX000"}, err
		}
		if ch == nil {
			break
		}
		for i := 0; i < ch.Length; i++ {
			r := make([]any, len(schema))
			ch.GetRow(i, r)
			executor.CloneRowStrings(r)
			rows = append(rows, r)
		}
	}
	return ShardResult{Cols: schema, Rows: rows, Tag: fmt.Sprintf("SELECT %d", len(rows))}, nil
}

func (b *DefaultShardBackend) execMutStmt(db string, stmt parser.Statement, tx *storage.Txn) (string, error) {
	switch s := stmt.(type) {
	case *parser.TruncateStmt:
		tbl, err := b.Catalog.GetTable(db, s.TableName)
		if err != nil {
			return "", err
		}
		_ = b.Engine.DeleteRange(storage.EncodeTablePrefix(tbl.ID), storage.EncodeTableUpperBound(tbl.ID))
		_ = b.Engine.DeleteRange(storage.EncodeIndexTablePrefix(tbl.ID), storage.EncodeIndexTableUpperBound(tbl.ID))
		executor.GlobalHNSW.DropTable(b.Engine, tbl.ID)
		return "TRUNCATE TABLE", b.Catalog.TruncateTableMeta(db, s.TableName)
	case *parser.InsertStmt:
		tbl, err := b.Catalog.GetTable(db, s.TableName)
		if err != nil {
			return "", err
		}
		pos := make([]int, len(tbl.Columns))
		for i := range tbl.Columns {
			pos[i] = i
		}
		if len(s.Columns) > 0 {
			pos = make([]int, len(s.Columns))
			for i, name := range s.Columns {
				_, idx, ok := tbl.GetColumn(name)
				if !ok {
					return "", fmt.Errorf("column %q not found", name)
				}
				pos[i] = idx
			}
		}
		n := 0
		for _, exprs := range s.Values {
			vals := make([]any, len(tbl.Columns))
			for i, ex := range exprs {
				v, err := executor.EvalRow(ex, nil, nil)
				if err != nil {
					return "", err
				}
				vals[pos[i]] = v
			}
			pk := encodeShardKeyBytes(tbl, tbl.PrimaryKey, vals)
			if len(tbl.PrimaryKey) > 0 {
				if _, found, _ := tx.GetRawRow(tbl.ID, pk); found {
					return "", fmt.Errorf("%w: relation %q", storage.ErrDuplicateKey, tbl.Name)
				}
			}
			if err := tx.PutRow(tbl.ID, pk, reorderToSlots(tbl, vals)); err != nil {
				return "", err
			}
			n++
		}
		return fmt.Sprintf("INSERT 0 %d", n), nil
	default:
		return "", fmt.Errorf("unsupported shard statement %T in default backend", stmt)
	}
}

func reorderToSlots(tbl *catalog.Table, vals []any) []any {
	slots := make([]any, tbl.SlotCount())
	for i := range tbl.Columns {
		slots[tbl.Columns[i].Slot] = vals[i]
	}
	return slots
}

func encodeShardKeyBytes(tbl *catalog.Table, colIDs []uint32, row []any) []byte {
	var b []byte
	for _, cid := range colIDs {
		col, idx, ok := tbl.GetColumnByID(cid)
		if !ok || idx >= len(row) {
			continue
		}
		b = encodeShardVal(b, col.Type, row[idx])
	}
	return b
}

func encodeShardVal(dst []byte, dt catalog.DataType, v any) []byte {
	switch val := v.(type) {
	case int:
		return storage.EncodeInt64(dst, int64(val))
	case int64:
		return storage.EncodeInt64(dst, val)
	case float64:
		return storage.EncodeFloat64(dst, val)
	case bool:
		return storage.EncodeBool(dst, val)
	default:
		_ = dt
		return storage.EncodeString(dst, fmt.Sprint(val))
	}
}

var _ = strings.EqualFold
