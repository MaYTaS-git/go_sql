package pgwire

import (
	"io"

	"gosql/internal/catalog"
	"gosql/internal/sql/executor"
	"gosql/internal/sql/parser"
	"gosql/internal/sql/planner"
	"gosql/internal/storage"
)

// RegisterReplicaHooks wires automatic catalog, sequence, stats, and HNSW invalidation
// onto an engine whenever replicated DDL or row mutations arrive from the primary node.
func RegisterReplicaHooks(engine *storage.Engine, cat *catalog.Catalog) {
	if engine == nil {
		return
	}
	engine.SetReplicaApplyHook(func(tableID uint32, isDDL bool) {
		if tableID != 0 && (cat == nil || cat.MayHaveHNSW()) {
			executor.GlobalHNSW.InvalidateTable(engine, tableID)
		}
		if !isDDL {
			return
		}
		if cat != nil {
			_ = cat.LoadFromStorage(engine)
			SyncCatalogSequences(cat, engine)
		}
		if cat == nil || cat.MayHaveHNSW() {
			executor.GlobalHNSW.InvalidateTable(engine, 0)
		}
		planner.GlobalStats.Invalidate(tableID)
	})
}

func isWriteStatement(stmt parser.Statement) bool {
	switch s := stmt.(type) {
	case *parser.InsertStmt, *parser.UpdateStmt, *parser.DeleteStmt,
		*parser.CreateTableStmt, *parser.DropTableStmt, *parser.TruncateStmt,
		*parser.CreateDatabaseStmt, *parser.DropDatabaseStmt,
		*parser.CreateIndexStmt, *parser.DropIndexStmt, *parser.AlterTableStmt:
		return true
	case *parser.CopyStmt:
		return s.FromStdin
	default:
		return false
	}
}

func rejectWriteOnReplica(w io.Writer, stmt parser.Statement, session *Session) bool {
	if session == nil || !session.Engine.IsReadOnlyReplica() || !isWriteStatement(stmt) {
		return false
	}
	_ = WriteErrorResponse(w, "ERROR", "25006", storage.ErrReadOnlyReplica.Error())
	return true
}

// commitTxnWithSync commits tx and applies incremental HNSW vector index updates once durable.
func commitTxnWithSync(tx *storage.Txn, engine *storage.Engine, cat *catalog.Catalog, db string) error {
	if tx == nil {
		return nil
	}
	var hnswTbls map[uint32]*catalog.Table
	var ops []storage.PendingRow
	if engine != nil && tx.HasPendingWrites() && cat.MayHaveHNSW() {
		hnswTbls = cat.HNSWTableMap(db)
		if len(hnswTbls) > 0 {
			ops = tx.SnapshotPendingRows(func(tid uint32) bool {
				_, ok := hnswTbls[tid]
				return ok
			})
		}
	}
	if err := tx.Commit(); err != nil {
		return err
	}
	for _, op := range ops {
		if op.IsDelete {
			executor.GlobalHNSW.DeletePK(engine, op.TableID, op.PKBytes)
			continue
		}
		tbl := hnswTbls[op.TableID]
		if tbl == nil {
			continue
		}
		vals := make([]any, len(tbl.Columns))
		if err := storage.DecodeRowSlotsInto(op.Payload, tbl.GetSlotToOut(), vals); err == nil {
			executor.GlobalHNSW.UpsertRow(engine, op.TableID, op.PKBytes, vals)
		}
	}
	return nil
}
