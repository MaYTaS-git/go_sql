package pgwire

import (
	"bytes"
	"fmt"

	"gosql/internal/catalog"
	"gosql/internal/cluster"
	"gosql/internal/sql/executor"
	"gosql/internal/sql/parser"
	"gosql/internal/sql/planner"
	"gosql/internal/storage"
)

// FullShardBackend implements cluster.ShardBackend using GoSQL's complete SQL DML/DDL/HNSW/MVCC engine.
type FullShardBackend struct {
	engine  *storage.Engine
	catalog *catalog.Catalog
	clock   *storage.Clock
}

// NewFullShardBackend wraps a storage engine, catalog, and HLC clock for shard RPC execution.
func NewFullShardBackend(engine *storage.Engine, cat *catalog.Catalog, clock *storage.Clock) *FullShardBackend {
	return &FullShardBackend{engine: engine, catalog: cat, clock: clock}
}

// ExecuteSQL parses and runs any SQL statement locally using GoSQL's full execution engine.
func (b *FullShardBackend) ExecuteSQL(db, sqlStr string, readHLC uint64) (cluster.ShardResult, error) {
	if db == "" {
		db = "postgres"
	}
	stmt, err := parser.ParseSQL(sqlStr)
	if err != nil {
		return cluster.ShardResult{ErrStr: err.Error(), SQLState: "42601"}, err
	}
	if sel, ok := stmt.(*parser.SelectStmt); ok {
		return b.execSelect(db, sel, readHLC)
	}

	var capBuf bytes.Buffer
	_, isMut := stmt.(*parser.InsertStmt)
	if !isMut {
		_, isMut = stmt.(*parser.UpdateStmt)
		if !isMut {
			_, isMut = stmt.(*parser.DeleteStmt)
		}
	}
	sess := &Session{
		Database: db,
		Catalog:  b.catalog,
		Engine:   b.engine,
		Clock:    b.clock,
	}
	var explicitTx *storage.Txn
	if isMut && readHLC > 0 {
		explicitTx = storage.NewTxn(b.engine, b.clock, false)
		explicitTx.SetExplicit(true)
		explicitTx.SetReadTS(readHLC)
		sess.InTxn = true
		sess.ActiveTxn = explicitTx
	}
	execErr := executeStatement(&capBuf, stmt, nil, true, sess)
	if explicitTx != nil {
		if execErr == nil {
			if cerr := commitTxnWithSync(explicitTx, b.engine, b.catalog, db); cerr != nil {
				_ = WriteErrorResponse(&capBuf, "ERROR", mapStorageErrCode(cerr), cerr.Error())
				execErr = cerr
			}
		} else {
			_ = explicitTx.Rollback()
		}
	}
	res := parseCapturedPGFrames(capBuf.Bytes())
	if execErr != nil {
		if res.ErrStr == "" {
			res.ErrStr = execErr.Error()
		}
		if res.SQLState == "" {
			res.SQLState = mapStorageErrCode(execErr)
		}
		return res, execErr
	}
	if res.ErrStr != "" {
		return res, fmt.Errorf("SQLSTATE %s: %s", res.SQLState, res.ErrStr)
	}
	return res, nil
}

// PrepareSQL runs DML statements into an isolated explicit Txn at readHLC, validates conflicts,
// and stages durable 2PC prepare intents without committing primary or index keys yet.
func (b *FullShardBackend) PrepareSQL(txnID, db string, stmts []string, readHLC uint64) (uint64, error) {
	if db == "" {
		db = "postgres"
	}
	tx := storage.NewTxn(b.engine, b.clock, false)
	tx.SetExplicit(true)
	if readHLC > 0 {
		tx.SetReadTS(readHLC)
	}
	sess := &Session{
		Database:  db,
		Catalog:   b.catalog,
		Engine:    b.engine,
		Clock:     b.clock,
		InTxn:     true,
		ActiveTxn: tx,
	}
	var capBuf bytes.Buffer
	for _, sqlStr := range stmts {
		capBuf.Reset()
		stmt, err := parser.ParseSQL(sqlStr)
		if err != nil {
			_ = tx.Rollback()
			return 0, err
		}
		if err := executeStatement(&capBuf, stmt, nil, false, sess); err != nil {
			_ = tx.Rollback()
			res := parseCapturedPGFrames(capBuf.Bytes())
			if res.ErrStr != "" {
				code := res.SQLState
				if code == "" {
					code = "XX000"
				}
				return 0, fmt.Errorf("SQLSTATE %s: %s", code, res.ErrStr)
			}
			return 0, err
		}
	}
	rows, idxs, err := tx.ExportPreparedMutations()
	_ = tx.Rollback()
	if err != nil {
		return 0, err
	}
	return b.engine.Prepare2PC(txnID, b.clock, rows, idxs)
}

// Commit2PC atomically materializes a prepared transaction at commitHLC and clears stale HNSW graphs.
func (b *FullShardBackend) Commit2PC(txnID string, commitHLC uint64) error {
	tables, err := b.engine.Commit2PCTables(txnID, commitHLC, b.clock)
	if err == nil {
		for _, tid := range tables {
			executor.GlobalHNSW.InvalidateTable(b.engine, tid)
		}
	}
	return err
}

// Abort2PC aborts a prepared 2PC transaction intent on this shard.
func (b *FullShardBackend) Abort2PC(txnID string) error {
	return b.engine.Abort2PC(txnID)
}

// ApplyCatalogBytes replaces the shard's catalog snapshot cleanly from coordinator metadata.
func (b *FullShardBackend) ApplyCatalogBytes(data []byte) error {
	if err := b.catalog.RestoreFromBytes(data); err != nil {
		return err
	}
	SyncCatalogSequences(b.catalog, b.engine)
	return b.catalog.SaveToStorage(b.engine)
}

// GetCatalogBytes serializes this shard's canonical catalog metadata.
func (b *FullShardBackend) GetCatalogBytes() ([]byte, error) {
	return b.catalog.Serialize()
}

func (b *FullShardBackend) execSelect(db string, sel *parser.SelectStmt, readHLC uint64) (cluster.ShardResult, error) {
	tx := storage.NewTxn(b.engine, b.clock, true)
	if readHLC > 0 {
		tx.SetReadTS(readHLC)
	}
	defer tx.Rollback()
	plan, err := planner.NewPlanner(b.catalog, b.engine).BuildPhysicalPlan(sel, db, tx)
	if err != nil {
		return cluster.ShardResult{ErrStr: err.Error(), SQLState: mapPlanErrCode(err)}, err
	}
	defer plan.Close()
	if err := plan.Init(); err != nil {
		return cluster.ShardResult{ErrStr: err.Error(), SQLState: mapPlanErrCode(err)}, err
	}
	schema := plan.Schema()
	var rows [][]any
	for {
		ch, err := plan.Next()
		if err != nil {
			return cluster.ShardResult{ErrStr: err.Error(), SQLState: "XX000"}, err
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
	return cluster.ShardResult{Cols: schema, Rows: rows, Tag: fmt.Sprintf("SELECT %d", len(rows))}, nil
}
