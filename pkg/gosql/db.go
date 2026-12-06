package gosql

import (
	"context"
	"fmt"
	"strings"

	"gosql/internal/catalog"
	"gosql/internal/config"
	"gosql/internal/pgwire"
	"gosql/internal/sql/executor"
	"gosql/internal/sql/parser"
	"gosql/internal/sql/planner"
	"gosql/internal/storage"
)

// Options configures an embedded in-process GoSQL DB instance.
type Options struct {
	InMemory         bool
	CacheSizeMB      int
	MaxOpenFiles     int
	SyncWAL          bool
	WALGroupCommitUs int
}

// DefaultOptions returns recommended embedded database defaults.
func DefaultOptions() Options {
	return Options{
		CacheSizeMB:      256,
		MaxOpenFiles:     500,
		SyncWAL:          false,
		WALGroupCommitUs: 200,
	}
}

// DB provides a zero-TCP embedded Go SQL handle backed directly by GoSQL storage, planner, and vectorized execution.
type DB struct {
	engine *storage.Engine
	cat    *catalog.Catalog
	clock  *storage.Clock
}

// Open opens or creates a persistent GoSQL database at dataDir without starting a network listener.
func Open(dataDir string, opts Options) (*DB, error) {
	if opts.CacheSizeMB <= 0 {
		opts.CacheSizeMB = 256
	}
	if opts.MaxOpenFiles <= 0 {
		opts.MaxOpenFiles = 500
	}
	var eng *storage.Engine
	var err error
	if opts.InMemory || dataDir == ":memory:" || dataDir == "" {
		eng, err = storage.OpenMemEngine(opts.CacheSizeMB)
	} else {
		eng, err = storage.OpenEngine(dataDir, opts.CacheSizeMB, opts.MaxOpenFiles, opts.SyncWAL)
	}
	if err != nil {
		return nil, err
	}
	eng.SetGroupCommitUs(opts.WALGroupCommitUs)
	cat := catalog.NewCatalog()
	if !opts.InMemory && dataDir != ":memory:" && dataDir != "" {
		_ = cat.LoadFromStorage(eng)
		pgwire.SyncCatalogSequences(cat, eng)
	}
	return &DB{
		engine: eng,
		cat:    cat,
		clock:  storage.NewClockFromEngine(eng),
	}, nil
}

// OpenInMemory opens a fast pure in-memory embedded GoSQL instance.
func OpenInMemory() (*DB, error) {
	opts := DefaultOptions()
	opts.InMemory = true
	return Open(":memory:", opts)
}

// Close flushes and shuts down the embedded storage engine idempotently.
func (db *DB) Close() error {
	if db.engine != nil {
		eng := db.engine
		db.engine = nil
		if !eng.IsInMemory() {
			_ = db.cat.SaveToStorage(eng)
		}
		executor.GlobalColumnCache.PersistEngineSnapshots(eng)
		executor.GlobalHNSW.PersistEngineIndexes(eng)
		return eng.Close()
	}
	return nil
}

// Exec executes DDL or DML SQL statements directly in-process, returning affected row count when available.
func (db *DB) Exec(ctx context.Context, query string, args ...any) (int64, error) {
	_ = ctx
	stmt, err := db.parseCached(query)
	if err != nil {
		return 0, err
	}
	if ts, isTxn := stmt.(*parser.TxnStmt); isTxn {
		return 0, fmt.Errorf("explicit transaction statement %q requires DB.Begin()", strings.ToUpper(ts.Action))
	}
	if len(args) > 0 {
		if affected, ok, err := db.tryFastExec(stmt, args); ok {
			return affected, err
		}
		stmt, err = planner.BindStatementParams(stmt, args)
		if err != nil {
			return 0, err
		}
	} else if affected, ok, err := db.tryFastExec(stmt, nil); ok {
		return affected, err
	}

	sess := &pgwire.Session{
		User:     "postgres",
		Database: "postgres",
		Catalog:  db.cat,
		Engine:   db.engine,
		Clock:    db.clock,
		Config:   config.DefaultConfig(),
	}
	var discard discardWriter
	if err := pgwire.ExecuteBoundStmt(&discard, stmt, sess); err != nil {
		return 0, err
	}
	return discard.lastCount, nil
}

// Query executes a SQL SELECT statement directly in-process without TCP or wire encoding overhead.
func (db *DB) Query(ctx context.Context, query string, args ...any) (*Rows, error) {
	_ = ctx
	stmt, err := db.parseCached(query)
	if err != nil {
		return nil, err
	}
	sel, ok := stmt.(*parser.SelectStmt)
	if !ok {
		return nil, fmt.Errorf("Query requires a SELECT statement")
	}

	if r, ok, err := db.tryPointQuery(sel, args); ok {
		return r, err
	}
	if len(args) > 0 {
		bound, err := planner.BindStatementParams(sel, args)
		if err != nil {
			return nil, err
		}
		sel = bound.(*parser.SelectStmt)
	}

	txn := storage.NewTxn(db.engine, db.clock, true)
	plan, err := planner.NewPlanner(db.cat, db.engine).BuildPhysicalPlan(sel, "postgres", txn)
	if err != nil {
		_ = txn.Rollback()
		return nil, err
	}
	if err := plan.Init(); err != nil {
		_ = plan.Close()
		_ = txn.Rollback()
		return nil, err
	}
	cols := plan.Schema()
	return &Rows{
		plan:    plan,
		txn:     txn,
		cols:    cols,
		rowBuf:  make([]any, len(cols)),
		rowIdx:  -1,
	}, nil
}

func (db *DB) parseCached(query string) (parser.Statement, error) {
	trimmed := strings.TrimSpace(query)
	if ast, ok := planner.GlobalPlanCache.Get(trimmed); ok {
		return ast, nil
	}
	ast, err := parser.ParseSQL(trimmed)
	if err != nil {
		return nil, err
	}
	planner.GlobalPlanCache.Put(trimmed, ast)
	return ast, nil
}
