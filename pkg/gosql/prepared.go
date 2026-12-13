package gosql

import (
	"context"
	"fmt"
	"sync"

	"gosql/internal/catalog"
	"gosql/internal/config"
	"gosql/internal/pgwire"
	"gosql/internal/sql/parser"
	"gosql/internal/sql/planner"
	"gosql/internal/storage"
)

// Stmt is a pre-parsed, pre-bound GoSQL prepared statement for sub-microsecond embedded execution.
type Stmt struct {
	mu         sync.RWMutex
	db         *DB
	query      string
	ast        parser.Statement
	epoch      uint64
	tbl        *catalog.Table
	outCols    []catalog.Column
	colIdx     []int
	isPointSel bool
	isFastIns  bool
	insPos     [32]int
	insPosLen  int
	hasPKCol      bool
	hasHNSW       bool
	pkColIdx      int
	pkSlot        int
	pkColType     catalog.DataType
	slotCount     int
	fastCompile   bool
	pointCompiled bool
	isPointDel    bool
	pointPKParam  int
	pointPKLit    []byte
	slotMode      [32]uint8 // 0=null, 1=lit, 2=param, 3=serial
	slotParam     [32]int
	slotLit       [32]any
	slotNullable  [32]bool
	slotSerial    [32]bool
	argParam      [32]int
}

// Prepare compiles and caches metadata for query so repeated Exec/Query calls avoid parsing and catalog lookups.
func (db *DB) Prepare(ctx context.Context, query string) (*Stmt, error) {
	_ = ctx
	stmt, err := db.parseCached(query)
	if err != nil {
		return nil, err
	}
	s := &Stmt{
		db:    db,
		query: query,
		ast:   stmt,
	}
	s.refreshMetadata()
	return s, nil
}

// QueryRowScan executes a prepared single-row PK lookup and scans directly into dest with zero heap allocations.
func (s *Stmt) QueryRowScan(args []any, dest ...any) (bool, error) {
	var pkBuf [64]byte
	tbl, outCols, colIdx, isPoint, pk := s.ensureFreshSelect(pkBuf[:0], args)
	if isPoint {
		if pk == nil {
			sel := s.ast.(*parser.SelectStmt)
			pk = planner.ExtractSinglePKBytesParamsInto(pkBuf[:0], tbl, sel.Where, args)
		}
		if pk != nil {
			var rawBuf [128]byte
			raw, found, err := s.db.engine.GetRawRowInto(tbl.ID, pk, s.db.clock.Last(), rawBuf[:0])
			if err != nil || !found {
				return false, err
			}
			return true, scanRawPayloadToDest(raw, tbl, len(outCols), colIdx, dest)
		}
	}
	rows, err := s.Query(context.Background(), args...)
	if err != nil {
		return false, err
	}
	defer rows.Close()
	if !rows.Next() {
		return false, nil
	}
	return true, rows.Scan(dest...)
}

// Query executes the prepared SELECT statement.
func (s *Stmt) Query(ctx context.Context, args ...any) (*Rows, error) {
	_ = ctx
	sel, ok := s.ast.(*parser.SelectStmt)
	if !ok {
		return nil, fmt.Errorf("Query requires a SELECT statement")
	}
	var pkBuf [64]byte
	tbl, outCols, colIdx, isPoint, pk := s.ensureFreshSelect(pkBuf[:0], args)
	if isPoint {
		if pk != nil {
			return s.db.execPointQueryCompiled(tbl, outCols, colIdx, sel.Items, pk)
		}
		if r, handled, err := s.db.execPointQueryTable(tbl, sel.Items, sel.Where, args); handled {
			return r, err
		}
	}
	if len(args) > 0 {
		bound, err := planner.BindStatementParams(sel, args)
		if err != nil {
			return nil, err
		}
		sel = bound.(*parser.SelectStmt)
	}
	txn := storage.NewTxn(s.db.engine, s.db.clock, true)
	plan, err := planner.NewPlanner(s.db.cat, s.db.engine).BuildPhysicalPlan(sel, "postgres", txn)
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
	return &Rows{plan: plan, txn: txn, cols: cols, rowIdx: -1}, nil
}

// Exec executes the prepared DDL or DML statement.
func (s *Stmt) Exec(ctx context.Context, args ...any) (int64, error) {
	_ = ctx
	tbl, _, _, _, fastIns := s.ensureFresh()
	if fastIns {
		s.mu.RLock()
		affected, ok, err := s.execFastInsertLocked(tbl, args)
		s.mu.RUnlock()
		if ok {
			return affected, err
		}
	}
	var delPKBuf [64]byte
	if delTbl, pk := s.ensureFreshDeletePK(delPKBuf[:0], args); delTbl != nil && pk != nil {
		deleted, dErr := s.db.engine.DeleteCommittedRowIfExists(delTbl.ID, pk, s.db.clock)
		if dErr != nil {
			return 0, dErr
		}
		if !deleted {
			return 0, nil
		}
		planner.GlobalStats.AdjustRowDelta(delTbl.ID, -1)
		return 1, nil
	}
	stmt := s.ast
	if len(args) > 0 {
		var err error
		stmt, err = planner.BindStatementParams(stmt, args)
		if err != nil {
			return 0, err
		}
	}
	sess := &pgwire.Session{
		User:     "postgres",
		Database: "postgres",
		Catalog:  s.db.cat,
		Engine:   s.db.engine,
		Clock:    s.db.clock,
		Config:   config.DefaultConfig(),
	}
	var discard discardWriter
	if err := pgwire.ExecuteBoundStmt(&discard, stmt, sess); err != nil {
		return 0, err
	}
	return discard.lastCount, nil
}

// Moved optimized execFastInsertLocked & compileFastInsert to batch_cols.go to keep files concise.
