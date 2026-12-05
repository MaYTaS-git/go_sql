package gosql

import (
	"context"
	"fmt"
	"sync"

	"gosql/internal/catalog"
	"gosql/internal/config"
	"gosql/internal/pgwire"
	"gosql/internal/sql/executor"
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
	hasPKCol   bool
	hasHNSW    bool
	pkColIdx   int
	pkColType  catalog.DataType
	slotCount  int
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

func (s *Stmt) refreshMetadata() {
	curEpoch := s.db.cat.Epoch()
	if s.tbl != nil && s.epoch == curEpoch {
		return
	}
	s.epoch = curEpoch
	s.tbl = nil
	s.isPointSel = false
	s.isFastIns = false

	switch st := s.ast.(type) {
	case *parser.SelectStmt:
		if st.From == "" || st.FromSubquery != nil || len(st.CTEs) > 0 || len(st.Joins) > 0 ||
			len(st.GroupBy) > 0 || st.Having != nil || len(st.OrderBy) > 0 || st.Union != nil ||
			sHasSelectDisqualifiers(st) || st.Where == nil {
			return
		}
		tbl, err := s.db.cat.GetTable("postgres", st.From)
		if err != nil || len(tbl.Columns) > 32 {
			return
		}
		outCols, colIdx, ok := resolveProjInto(tbl, st.Items, nil, nil)
		if !ok {
			return
		}
		s.tbl = tbl
		s.outCols = outCols
		s.colIdx = colIdx
		s.isPointSel = true
	case *parser.InsertStmt:
		if st.OnConflict != nil || len(st.Returning) > 0 || len(st.Values) != 1 {
			return
		}
		tbl, err := s.db.cat.GetTable("postgres", st.TableName)
		if err != nil || hasNonHNSWIndexes(tbl) || len(tbl.Columns) > 32 || len(tbl.PrimaryKey) != 1 {
			return
		}
		pkIdx := tbl.PKColIndex()
		if pkIdx < 0 {
			return
		}
		posLen := 0
		if len(st.Columns) > 0 {
			if len(st.Columns) != len(st.Values[0]) {
				return
			}
			for _, cname := range st.Columns {
				_, idx, found := tbl.GetColumn(cname)
				if !found {
					return
				}
				s.insPos[posLen] = idx
				posLen++
			}
		} else {
			posLen = len(tbl.Columns)
			if len(st.Values[0]) != posLen {
				return
			}
			for i := 0; i < posLen; i++ {
				s.insPos[i] = i
			}
		}
		s.tbl = tbl
		s.insPosLen = posLen
		s.hasPKCol = true
		s.hasHNSW = hasOnlyHNSWIndex(tbl)
		s.pkColIdx = pkIdx
		s.pkColType = tbl.Columns[pkIdx].Type
		s.slotCount = tbl.SlotCount()
		s.isFastIns = true
	}
}

func (s *Stmt) ensureFresh() (*catalog.Table, []catalog.Column, []int, bool, bool) {
	cur := s.db.cat.Epoch()
	s.mu.RLock()
	if s.tbl != nil && s.epoch == cur {
		tbl, cols, idx, pt, fi := s.tbl, s.outCols, s.colIdx, s.isPointSel, s.isFastIns
		s.mu.RUnlock()
		return tbl, cols, idx, pt, fi
	}
	s.mu.RUnlock()

	s.mu.Lock()
	if s.tbl == nil || s.epoch != cur {
		s.refreshMetadata()
	}
	tbl, cols, idx, pt, fi := s.tbl, s.outCols, s.colIdx, s.isPointSel, s.isFastIns
	s.mu.Unlock()
	return tbl, cols, idx, pt, fi
}

// QueryRowScan executes a prepared single-row PK lookup and scans directly into dest with zero heap allocations.
func (s *Stmt) QueryRowScan(args []any, dest ...any) (bool, error) {
	tbl, outCols, colIdx, isPoint, _ := s.ensureFresh()
	if isPoint {
		sel := s.ast.(*parser.SelectStmt)
		var pkBuf [64]byte
		pk := planner.ExtractSinglePKBytesParamsInto(pkBuf[:0], tbl, sel.Where, args)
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
	tbl, _, _, isPoint, _ := s.ensureFresh()
	sel, ok := s.ast.(*parser.SelectStmt)
	if !ok {
		return nil, fmt.Errorf("Query requires a SELECT statement")
	}
	if isPoint {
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

func (s *Stmt) execFastInsertLocked(tbl *catalog.Table, args []any) (int64, bool, error) {
	ins := s.ast.(*parser.InsertStmt)
	var vals [32]any
	row := vals[:len(tbl.Columns)]
	for i, ex := range ins.Values[0] {
		switch e := ex.(type) {
		case *parser.LiteralExpr:
			row[s.insPos[i]] = e.Value
		case *parser.ParamExpr:
			if e.Index < 1 || e.Index > len(args) {
				return 0, false, nil
			}
			row[s.insPos[i]] = args[e.Index-1]
		default:
			return 0, false, nil
		}
	}
	for i := range tbl.Columns {
		c := &tbl.Columns[i]
		if !c.Nullable && row[i] == nil && !c.IsSerial {
			return 0, false, nil
		}
		if c.IsSerial && row[i] == nil {
			row[i] = tbl.NextAutoID()
		}
	}
	var pkBuf [64]byte
	pk := encodeKeyTypedInto(pkBuf[:0], s.pkColType, row[s.pkColIdx])
	if pk == nil {
		return 0, false, nil
	}
	var slotVals [32]any
	for i, v := range row {
		sl := tbl.GetSlot(i)
		if sl >= 0 && sl < s.slotCount {
			slotVals[sl] = v
		}
	}
	var plBuf [256]byte
	payload := storage.EncodeRowPayloadInto(plBuf[:0], slotVals[:s.slotCount])
	prevSeq, newSeq, commitTS, err := s.db.engine.PutCommittedRowIfAbsentVer(tbl.ID, pk, payload, s.db.clock)
	if err != nil {
		return 0, true, err
	}
	executor.GlobalColumnCache.AppendRawRow(s.db.engine.ID(), tbl, prevSeq, newSeq, commitTS, payload)
	if s.hasHNSW {
		executor.GlobalHNSW.UpsertRow(s.db.engine, tbl.ID, pk, row)
	}
	planner.GlobalStats.AdjustRowDelta(tbl.ID, 1)
	return 1, true, nil
}
