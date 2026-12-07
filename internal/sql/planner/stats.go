package planner

import (
	"fmt"
	"sync"

	"gosql/internal/catalog"
	"gosql/internal/sql/executor"
	"gosql/internal/storage"
)

// ColStat captures basic cardinality estimates for a column.
type ColStat struct {
	DistinctEst int64
	NullCount   int64
}

// TableStats holds row count and per-column selectivity statistics for cost-based planning.
type TableStats struct {
	RowCount int64
	Cols     map[string]*ColStat
}

// StatsCatalog stores runtime and ANALYZE-collected table statistics across all databases/tables.
type StatsCatalog struct {
	mu     sync.RWMutex
	tables map[uint32]*TableStats
}

// GlobalStats is the shared runtime statistics catalog used by the cost-based planner.
var GlobalStats = NewStatsCatalog()

// NewStatsCatalog creates a fresh thread-safe statistics catalog.
func NewStatsCatalog() *StatsCatalog {
	return &StatsCatalog{tables: make(map[uint32]*TableStats)}
}

// Invalidate drops cached cardinality statistics for tableID (or all tables if tableID == 0).
func (s *StatsCatalog) Invalidate(tableID uint32) {
	if s == nil {
		return
	}
	s.mu.Lock()
	if tableID == 0 {
		clear(s.tables)
	} else {
		delete(s.tables, tableID)
	}
	s.mu.Unlock()
}

// ObserveRowCount records an observed table row count (e.g. from ANALYZE or full scan).
func (s *StatsCatalog) ObserveRowCount(tableID uint32, count int64) {
	if s == nil || count < 0 {
		return
	}
	s.mu.Lock()
	ts := s.tables[tableID]
	if ts == nil {
		ts = &TableStats{Cols: make(map[string]*ColStat)}
		s.tables[tableID] = ts
	}
	ts.RowCount = count
	s.mu.Unlock()
}

// AdjustRowDelta increments or decrements estimated row count after DML writes.
func (s *StatsCatalog) AdjustRowDelta(tableID uint32, delta int64) {
	if s == nil || delta == 0 {
		return
	}
	s.mu.Lock()
	ts := s.tables[tableID]
	if ts == nil {
		ts = &TableStats{Cols: make(map[string]*ColStat)}
		s.tables[tableID] = ts
	}
	ts.RowCount += delta
	if ts.RowCount < 0 {
		ts.RowCount = 0
	}
	s.mu.Unlock()
}

// GetRowCount retrieves the known row count estimate for tableID.
func (s *StatsCatalog) GetRowCount(tableID uint32) (int64, bool) {
	if s == nil {
		return 0, false
	}
	s.mu.RLock()
	ts, ok := s.tables[tableID]
	var rc int64
	if ok {
		rc = ts.RowCount
	}
	s.mu.RUnlock()
	return rc, ok
}

// GetTableStats returns a snapshot copy of statistics for tableID.
func (s *StatsCatalog) GetTableStats(tableID uint32) (TableStats, bool) {
	if s == nil {
		return TableStats{}, false
	}
	s.mu.RLock()
	defer s.mu.RUnlock()
	ts, ok := s.tables[tableID]
	if !ok {
		return TableStats{}, false
	}
	return *ts, true
}

// EstimateSelectivity returns an estimated fraction of matching rows in [0.001, 1.0].
func (s *StatsCatalog) EstimateSelectivity(tableID uint32, colName string, isEq, isBoundedRange bool) float64 {
	s.mu.RLock()
	ts := s.tables[tableID]
	s.mu.RUnlock()
	if isEq {
		if ts != nil && ts.Cols != nil {
			if cs, ok := ts.Cols[colName]; ok && cs.DistinctEst > 0 {
				sel := 1.0 / float64(cs.DistinctEst)
				if sel < 0.0005 {
					sel = 0.0005
				}
				return sel
			}
		}
		if ts != nil && ts.RowCount > 100 {
			return 0.01
		}
		return 0.1
	}
	if isBoundedRange {
		return 0.15
	}
	return 0.35
}

// ComputeTableStats executes a live scan over table rows to refresh RowCount and NDV column estimates.
func ComputeTableStats(tbl *catalog.Table, engine *storage.Engine, txn *storage.Txn) (*TableStats, error) {
	scan := executor.NewScanExecutor(tbl, txn, engine)
	if err := scan.Init(); err != nil {
		return nil, err
	}
	defer scan.Close()

	seen := make([]map[string]struct{}, len(tbl.Columns))
	nulls := make([]int64, len(tbl.Columns))
	for i := range seen {
		seen[i] = make(map[string]struct{})
	}

	var rowCount int64
	rowBuf := make([]any, len(tbl.Columns))
	for {
		chunk, err := scan.Next()
		if err != nil {
			return nil, err
		}
		if chunk == nil {
			break
		}
		for r := 0; r < chunk.Length; r++ {
			rowCount++
			chunk.GetRow(r, rowBuf)
			for ci, v := range rowBuf {
				if v == nil {
					nulls[ci]++
					continue
				}
				if len(seen[ci]) < 65536 {
					seen[ci][fmt.Sprintf("%v", v)] = struct{}{}
				}
			}
		}
	}

	cols := make(map[string]*ColStat, len(tbl.Columns))
	for ci, col := range tbl.Columns {
		cols[col.Name] = &ColStat{
			DistinctEst: int64(len(seen[ci])),
			NullCount:   nulls[ci],
		}
	}
	st := &TableStats{RowCount: rowCount, Cols: cols}

	GlobalStats.mu.Lock()
	GlobalStats.tables[tbl.ID] = st
	GlobalStats.mu.Unlock()
	return st, nil
}
