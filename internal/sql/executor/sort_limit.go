package executor

import (
	"sort"

	"gosql/internal/catalog"
	"gosql/internal/sql/parser"
)

// ValuesExecutor yields a predefined set of rows as chunks.
type ValuesExecutor struct {
	rows   [][]any
	schema []catalog.Column
	pos    int
	chunk  *BatchChunk
}

// NewValuesExecutor creates an executor over in-memory row data.
func NewValuesExecutor(schema []catalog.Column, rows [][]any) *ValuesExecutor {
	return &ValuesExecutor{
		rows:   rows,
		schema: schema,
	}
}

func (v *ValuesExecutor) Init() error {
	v.pos = 0
	return nil
}

func (v *ValuesExecutor) Schema() []catalog.Column {
	return v.schema
}

func (v *ValuesExecutor) Next() (*BatchChunk, error) {
	if v.pos >= len(v.rows) {
		return nil, nil
	}

	if v.chunk == nil {
		v.chunk = AllocChunk(v.schema)
	} else {
		v.chunk.Reset()
	}

	for v.pos < len(v.rows) && v.chunk.Length < v.chunk.Capacity {
		v.chunk.AppendRow(v.rows[v.pos])
		v.pos++
	}

	if v.chunk.Length == 0 {
		return nil, nil
	}
	return v.chunk, nil
}

func (v *ValuesExecutor) Close() error {
	if v.chunk != nil {
		FreeChunk(v.chunk)
		v.chunk = nil
	}
	return nil
}

// LimitExecutor limits the number of rows returned and handles offset.
type LimitExecutor struct {
	child   Executor
	limit   int64
	offset  int64
	skipped int64
	yielded int64
}

// NewLimitExecutor creates a new LimitExecutor.
func NewLimitExecutor(child Executor, limit, offset int64) *LimitExecutor {
	return &LimitExecutor{
		child:  child,
		limit:  limit,
		offset: offset,
	}
}

func (l *LimitExecutor) Init() error {
	l.skipped = 0
	l.yielded = 0
	return l.child.Init()
}

func (l *LimitExecutor) Schema() []catalog.Column {
	return l.child.Schema()
}

func (l *LimitExecutor) Next() (*BatchChunk, error) {
	if l.limit >= 0 && l.yielded >= l.limit {
		return nil, nil
	}

	for {
		chunk, err := l.child.Next()
		if err != nil || chunk == nil {
			return nil, err
		}

		// Handle offset skipping
		if l.skipped < l.offset {
			needSkip := int(l.offset - l.skipped)
			if chunk.Length <= needSkip {
				l.skipped += int64(chunk.Length)
				continue
			}
			// Shift chunk rows by needSkip
			l.skipped += int64(needSkip)
			chunk.Length -= needSkip
		}

		// Handle limit truncation
		if l.limit >= 0 {
			remaining := int(l.limit - l.yielded)
			if chunk.Length > remaining {
				chunk.Length = remaining
			}
		}

		l.yielded += int64(chunk.Length)
		return chunk, nil
	}
}

func (l *LimitExecutor) Close() error {
	return l.child.Close()
}

// SortExecutor accumulates rows and produces them in sorted order.
type SortExecutor struct {
	child   Executor
	orderBy []parser.OrderByItem
	allRows [][]any
	pos     int
	chunk   *BatchChunk
}

// NewSortExecutor creates a new SortExecutor.
func NewSortExecutor(child Executor, orderBy []parser.OrderByItem) *SortExecutor {
	return &SortExecutor{
		child:   child,
		orderBy: orderBy,
	}
}

func (s *SortExecutor) Init() error {
	if err := s.child.Init(); err != nil {
		return err
	}
	s.allRows = nil
	s.pos = 0

	// Materialize all child rows for sorting
	schema := s.child.Schema()
	for {
		chunk, err := s.child.Next()
		if err != nil {
			return err
		}
		if chunk == nil {
			break
		}
		for i := 0; i < chunk.Length; i++ {
			row := make([]any, len(schema))
			chunk.GetRow(i, row)
			s.allRows = append(s.allRows, row)
		}
	}

	// Sort rows according to OrderBy specifications
	sort.SliceStable(s.allRows, func(i, j int) bool {
		for _, ord := range s.orderBy {
			vi, _ := EvalRow(ord.Expr, schema, s.allRows[i])
			vj, _ := EvalRow(ord.Expr, schema, s.allRows[j])
			cmp := compareValues(vi, vj)
			if cmp == 0 {
				continue
			}
			if ord.Desc {
				return cmp > 0
			}
			return cmp < 0
		}
		return false
	})

	return nil
}

func (s *SortExecutor) Schema() []catalog.Column {
	return s.child.Schema()
}

func (s *SortExecutor) Next() (*BatchChunk, error) {
	if s.pos >= len(s.allRows) {
		return nil, nil
	}

	if s.chunk == nil {
		s.chunk = AllocChunk(s.child.Schema())
	} else {
		s.chunk.Reset()
	}

	for s.pos < len(s.allRows) && s.chunk.Length < s.chunk.Capacity {
		s.chunk.AppendRow(s.allRows[s.pos])
		s.pos++
	}

	if s.chunk.Length == 0 {
		return nil, nil
	}
	return s.chunk, nil
}

func (s *SortExecutor) Close() error {
	if s.chunk != nil {
		FreeChunk(s.chunk)
		s.chunk = nil
	}
	return s.child.Close()
}
