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
	return &ValuesExecutor{rows: rows, schema: schema}
}

func (v *ValuesExecutor) Init() error              { v.pos = 0; return nil }
func (v *ValuesExecutor) Schema() []catalog.Column { return v.schema }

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

// LimitExecutor limits the number of rows returned and accurately shifts OFFSET rows via SelVector.
type LimitExecutor struct {
	child   Executor
	limit   int64
	offset  int64
	skipped int64
	yielded int64
}

// NewLimitExecutor creates a new LimitExecutor.
func NewLimitExecutor(child Executor, limit, offset int64) *LimitExecutor {
	return &LimitExecutor{child: child, limit: limit, offset: offset}
}

func (l *LimitExecutor) Init() error {
	l.skipped = 0
	l.yielded = 0
	return l.child.Init()
}

func (l *LimitExecutor) Schema() []catalog.Column { return l.child.Schema() }

func (l *LimitExecutor) Next() (*BatchChunk, error) {
	if l.limit >= 0 && l.yielded >= l.limit {
		return nil, nil
	}
	for {
		chunk, err := l.child.Next()
		if err != nil || chunk == nil {
			return nil, err
		}

		startIdx := 0
		if l.skipped < l.offset {
			needSkip := int(l.offset - l.skipped)
			if chunk.Length <= needSkip {
				l.skipped += int64(chunk.Length)
				continue
			}
			l.skipped += int64(needSkip)
			startIdx = needSkip
		}

		remain := chunk.Length - startIdx
		if l.limit >= 0 {
			maxAllowed := int(l.limit - l.yielded)
			if remain > maxAllowed {
				remain = maxAllowed
			}
		}
		if remain <= 0 {
			return nil, nil
		}

		if startIdx > 0 {
			for i := range remain {
				if chunk.HasSel {
					chunk.SelVector[i] = chunk.SelVector[startIdx+i]
				} else {
					chunk.SelVector[i] = uint16(startIdx + i)
				}
			}
			chunk.HasSel = true
		}
		chunk.Length = remain
		l.yielded += int64(remain)
		return chunk, nil
	}
}

func (l *LimitExecutor) Close() error { return l.child.Close() }

// SortExecutor accumulates rows and produces them in sorted order (supports Top-K optimization).
type SortExecutor struct {
	child   Executor
	orderBy []parser.OrderByItem
	topK    int
	allRows [][]any
	pos     int
	chunk   *BatchChunk
	extSort *externalSortStream
}

// NewSortExecutor creates a new SortExecutor.
func NewSortExecutor(child Executor, orderBy []parser.OrderByItem) *SortExecutor {
	return &SortExecutor{child: child, orderBy: orderBy, topK: -1}
}

// NewTopKSortExecutor creates a SortExecutor that retains only topK rows when limit is known.
func NewTopKSortExecutor(child Executor, orderBy []parser.OrderByItem, topK int) *SortExecutor {
	return &SortExecutor{child: child, orderBy: orderBy, topK: topK}
}

func (s *SortExecutor) Init() error {
	if err := s.child.Init(); err != nil {
		return err
	}
	s.allRows = nil
	s.pos = 0
	if s.extSort != nil {
		s.extSort.close()
		s.extSort = nil
	}
	schema := s.child.Schema()

	if handled, err := s.initTypedOrTopK(schema); handled || err != nil {
		return err
	}

	budget := QuerySpillBudget()
	var usedBytes int64
	type rowWithKeys struct {
		row  []any
		keys []any
	}
	var items []rowWithKeys
	var ext *externalSortStream

	for {
		chunk, err := s.child.Next()
		if err != nil {
			if ext != nil {
				ext.close()
			}
			return err
		}
		if chunk == nil {
			break
		}
		for i := 0; i < chunk.Length; i++ {
			row := make([]any, len(schema))
			chunk.GetRow(i, row)
			CloneRowStrings(row)
			keys := make([]any, len(s.orderBy))
			for oi, ord := range s.orderBy {
				keys[oi], _ = EvalRow(ord.Expr, schema, row)
			}
			items = append(items, rowWithKeys{row: row, keys: keys})
			usedBytes += estimateRowMemBytes(row) + int64(len(keys)*24)
			if s.topK < 0 && usedBytes > budget {
				if ext == nil {
					if ext, err = newExternalSortStream(schema, s.orderBy); err != nil {
						return err
					}
				}
				si := make([]sortItem, len(items))
				for idx := range items {
					si[idx] = sortItem{row: items[idx].row, keys: items[idx].keys, seq: uint64(idx)}
				}
				sortGenericItems(si, s.orderBy)
				if err := ext.writeRun(si); err != nil {
					ext.close()
					return err
				}
				items, usedBytes = items[:0], 0
			}
		}
	}

	if ext != nil {
		if len(items) > 0 {
			si := make([]sortItem, len(items))
			for idx := range items {
				si[idx] = sortItem{row: items[idx].row, keys: items[idx].keys, seq: uint64(idx)}
			}
			sortGenericItems(si, s.orderBy)
			if err := ext.writeRun(si); err != nil {
				ext.close()
				return err
			}
		}
		if err := ext.finishInit(); err != nil {
			ext.close()
			return err
		}
		s.extSort = ext
		return nil
	}

	sort.SliceStable(items, func(i, j int) bool {
		for oi, ord := range s.orderBy {
			cmp := compareValues(items[i].keys[oi], items[j].keys[oi])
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

	limit := len(items)
	if s.topK >= 0 && s.topK < limit {
		limit = s.topK
	}
	s.allRows = make([][]any, limit)
	for i := range limit {
		s.allRows[i] = items[i].row
	}
	return nil
}

func (s *SortExecutor) Schema() []catalog.Column { return s.child.Schema() }

func (s *SortExecutor) Next() (*BatchChunk, error) {
	if s.extSort != nil {
		if s.chunk == nil {
			s.chunk = AllocChunk(s.child.Schema())
		}
		return s.extSort.nextChunk(s.chunk)
	}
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
	if s.extSort != nil {
		s.extSort.close()
		s.extSort = nil
	}
	if s.chunk != nil {
		FreeChunk(s.chunk)
		s.chunk = nil
	}
	return s.child.Close()
}
