package executor

import "gosql/internal/catalog"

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
