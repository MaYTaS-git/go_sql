package executor

import (
	"gosql/internal/catalog"
	"gosql/internal/sql/parser"
)

// FilterExecutor filters input rows according to a boolean WHERE predicate.
type FilterExecutor struct {
	child     Executor
	predicate parser.Expression
	rowBuf    []any
}

// NewFilterExecutor creates a new vectorized filter executor.
func NewFilterExecutor(child Executor, predicate parser.Expression) *FilterExecutor {
	return &FilterExecutor{
		child:     child,
		predicate: predicate,
		rowBuf:    make([]any, len(child.Schema())),
	}
}

func (f *FilterExecutor) Init() error {
	return f.child.Init()
}

func (f *FilterExecutor) Schema() []catalog.Column {
	return f.child.Schema()
}

func (f *FilterExecutor) Next() (*BatchChunk, error) {
	for {
		chunk, err := f.child.Next()
		if err != nil || chunk == nil {
			return nil, err
		}

		if f.predicate == nil {
			return chunk, nil
		}

		schema := f.child.Schema()
		selCount := 0

		// Evaluate predicate across the chunk
		for i := 0; i < chunk.Length; i++ {
			chunk.GetRow(i, f.rowBuf)
			res, err := EvalRow(f.predicate, schema, f.rowBuf)
			if err != nil {
				return nil, err
			}
			b, ok := toBool(res)
			if ok && b {
				chunk.SelVector[selCount] = uint16(i)
				selCount++
			}
		}

		if selCount == 0 {
			// No rows matched in this chunk, read next chunk
			continue
		}

		chunk.Length = selCount
		chunk.HasSel = true
		return chunk, nil
	}
}

func (f *FilterExecutor) Close() error {
	return f.child.Close()
}
