package executor

import (
	"gosql/internal/catalog"
	"gosql/internal/sql/parser"
)

// FilterExecutor filters input rows according to a boolean WHERE predicate.
type FilterExecutor struct {
	child        Executor
	predicate    parser.Expression
	vectorKernel VectorPredicate
	rowBuf       []any
}

// NewFilterExecutor creates a new vectorized filter executor with fast-path compilation.
func NewFilterExecutor(child Executor, predicate parser.Expression) *FilterExecutor {
	schema := child.Schema()
	var kernel VectorPredicate
	if predicate != nil {
		kernel = CompileVectorPredicate(predicate, schema)
	}

	return &FilterExecutor{
		child:        child,
		predicate:    predicate,
		vectorKernel: kernel,
		rowBuf:       make([]any, len(schema)),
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

		// Fast-Path: Zero-alloc compiled vector kernel when child chunk is dense
		if f.vectorKernel != nil && !chunk.HasSel {
			selCount := f.vectorKernel.EvalVector(chunk, chunk.SelVector[:])
			if selCount == 0 {
				continue
			}
			chunk.Length = selCount
			chunk.HasSel = true
			return chunk, nil
		}

		// Scalar evaluator preserving pre-existing SelVector
		schema := f.child.Schema()
		selCount := 0
		var tmpSel [DefaultBatchSize]uint16

		for i := 0; i < chunk.Length; i++ {
			chunk.GetRow(i, f.rowBuf)
			res, err := EvalRow(f.predicate, schema, f.rowBuf)
			if err != nil {
				return nil, err
			}
			b, ok := toBool(res)
			if ok && b {
				if chunk.HasSel {
					tmpSel[selCount] = chunk.SelVector[i]
				} else {
					tmpSel[selCount] = uint16(i)
				}
				selCount++
			}
		}

		if selCount == 0 {
			continue
		}

		copy(chunk.SelVector[:selCount], tmpSel[:selCount])
		chunk.Length = selCount
		chunk.HasSel = true
		return chunk, nil
	}
}

func (f *FilterExecutor) Close() error {
	return f.child.Close()
}
