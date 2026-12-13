package executor

import (
	"fmt"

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
	if f.predicate != nil {
		if m := findMissingColInExpr(f.predicate, f.child.Schema()); m != "" {
			return fmt.Errorf("column %q does not exist", m)
		}
	}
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

		if f.predicate == nil && f.vectorKernel == nil {
			return chunk, nil
		}

		// Fast-Path: Compiled vector kernel (handles both dense chunks and pre-filtered chunks via bitset)
		if f.vectorKernel != nil {
			if !chunk.HasSel {
				selCount := f.vectorKernel.EvalVector(chunk, chunk.SelVector[:])
				if selCount == 0 {
					continue
				}
				chunk.Length = selCount
				chunk.HasSel = true
				return chunk, nil
			}
			if sub, ok := f.vectorKernel.(VectorSubsetPredicate); ok {
				finalCount := sub.EvalSubset(chunk, chunk.SelVector[:chunk.Length], chunk.Length, chunk.SelVector[:])
				if finalCount == 0 {
					continue
				}
				chunk.Length = finalCount
				chunk.HasSel = true
				return chunk, nil
			}
			rawLen := chunk.RawLen
			if rawLen <= 0 {
				rawLen = chunk.Capacity
			}
			var existingBits [16]uint64
			for i := 0; i < chunk.Length; i++ {
				idx := chunk.SelVector[i]
				existingBits[idx>>6] |= 1 << (idx & 63)
			}
			origLen := chunk.Length
			chunk.Length = rawLen
			var matched [DefaultBatchSize]uint16
			candCount := f.vectorKernel.EvalVector(chunk, matched[:])
			chunk.Length = origLen
			finalCount := 0
			for i := 0; i < candCount; i++ {
				idx := matched[i]
				if existingBits[idx>>6]&(1<<(idx&63)) != 0 {
					chunk.SelVector[finalCount] = idx
					finalCount++
				}
			}
			if finalCount == 0 {
				continue
			}
			chunk.Length = finalCount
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
