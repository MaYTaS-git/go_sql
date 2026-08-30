package executor

import (
	"fmt"

	"gosql/internal/catalog"
	"gosql/internal/sql/parser"
)

// HashJoinExecutor performs a vectorized equi-join between two child operators.
type HashJoinExecutor struct {
	left        Executor
	right       Executor
	leftKeyExpr parser.Expression
	rightKeyExpr parser.Expression
	schema      []catalog.Column
	hashTable   map[string][][]any
	rightChunk  *BatchChunk
	rightPos    int
	outChunk    *BatchChunk
}

// NewHashJoinExecutor creates a vectorized Hash Join operator.
func NewHashJoinExecutor(left, right Executor, leftKey, rightKey parser.Expression) *HashJoinExecutor {
	var outSchema []catalog.Column
	outSchema = append(outSchema, left.Schema()...)
	outSchema = append(outSchema, right.Schema()...)

	return &HashJoinExecutor{
		left:         left,
		right:        right,
		leftKeyExpr:  leftKey,
		rightKeyExpr: rightKey,
		schema:       outSchema,
		hashTable:    make(map[string][][]any),
	}
}

func (h *HashJoinExecutor) Init() error {
	if err := h.left.Init(); err != nil {
		return err
	}
	if err := h.right.Init(); err != nil {
		return err
	}

	h.hashTable = make(map[string][][]any)
	leftSchema := h.left.Schema()
	leftRow := make([]any, len(leftSchema))

	// Build phase: materialize left relation into hash map
	for {
		chunk, err := h.left.Next()
		if err != nil {
			return err
		}
		if chunk == nil {
			break
		}
		for i := 0; i < chunk.Length; i++ {
			chunk.GetRow(i, leftRow)
			k, _ := EvalRow(h.leftKeyExpr, leftSchema, leftRow)
			keyStr := fmt.Sprintf("%v", k)
			rowCopy := make([]any, len(leftRow))
			copy(rowCopy, leftRow)
			h.hashTable[keyStr] = append(h.hashTable[keyStr], rowCopy)
		}
	}

	h.rightPos = 0
	h.rightChunk = nil
	return nil
}

func (h *HashJoinExecutor) Schema() []catalog.Column {
	return h.schema
}

func (h *HashJoinExecutor) Next() (*BatchChunk, error) {
	if h.outChunk == nil {
		h.outChunk = AllocChunk(h.schema)
	} else {
		h.outChunk.Reset()
	}

	rightSchema := h.right.Schema()
	rightRow := make([]any, len(rightSchema))

	for h.outChunk.Length < h.outChunk.Capacity {
		if h.rightChunk == nil || h.rightPos >= h.rightChunk.Length {
			var err error
			h.rightChunk, err = h.right.Next()
			if err != nil {
				return nil, err
			}
			if h.rightChunk == nil {
				break
			}
			h.rightPos = 0
		}

		h.rightChunk.GetRow(h.rightPos, rightRow)
		h.rightPos++

		k, _ := EvalRow(h.rightKeyExpr, rightSchema, rightRow)
		keyStr := fmt.Sprintf("%v", k)

		matches, found := h.hashTable[keyStr]
		if found {
			for _, leftRow := range matches {
				joined := make([]any, 0, len(leftRow)+len(rightRow))
				joined = append(joined, leftRow...)
				joined = append(joined, rightRow...)
				h.outChunk.AppendRow(joined)
				if h.outChunk.Length >= h.outChunk.Capacity {
					break
				}
			}
		}
	}

	if h.outChunk.Length == 0 {
		return nil, nil
	}
	return h.outChunk, nil
}

func (h *HashJoinExecutor) Close() error {
	if h.outChunk != nil {
		FreeChunk(h.outChunk)
		h.outChunk = nil
	}
	_ = h.left.Close()
	return h.right.Close()
}
