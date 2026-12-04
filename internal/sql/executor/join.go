package executor

import (
	"fmt"
	"strings"

	"gosql/internal/catalog"
	"gosql/internal/sql/parser"
)

// HashJoinExecutor performs a vectorized equi-join supporting INNER, LEFT, RIGHT, FULL, and CROSS joins.
type HashJoinExecutor struct {
	left         Executor
	right        Executor
	joinType     string
	leftKeyExpr  parser.Expression
	rightKeyExpr parser.Expression
	schema       []catalog.Column
	leftWidth    int
	rightWidth   int
	outRows      [][]any
	pos          int
	outChunk     *BatchChunk
}

// NewHashJoinExecutor creates a vectorized Hash Join operator.
func NewHashJoinExecutor(left, right Executor, leftKey, rightKey parser.Expression) *HashJoinExecutor {
	return NewTypedHashJoinExecutor(left, right, "INNER", leftKey, rightKey)
}

// NewTypedHashJoinExecutor creates a Hash Join operator honoring join semantics.
func NewTypedHashJoinExecutor(left, right Executor, joinType string, leftKey, rightKey parser.Expression) *HashJoinExecutor {
	lSchema := left.Schema()
	rSchema := right.Schema()
	outSchema := make([]catalog.Column, 0, len(lSchema)+len(rSchema))
	outSchema = append(outSchema, lSchema...)
	outSchema = append(outSchema, rSchema...)

	if joinType == "" {
		joinType = "INNER"
	}

	return &HashJoinExecutor{
		left:         left,
		right:        right,
		joinType:     strings.ToUpper(joinType),
		leftKeyExpr:  leftKey,
		rightKeyExpr: rightKey,
		schema:       outSchema,
		leftWidth:    len(lSchema),
		rightWidth:   len(rSchema),
	}
}

func (h *HashJoinExecutor) Init() error {
	if err := h.left.Init(); err != nil {
		return err
	}
	if err := h.right.Init(); err != nil {
		return err
	}

	h.outRows = nil
	h.pos = 0
	leftSchema := h.left.Schema()
	rightSchema := h.right.Schema()

	leftRows := collectAllRows(h.left, len(leftSchema))
	rightRows := collectAllRows(h.right, len(rightSchema))

	if h.joinType == "CROSS" || h.leftKeyExpr == nil || h.rightKeyExpr == nil {
		for _, lr := range leftRows {
			for _, rr := range rightRows {
				joined := make([]any, 0, h.leftWidth+h.rightWidth)
				joined = append(joined, lr...)
				joined = append(joined, rr...)
				h.outRows = append(h.outRows, joined)
			}
		}
		return nil
	}

	// Ensure leftKeyExpr evaluates against leftSchema and rightKeyExpr against rightSchema
	lKeyExpr, rKeyExpr := h.orientJoinKeys(leftSchema, rightSchema)

	rightMatched := make([]bool, len(rightRows))
	rightHash := make(map[string][]int, len(rightRows))
	for ri, rr := range rightRows {
		k, _ := EvalRow(rKeyExpr, rightSchema, rr)
		if k != nil {
			ks := fmt.Sprintf("%T:%v", k, k)
			rightHash[ks] = append(rightHash[ks], ri)
		}
	}

	for _, lr := range leftRows {
		k, _ := EvalRow(lKeyExpr, leftSchema, lr)
		matchedAny := false
		if k != nil {
			ks := fmt.Sprintf("%T:%v", k, k)
			if rIndices, ok := rightHash[ks]; ok {
				for _, ri := range rIndices {
					matchedAny = true
					rightMatched[ri] = true
					joined := make([]any, 0, h.leftWidth+h.rightWidth)
					joined = append(joined, lr...)
					joined = append(joined, rightRows[ri]...)
					h.outRows = append(h.outRows, joined)
				}
			}
		}
		if !matchedAny && (h.joinType == "LEFT" || h.joinType == "FULL") {
			joined := make([]any, h.leftWidth+h.rightWidth)
			copy(joined, lr)
			h.outRows = append(h.outRows, joined)
		}
	}

	if h.joinType == "RIGHT" || h.joinType == "FULL" {
		for ri, rr := range rightRows {
			if !rightMatched[ri] {
				joined := make([]any, h.leftWidth+h.rightWidth)
				copy(joined[h.leftWidth:], rr)
				h.outRows = append(h.outRows, joined)
			}
		}
	}
	return nil
}

func (h *HashJoinExecutor) orientJoinKeys(leftSchema, rightSchema []catalog.Column) (parser.Expression, parser.Expression) {
	if cr, ok := h.leftKeyExpr.(*parser.ColumnRefExpr); ok {
		if resolveColumnIndex(leftSchema, cr.Table, cr.Name) < 0 && resolveColumnIndex(rightSchema, cr.Table, cr.Name) >= 0 {
			return h.rightKeyExpr, h.leftKeyExpr
		}
	}
	return h.leftKeyExpr, h.rightKeyExpr
}

func collectAllRows(exec Executor, width int) [][]any {
	var rows [][]any
	for {
		chunk, err := exec.Next()
		if err != nil || chunk == nil {
			break
		}
		for i := 0; i < chunk.Length; i++ {
			row := make([]any, width)
			chunk.GetRow(i, row)
			rows = append(rows, row)
		}
	}
	return rows
}

func (h *HashJoinExecutor) Schema() []catalog.Column { return h.schema }

func (h *HashJoinExecutor) Next() (*BatchChunk, error) {
	if h.pos >= len(h.outRows) {
		return nil, nil
	}
	if h.outChunk == nil {
		h.outChunk = AllocChunk(h.schema)
	} else {
		h.outChunk.Reset()
	}
	for h.pos < len(h.outRows) && h.outChunk.Length < h.outChunk.Capacity {
		h.outChunk.AppendRow(h.outRows[h.pos])
		h.pos++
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
