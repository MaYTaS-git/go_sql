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
	onExpr       parser.Expression
	schema       []catalog.Column
	leftWidth    int
	rightWidth   int
	outRows      [][]any
	pos          int
	outChunk     *BatchChunk
	fast         *fastJoinState
}

// NewHashJoinExecutor creates a vectorized Hash Join operator.
func NewHashJoinExecutor(left, right Executor, leftKey, rightKey parser.Expression) *HashJoinExecutor {
	return NewTypedHashJoinExecutor(left, right, "INNER", leftKey, rightKey)
}

// NewTypedHashJoinExecutor creates a Hash Join operator honoring join semantics.
func NewTypedHashJoinExecutor(left, right Executor, joinType string, leftKey, rightKey parser.Expression) *HashJoinExecutor {
	return NewTypedHashJoinExecutorWithOn(left, right, joinType, leftKey, rightKey, nil)
}

// NewTypedHashJoinExecutorWithOn creates a Hash Join operator with optional full ON residual predicate.
func NewTypedHashJoinExecutorWithOn(left, right Executor, joinType string, leftKey, rightKey, onExpr parser.Expression) *HashJoinExecutor {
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
		onExpr:       onExpr,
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
	h.fast = nil
	leftSchema := h.left.Schema()
	rightSchema := h.right.Schema()

	if handled, err := h.tryInitFastJoin(leftSchema, rightSchema); handled || err != nil {
		return err
	}

	leftRows := collectAllRows(h.left, len(leftSchema))
	rightRows := collectAllRows(h.right, len(rightSchema))

	if h.joinType == "CROSS" || h.leftKeyExpr == nil || h.rightKeyExpr == nil {
		rightMatched := make([]bool, len(rightRows))
		for _, lr := range leftRows {
			matched := false
			for ri, rr := range rightRows {
				joined := make([]any, 0, h.leftWidth+h.rightWidth)
				joined = append(joined, lr...)
				joined = append(joined, rr...)
				if h.onExpr != nil {
					res, err := EvalRow(h.onExpr, h.schema, joined)
					if err != nil {
						continue
					}
					b, ok := toBool(res)
					if !ok || !b {
						continue
					}
				}
				matched = true
				rightMatched[ri] = true
				h.outRows = append(h.outRows, joined)
			}
			if !matched && (h.joinType == "LEFT" || h.joinType == "FULL") {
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

	// Ensure leftKeyExpr evaluates against leftSchema and rightKeyExpr against rightSchema
	lKeyExpr, rKeyExpr := h.orientJoinKeys(leftSchema, rightSchema)

	// Cost-Based Build Side Selection: for INNER equi-joins, always build hash table on smaller side.
	if h.joinType == "INNER" && len(leftRows) < len(rightRows) {
		leftHash := make(map[string][]int, len(leftRows))
		for li, lr := range leftRows {
			k, _ := EvalRow(lKeyExpr, leftSchema, lr)
			if k != nil {
				ks := fmt.Sprintf("%T:%v", k, k)
				leftHash[ks] = append(leftHash[ks], li)
			}
		}
		for _, rr := range rightRows {
			k, _ := EvalRow(rKeyExpr, rightSchema, rr)
			if k == nil {
				continue
			}
			ks := fmt.Sprintf("%T:%v", k, k)
			if lIndices, ok := leftHash[ks]; ok {
				for _, li := range lIndices {
					joined := make([]any, 0, h.leftWidth+h.rightWidth)
					joined = append(joined, leftRows[li]...)
					joined = append(joined, rr...)
					if h.onExpr != nil {
						res, err := EvalRow(h.onExpr, h.schema, joined)
						if err != nil {
							continue
						}
						b, ok := toBool(res)
						if !ok || !b {
							continue
						}
					}
					h.outRows = append(h.outRows, joined)
				}
			}
		}
		return nil
	}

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
					joined := make([]any, 0, h.leftWidth+h.rightWidth)
					joined = append(joined, lr...)
					joined = append(joined, rightRows[ri]...)
					if h.onExpr != nil {
						res, err := EvalRow(h.onExpr, h.schema, joined)
						if err != nil {
							continue
						}
						b, ok := toBool(res)
						if !ok || !b {
							continue
						}
					}
					matchedAny = true
					rightMatched[ri] = true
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
			CloneRowStrings(row)
			rows = append(rows, row)
		}
	}
	return rows
}

func (h *HashJoinExecutor) Schema() []catalog.Column { return h.schema }

func (h *HashJoinExecutor) Next() (*BatchChunk, error) {
	if h.fast != nil {
		return h.nextFastJoin()
	}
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
	if h.fast != nil {
		h.fast.grace.close()
		freeOwnedChunks(h.fast.buildChunks)
		freeOwnedChunks(h.fast.probeChunks)
		h.fast = nil
	}
	if h.outChunk != nil {
		FreeChunk(h.outChunk)
		h.outChunk = nil
	}
	_ = h.left.Close()
	return h.right.Close()
}
