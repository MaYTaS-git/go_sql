package executor

import (
	"strings"

	"gosql/internal/catalog"
	"gosql/internal/sql/parser"
)

// VectorPredicate is a compiled fast-path vector evaluator.
type VectorPredicate interface {
	EvalVector(chunk *BatchChunk, outSel []uint16) int
}

// VectorSubsetPredicate evaluates a predicate only over pre-selected row indices in inSel[:n].
type VectorSubsetPredicate interface {
	EvalSubset(chunk *BatchChunk, inSel []uint16, n int, outSel []uint16) int
}

// CompileVectorPredicate attempts to compile a parser expression into a zero-allocation vector kernel.
func CompileVectorPredicate(expr parser.Expression, schema []catalog.Column) VectorPredicate {
	switch e := expr.(type) {
	case *parser.BinaryOpExpr:
		if colRef, ok := e.Left.(*parser.ColumnRefExpr); ok {
			if lit, ok := e.Right.(*parser.LiteralExpr); ok {
				if colIdx := resolveColumnIndex(schema, colRef.Table, colRef.Name); colIdx >= 0 {
					return makeComparisonKernel(colIdx, e.Op, lit, schema[colIdx].Type)
				}
			}
			if colRef2, ok := e.Right.(*parser.ColumnRefExpr); ok {
				if c1 := resolveColumnIndex(schema, colRef.Table, colRef.Name); c1 >= 0 {
					if c2 := resolveColumnIndex(schema, colRef2.Table, colRef2.Name); c2 >= 0 {
						return makeColColComparisonKernel(c1, c2, e.Op, schema[c1].Type, schema[c2].Type)
					}
				}
			}
		}
		if colRef, ok := e.Right.(*parser.ColumnRefExpr); ok {
			if lit, ok := e.Left.(*parser.LiteralExpr); ok {
				if colIdx := resolveColumnIndex(schema, colRef.Table, colRef.Name); colIdx >= 0 {
					return makeComparisonKernel(colIdx, flipOp(e.Op), lit, schema[colIdx].Type)
				}
			}
		}
		upperOp := asciiUpperFast(e.Op)
		if upperOp == "AND" {
			leftKernel := CompileVectorPredicate(e.Left, schema)
			rightKernel := CompileVectorPredicate(e.Right, schema)
			if leftKernel != nil && rightKernel != nil {
				return &andVectorKernel{left: leftKernel, right: rightKernel}
			}
		}
		if upperOp == "OR" {
			leftKernel := CompileVectorPredicate(e.Left, schema)
			rightKernel := CompileVectorPredicate(e.Right, schema)
			if leftKernel != nil && rightKernel != nil {
				return &orVectorKernel{left: leftKernel, right: rightKernel}
			}
		}
	default:
		return compileExtraVectorPredicate(expr, schema)
	}
	return nil
}

func flipOp(op string) string {
	switch op {
	case "<":
		return ">"
	case "<=":
		return ">="
	case ">":
		return "<"
	case ">=":
		return "<="
	default:
		return op
	}
}

// findColIndex retained for backwards compatibility; use resolveColumnIndex for qualified lookups.
func findColIndex(schema []catalog.Column, name string) int {
	return resolveColumnIndex(schema, "", name)
}

type andVectorKernel struct {
	left  VectorPredicate
	right VectorPredicate
}

func (k *andVectorKernel) EvalVector(chunk *BatchChunk, outSel []uint16) int {
	var leftSel [DefaultBatchSize]uint16
	count1 := k.left.EvalVector(chunk, leftSel[:])
	if count1 == 0 {
		return 0
	}
	if count1 <= 512 {
		if sub, ok := k.right.(VectorSubsetPredicate); ok {
			return sub.EvalSubset(chunk, leftSel[:], count1, outSel)
		}
	}
	var rightSel [DefaultBatchSize]uint16
	count2 := k.right.EvalVector(chunk, rightSel[:])
	if count2 == 0 {
		return 0
	}
	var bits [16]uint64
	for i := range count2 {
		idx := rightSel[i]
		bits[idx>>6] |= 1 << (idx & 63)
	}
	finalCount := 0
	for i := range count1 {
		idx := leftSel[i]
		if bits[idx>>6]&(1<<(idx&63)) != 0 {
			outSel[finalCount] = idx
			finalCount++
		}
	}
	return finalCount
}

func (k *andVectorKernel) EvalSubset(chunk *BatchChunk, inSel []uint16, n int, outSel []uint16) int {
	lSub, okL := k.left.(VectorSubsetPredicate)
	rSub, okR := k.right.(VectorSubsetPredicate)
	if okL && okR {
		c1 := lSub.EvalSubset(chunk, inSel, n, outSel)
		if c1 == 0 {
			return 0
		}
		return rSub.EvalSubset(chunk, outSel, c1, outSel)
	}
	var full [DefaultBatchSize]uint16
	fc := k.EvalVector(chunk, full[:])
	if fc == 0 {
		return 0
	}
	var bits [16]uint64
	for i := range fc {
		idx := full[i]
		bits[idx>>6] |= 1 << (idx & 63)
	}
	cnt := 0
	for i := range n {
		idx := inSel[i]
		if bits[idx>>6]&(1<<(idx&63)) != 0 {
			outSel[cnt] = idx
			cnt++
		}
	}
	return cnt
}

type orVectorKernel struct {
	left  VectorPredicate
	right VectorPredicate
}

func (k *orVectorKernel) EvalVector(chunk *BatchChunk, outSel []uint16) int {
	var leftSel [DefaultBatchSize]uint16
	count1 := k.left.EvalVector(chunk, leftSel[:])
	var rightSel [DefaultBatchSize]uint16
	count2 := k.right.EvalVector(chunk, rightSel[:])
	var bits [16]uint64
	for i := range count1 {
		idx := leftSel[i]
		bits[idx>>6] |= 1 << (idx & 63)
	}
	for i := range count2 {
		idx := rightSel[i]
		bits[idx>>6] |= 1 << (idx & 63)
	}
	finalCount := 0
	for i := range chunk.Length {
		if bits[i>>6]&(1<<(i&63)) != 0 {
			outSel[finalCount] = uint16(i)
			finalCount++
		}
	}
	return finalCount
}

func makeComparisonKernel(colIdx int, op string, lit *parser.LiteralExpr, dt catalog.DataType) VectorPredicate {
	switch dt {
	case catalog.TypeInt64, catalog.TypeInt32, catalog.TypeInt16, catalog.TypeTimestamp:
		var targetVal int64
		switch v := lit.Value.(type) {
		case int64:
			targetVal = v
		case int:
			targetVal = int64(v)
		case float64:
			targetVal = int64(v)
		default:
			return nil
		}
		return &int64CompareKernel{colIdx: colIdx, op: op, target: targetVal}
	case catalog.TypeFloat64, catalog.TypeFloat32:
		var targetVal float64
		switch v := lit.Value.(type) {
		case float64:
			targetVal = v
		case int64:
			targetVal = float64(v)
		case int:
			targetVal = float64(v)
		default:
			return nil
		}
		return &float64CompareKernel{colIdx: colIdx, op: op, target: targetVal}
	case catalog.TypeBool:
		if b, ok := lit.Value.(bool); ok && (op == "=" || op == "==") {
			return &boolCompareKernel{colIdx: colIdx, target: b}
		}
	case catalog.TypeString, catalog.TypeJSON, catalog.TypeUUID:
		if s, ok := lit.Value.(string); ok {
			if op == "=" || op == "==" || op == "!=" || op == "<>" ||
				op == "<" || op == "<=" || op == ">" || op == ">=" {
				return &stringCompareKernel{colIdx: colIdx, op: op, target: s}
			}
			if strings.EqualFold(op, "LIKE") || strings.EqualFold(op, "ILIKE") {
				return compileLikeKernel(colIdx, op, s)
			}
		}
	}
	return nil
}

func makeColColComparisonKernel(c1, c2 int, op string, dt1, dt2 catalog.DataType) VectorPredicate {
	if isIntType(dt1) && isIntType(dt2) {
		switch op {
		case "=", "==", "!=", "<>", "<", "<=", ">", ">=":
			return &int64ColCompareKernel{c1: c1, c2: c2, op: op}
		}
	}
	if isFloatType(dt1) && isFloatType(dt2) {
		switch op {
		case "=", "==", "!=", "<>", "<", "<=", ">", ">=":
			return &float64ColCompareKernel{c1: c1, c2: c2, op: op}
		}
	}
	return nil
}

func isIntType(dt catalog.DataType) bool {
	return dt == catalog.TypeInt16 || dt == catalog.TypeInt32 || dt == catalog.TypeInt64 || dt == catalog.TypeTimestamp
}

func isFloatType(dt catalog.DataType) bool {
	return dt == catalog.TypeFloat32 || dt == catalog.TypeFloat64
}
