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

// CompileVectorPredicate attempts to compile a parser expression into a zero-allocation vector kernel.
func CompileVectorPredicate(expr parser.Expression, schema []catalog.Column) VectorPredicate {
	switch e := expr.(type) {
	case *parser.BinaryOpExpr:
		if colRef, ok := e.Left.(*parser.ColumnRefExpr); ok {
			if lit, ok := e.Right.(*parser.LiteralExpr); ok {
				if colIdx := findColIndex(schema, colRef.Name); colIdx >= 0 {
					return makeComparisonKernel(colIdx, e.Op, lit, schema[colIdx].Type)
				}
			}
		}
		if colRef, ok := e.Right.(*parser.ColumnRefExpr); ok {
			if lit, ok := e.Left.(*parser.LiteralExpr); ok {
				if colIdx := findColIndex(schema, colRef.Name); colIdx >= 0 {
					return makeComparisonKernel(colIdx, flipOp(e.Op), lit, schema[colIdx].Type)
				}
			}
		}
		upperOp := strings.ToUpper(e.Op)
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

func findColIndex(schema []catalog.Column, name string) int {
	lowered := strings.ToLower(name)
	for i, c := range schema {
		if strings.ToLower(c.Name) == lowered {
			return i
		}
	}
	return -1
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
			if op == "=" || op == "==" || op == "!=" || op == "<>" {
				return &stringCompareKernel{colIdx: colIdx, op: op, target: s}
			}
			if strings.EqualFold(op, "LIKE") || strings.EqualFold(op, "ILIKE") {
				return compileLikeKernel(colIdx, op, s)
			}
		}
	}
	return nil
}
