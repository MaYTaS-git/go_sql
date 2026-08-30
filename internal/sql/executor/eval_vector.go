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
		// Check for simple column vs literal comparison (col > literal)
		if colRef, ok := e.Left.(*parser.ColumnRefExpr); ok {
			if lit, ok := e.Right.(*parser.LiteralExpr); ok {
				colIdx := findColIndex(schema, colRef.Name)
				if colIdx >= 0 {
					return makeComparisonKernel(colIdx, e.Op, lit, schema[colIdx].Type)
				}
			}
		}
		// Handle Conjunction (AND)
		if strings.ToUpper(e.Op) == "AND" {
			leftKernel := CompileVectorPredicate(e.Left, schema)
			rightKernel := CompileVectorPredicate(e.Right, schema)
			if leftKernel != nil && rightKernel != nil {
				return &andVectorKernel{left: leftKernel, right: rightKernel}
			}
		}
	}
	return nil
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
	var tempSel [1024]uint16
	count1 := k.left.EvalVector(chunk, tempSel[:])
	if count1 == 0 {
		return 0
	}

	var rightSel [1024]uint16
	count2 := k.right.EvalVector(chunk, rightSel[:])
	if count2 == 0 {
		return 0
	}

	rightSet := make(map[uint16]struct{}, count2)
	for i := 0; i < count2; i++ {
		rightSet[rightSel[i]] = struct{}{}
	}

	finalCount := 0
	for i := 0; i < count1; i++ {
		idx := tempSel[i]
		if _, ok := rightSet[idx]; ok {
			outSel[finalCount] = idx
			finalCount++
		}
	}
	return finalCount
}

func makeComparisonKernel(colIdx int, op string, lit *parser.LiteralExpr, dt catalog.DataType) VectorPredicate {
	switch dt {
	case catalog.TypeInt64, catalog.TypeInt32:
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

	case catalog.TypeFloat64:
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
		if b, ok := lit.Value.(bool); ok {
			return &boolCompareKernel{colIdx: colIdx, target: b}
		}

	case catalog.TypeString:
		if s, ok := lit.Value.(string); ok {
			return &stringCompareKernel{colIdx: colIdx, op: op, target: s}
		}
	}
	return nil
}

type int64CompareKernel struct {
	colIdx int
	op     string
	target int64
}

func (k *int64CompareKernel) EvalVector(chunk *BatchChunk, outSel []uint16) int {
	col := &chunk.Columns[k.colIdx]
	slice := col.Int64s
	n := chunk.Length
	count := 0

	switch k.op {
	case ">":
		for i := 0; i < n; i++ {
			if slice[i] > k.target {
				outSel[count] = uint16(i)
				count++
			}
		}
	case ">=":
		for i := 0; i < n; i++ {
			if slice[i] >= k.target {
				outSel[count] = uint16(i)
				count++
			}
		}
	case "<":
		for i := 0; i < n; i++ {
			if slice[i] < k.target {
				outSel[count] = uint16(i)
				count++
			}
		}
	case "<=":
		for i := 0; i < n; i++ {
			if slice[i] <= k.target {
				outSel[count] = uint16(i)
				count++
			}
		}
	case "=", "==":
		for i := 0; i < n; i++ {
			if slice[i] == k.target {
				outSel[count] = uint16(i)
				count++
			}
		}
	case "!=", "<>":
		for i := 0; i < n; i++ {
			if slice[i] != k.target {
				outSel[count] = uint16(i)
				count++
			}
		}
	}
	return count
}

type float64CompareKernel struct {
	colIdx int
	op     string
	target float64
}

func (k *float64CompareKernel) EvalVector(chunk *BatchChunk, outSel []uint16) int {
	col := &chunk.Columns[k.colIdx]
	slice := col.Float64s
	n := chunk.Length
	count := 0

	switch k.op {
	case ">":
		for i := 0; i < n; i++ {
			if slice[i] > k.target {
				outSel[count] = uint16(i)
				count++
			}
		}
	case ">=":
		for i := 0; i < n; i++ {
			if slice[i] >= k.target {
				outSel[count] = uint16(i)
				count++
			}
		}
	case "<":
		for i := 0; i < n; i++ {
			if slice[i] < k.target {
				outSel[count] = uint16(i)
				count++
			}
		}
	case "<=":
		for i := 0; i < n; i++ {
			if slice[i] <= k.target {
				outSel[count] = uint16(i)
				count++
			}
		}
	case "=", "==":
		for i := 0; i < n; i++ {
			if slice[i] == k.target {
				outSel[count] = uint16(i)
				count++
			}
		}
	case "!=", "<>":
		for i := 0; i < n; i++ {
			if slice[i] != k.target {
				outSel[count] = uint16(i)
				count++
			}
		}
	}
	return count
}

type boolCompareKernel struct {
	colIdx int
	target bool
}

func (k *boolCompareKernel) EvalVector(chunk *BatchChunk, outSel []uint16) int {
	col := &chunk.Columns[k.colIdx]
	slice := col.Bools
	n := chunk.Length
	count := 0

	for i := 0; i < n; i++ {
		if slice[i] == k.target {
			outSel[count] = uint16(i)
			count++
		}
	}
	return count
}

type stringCompareKernel struct {
	colIdx int
	op     string
	target string
}

func (k *stringCompareKernel) EvalVector(chunk *BatchChunk, outSel []uint16) int {
	col := &chunk.Columns[k.colIdx]
	slice := col.Strings
	n := chunk.Length
	count := 0

	switch k.op {
	case "=", "==":
		for i := 0; i < n; i++ {
			if slice[i] == k.target {
				outSel[count] = uint16(i)
				count++
			}
		}
	case "!=", "<>":
		for i := 0; i < n; i++ {
			if slice[i] != k.target {
				outSel[count] = uint16(i)
				count++
			}
		}
	}
	return count
}
