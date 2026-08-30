package executor

import (
	"fmt"
	"strings"

	"gosql/internal/catalog"
	"gosql/internal/sql/parser"
)

// EvalRow evaluates an AST expression against a row with schema.
func EvalRow(expr parser.Expression, schema []catalog.Column, row []any) (any, error) {
	if expr == nil {
		return true, nil
	}

	switch e := expr.(type) {
	case *parser.LiteralExpr:
		return e.Value, nil

	case *parser.VectorLiteralExpr:
		return e.Values, nil

	case *parser.ColumnRefExpr:
		for i, col := range schema {
			if strings.EqualFold(col.Name, e.Name) {
				if i < len(row) {
					return row[i], nil
				}
				return nil, nil
			}
			// Qualified name match (e.g. users.id)
			if e.Table != "" && strings.EqualFold(col.Name, e.Table+"."+e.Name) {
				if i < len(row) {
					return row[i], nil
				}
				return nil, nil
			}
		}
		return nil, fmt.Errorf("column %q not found in row schema", e.Name)

	case *parser.IsNullExpr:
		val, err := EvalRow(e.Expr, schema, row)
		if err != nil {
			return nil, err
		}
		isNull := (val == nil)
		if e.Not {
			return !isNull, nil
		}
		return isNull, nil

	case *parser.InExpr:
		targetVal, err := EvalRow(e.Expr, schema, row)
		if err != nil {
			return nil, err
		}
		matched := false
		for _, vExpr := range e.Values {
			itemVal, err := EvalRow(vExpr, schema, row)
			if err != nil {
				return nil, err
			}
			if compareValues(targetVal, itemVal) == 0 {
				matched = true
				break
			}
		}
		if e.Not {
			return !matched, nil
		}
		return matched, nil

	case *parser.BetweenExpr:
		val, err := EvalRow(e.Expr, schema, row)
		if err != nil {
			return nil, err
		}
		lowVal, err := EvalRow(e.Low, schema, row)
		if err != nil {
			return nil, err
		}
		highVal, err := EvalRow(e.High, schema, row)
		if err != nil {
			return nil, err
		}
		inRange := compareValues(val, lowVal) >= 0 && compareValues(val, highVal) <= 0
		if e.Not {
			return !inRange, nil
		}
		return inRange, nil

	case *parser.FuncCallExpr:
		return evalFuncCall(e, schema, row)

	case *parser.UnaryOpExpr:
		val, err := EvalRow(e.Expr, schema, row)
		if err != nil {
			return nil, err
		}
		if strings.ToUpper(e.Op) == "NOT" {
			b, ok := toBool(val)
			if !ok {
				return nil, fmt.Errorf("cannot apply NOT to non-boolean: %v", val)
			}
			return !b, nil
		}
		if e.Op == "-" {
			return negate(val)
		}
		return nil, fmt.Errorf("unknown unary op: %s", e.Op)

	case *parser.BinaryOpExpr:
		return evalBinaryOp(e, schema, row)

	default:
		return nil, fmt.Errorf("unsupported expression type: %T", expr)
	}
}

func evalFuncCall(fn *parser.FuncCallExpr, schema []catalog.Column, row []any) (any, error) {
	name := strings.ToUpper(fn.Name)
	switch name {
	case "COSINE_DISTANCE":
		if len(fn.Args) != 2 {
			return nil, fmt.Errorf("cosine_distance requires 2 vector arguments")
		}
		v1, err := evalVectorArg(fn.Args[0], schema, row)
		if err != nil {
			return nil, err
		}
		v2, err := evalVectorArg(fn.Args[1], schema, row)
		if err != nil {
			return nil, err
		}
		return CosineDistance(v1, v2), nil

	case "L2_DISTANCE":
		if len(fn.Args) != 2 {
			return nil, fmt.Errorf("l2_distance requires 2 vector arguments")
		}
		v1, err := evalVectorArg(fn.Args[0], schema, row)
		if err != nil {
			return nil, err
		}
		v2, err := evalVectorArg(fn.Args[1], schema, row)
		if err != nil {
			return nil, err
		}
		return L2Distance(v1, v2), nil

	case "INNER_PRODUCT":
		if len(fn.Args) != 2 {
			return nil, fmt.Errorf("inner_product requires 2 vector arguments")
		}
		v1, err := evalVectorArg(fn.Args[0], schema, row)
		if err != nil {
			return nil, err
		}
		v2, err := evalVectorArg(fn.Args[1], schema, row)
		if err != nil {
			return nil, err
		}
		return InnerProduct(v1, v2), nil

	default:
		// Fallback to scalar pass-through if arg provided
		if len(fn.Args) > 0 {
			return EvalRow(fn.Args[0], schema, row)
		}
		return nil, nil
	}
}

func evalVectorArg(expr parser.Expression, schema []catalog.Column, row []any) ([]float64, error) {
	val, err := EvalRow(expr, schema, row)
	if err != nil {
		return nil, err
	}
	return ToVector(val)
}

func evalBinaryOp(e *parser.BinaryOpExpr, schema []catalog.Column, row []any) (any, error) {
	op := strings.ToUpper(e.Op)

	if op == "AND" {
		l, err := EvalRow(e.Left, schema, row)
		if err != nil {
			return nil, err
		}
		lb, _ := toBool(l)
		if !lb {
			return false, nil
		}
		r, err := EvalRow(e.Right, schema, row)
		if err != nil {
			return nil, err
		}
		rb, _ := toBool(r)
		return rb, nil
	}

	if op == "OR" {
		l, err := EvalRow(e.Left, schema, row)
		if err != nil {
			return nil, err
		}
		lb, _ := toBool(l)
		if lb {
			return true, nil
		}
		r, err := EvalRow(e.Right, schema, row)
		if err != nil {
			return nil, err
		}
		rb, _ := toBool(r)
		return rb, nil
	}

	leftVal, err := EvalRow(e.Left, schema, row)
	if err != nil {
		return nil, err
	}
	rightVal, err := EvalRow(e.Right, schema, row)
	if err != nil {
		return nil, err
	}

	// Native Vector Distance Operators
	switch op {
	case "<=>": // Cosine distance
		v1, err := ToVector(leftVal)
		if err != nil {
			return nil, err
		}
		v2, err := ToVector(rightVal)
		if err != nil {
			return nil, err
		}
		return CosineDistance(v1, v2), nil

	case "<->": // L2 Euclidean distance
		v1, err := ToVector(leftVal)
		if err != nil {
			return nil, err
		}
		v2, err := ToVector(rightVal)
		if err != nil {
			return nil, err
		}
		return L2Distance(v1, v2), nil

	case "<#>": // Negative inner product
		v1, err := ToVector(leftVal)
		if err != nil {
			return nil, err
		}
		v2, err := ToVector(rightVal)
		if err != nil {
			return nil, err
		}
		return -InnerProduct(v1, v2), nil
	}

	switch op {
	case "IS":
		return leftVal == nil, nil
	case "IS NOT":
		return leftVal != nil, nil
	case "=":
		return compareValues(leftVal, rightVal) == 0, nil
	case "!=", "<>":
		return compareValues(leftVal, rightVal) != 0, nil
	case "<":
		return compareValues(leftVal, rightVal) < 0, nil
	case "<=":
		return compareValues(leftVal, rightVal) <= 0, nil
	case ">":
		return compareValues(leftVal, rightVal) > 0, nil
	case ">=":
		return compareValues(leftVal, rightVal) >= 0, nil
	case "LIKE":
		s1 := fmt.Sprintf("%v", leftVal)
		s2 := fmt.Sprintf("%v", rightVal)
		return matchLike(s1, s2), nil
	case "+":
		return addValues(leftVal, rightVal)
	case "-":
		return subValues(leftVal, rightVal)
	case "*":
		return mulValues(leftVal, rightVal)
	case "/":
		return divValues(leftVal, rightVal)
	default:
		return nil, fmt.Errorf("unsupported binary operator: %s", e.Op)
	}
}

func toBool(v any) (bool, bool) {
	if v == nil {
		return false, false
	}
	if b, ok := v.(bool); ok {
		return b, true
	}
	if i, ok := v.(int64); ok {
		return i != 0, true
	}
	return false, false
}

func matchLike(str, pattern string) bool {
	if pattern == "%" {
		return true
	}
	if strings.HasPrefix(pattern, "%") && strings.HasSuffix(pattern, "%") {
		return strings.Contains(str, pattern[1:len(pattern)-1])
	}
	if strings.HasPrefix(pattern, "%") {
		return strings.HasSuffix(str, pattern[1:])
	}
	if strings.HasSuffix(pattern, "%") {
		return strings.HasPrefix(str, pattern[:len(pattern)-1])
	}
	return str == pattern
}
