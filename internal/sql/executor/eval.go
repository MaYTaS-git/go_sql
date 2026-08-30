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

	case *parser.ColumnRefExpr:
		for i, col := range schema {
			if strings.EqualFold(col.Name, e.Name) {
				if i < len(row) {
					return row[i], nil
				}
				return nil, nil
			}
		}
		return nil, fmt.Errorf("column %q not found in row schema", e.Name)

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
	// Simple SQL LIKE matching (% = any sequence, _ = any single char)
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
