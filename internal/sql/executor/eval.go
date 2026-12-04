package executor

import (
	"fmt"
	"strings"

	"gosql/internal/catalog"
	"gosql/internal/sql/parser"
)

// EvalContext supplies runtime parameters and subquery callbacks during expression evaluation.
type EvalContext struct {
	Params      []any
	RunSubquery func(q *parser.SelectStmt) ([][]any, error)
}

func resolveColumnIndex(schema []catalog.Column, tableQual, colName string) int {
	if tableQual != "" {
		for i, col := range schema {
			if strings.EqualFold(col.TableName, tableQual) && strings.EqualFold(col.Name, colName) {
				return i
			}
		}
		qual := tableQual + "." + colName
		for i, col := range schema {
			if strings.EqualFold(col.Name, qual) {
				return i
			}
		}
	}
	for i, col := range schema {
		if strings.EqualFold(col.Name, colName) {
			return i
		}
	}
	return -1
}

// EvalRow evaluates an AST expression against a row with schema.
func EvalRow(expr parser.Expression, schema []catalog.Column, row []any) (any, error) {
	return EvalRowCtx(expr, schema, row, nil)
}

// EvalRowCtx evaluates an AST expression with optional parameter and subquery context.
func EvalRowCtx(expr parser.Expression, schema []catalog.Column, row []any, ctx *EvalContext) (any, error) {
	if expr == nil {
		return true, nil
	}

	switch e := expr.(type) {
	case *parser.LiteralExpr:
		return e.Value, nil

	case *parser.ParamExpr:
		if ctx != nil && e.Index >= 1 && e.Index <= len(ctx.Params) {
			return ctx.Params[e.Index-1], nil
		}
		return nil, fmt.Errorf("unbound parameter $%d", e.Index)

	case *parser.VectorLiteralExpr:
		return e.Values, nil

	case *parser.ArrayExpr:
		arr := make([]any, len(e.Elements))
		for i, el := range e.Elements {
			v, err := EvalRowCtx(el, schema, row, ctx)
			if err != nil {
				return nil, err
			}
			arr[i] = v
		}
		return arr, nil

	case *parser.ColumnRefExpr:
		idx := resolveColumnIndex(schema, e.Table, e.Name)
		if idx >= 0 {
			if idx < len(row) {
				return row[idx], nil
			}
			return nil, nil
		}
		return nil, fmt.Errorf("column %q not found in row schema", e.Name)

	case *parser.CastExpr:
		v, err := EvalRowCtx(e.Expr, schema, row, ctx)
		if err != nil {
			return nil, err
		}
		return evalCast(v, e.TargetType), nil

	case *parser.CaseExpr:
		return evalCaseExpr(e, schema, row, ctx)

	case *parser.SubqueryExpr:
		if ctx == nil || ctx.RunSubquery == nil {
			return nil, nil
		}
		rows, err := ctx.RunSubquery(e.Query)
		if err != nil {
			return nil, err
		}
		if e.Exists {
			return len(rows) > 0, nil
		}
		if len(rows) > 0 && len(rows[0]) > 0 {
			return rows[0][0], nil
		}
		return nil, nil

	case *parser.AnyAllExpr:
		return evalAnyAll(e, schema, row, ctx)

	case *parser.IsNullExpr:
		val, err := EvalRowCtx(e.Expr, schema, row, ctx)
		if err != nil {
			return nil, err
		}
		isNull := (val == nil)
		if e.Not {
			return !isNull, nil
		}
		return isNull, nil

	case *parser.InExpr:
		return evalInExpr(e, schema, row, ctx)

	case *parser.BetweenExpr:
		val, err := EvalRowCtx(e.Expr, schema, row, ctx)
		if err != nil {
			return nil, err
		}
		lowVal, err := EvalRowCtx(e.Low, schema, row, ctx)
		if err != nil {
			return nil, err
		}
		highVal, err := EvalRowCtx(e.High, schema, row, ctx)
		if err != nil {
			return nil, err
		}
		inRange := compareValues(val, lowVal) >= 0 && compareValues(val, highVal) <= 0
		if e.Not {
			return !inRange, nil
		}
		return inRange, nil

	case *parser.FuncCallExpr:
		return evalFuncCall(e, schema, row, ctx)

	case *parser.UnaryOpExpr:
		val, err := EvalRowCtx(e.Expr, schema, row, ctx)
		if err != nil {
			return nil, err
		}
		if strings.ToUpper(e.Op) == "NOT" {
			b, ok := toBool(val)
			if !ok {
				return false, nil
			}
			return !b, nil
		}
		if e.Op == "-" {
			return negate(val)
		}
		return nil, fmt.Errorf("unknown unary op: %s", e.Op)

	case *parser.BinaryOpExpr:
		return evalBinaryOp(e, schema, row, ctx)

	default:
		return nil, fmt.Errorf("unsupported expression type: %T", expr)
	}
}

func evalCaseExpr(e *parser.CaseExpr, schema []catalog.Column, row []any, ctx *EvalContext) (any, error) {
	var argVal any
	if e.Arg != nil {
		var err error
		argVal, err = EvalRowCtx(e.Arg, schema, row, ctx)
		if err != nil {
			return nil, err
		}
	}
	for _, w := range e.Whens {
		cVal, err := EvalRowCtx(w.Cond, schema, row, ctx)
		if err != nil {
			return nil, err
		}
		matched := false
		if e.Arg != nil {
			matched = compareValues(argVal, cVal) == 0
		} else {
			b, ok := toBool(cVal)
			matched = ok && b
		}
		if matched {
			return EvalRowCtx(w.Then, schema, row, ctx)
		}
	}
	if e.Else != nil {
		return EvalRowCtx(e.Else, schema, row, ctx)
	}
	return nil, nil
}
