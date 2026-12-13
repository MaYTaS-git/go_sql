package executor

import (
	"fmt"
	"regexp"
	"strings"
	"sync"
	"sync/atomic"

	"gosql/internal/catalog"
	"gosql/internal/sql/parser"
)

var (
	regexCache      sync.Map
	regexCacheCount atomic.Int32
)

func getCompiledRegex(pat string) (*regexp.Regexp, error) {
	if cached, ok := regexCache.Load(pat); ok {
		return cached.(*regexp.Regexp), nil
	}
	re, err := regexp.Compile(pat)
	if err != nil {
		return nil, err
	}
	if regexCacheCount.Load() < 512 {
		if _, loaded := regexCache.LoadOrStore(pat, re); !loaded {
			regexCacheCount.Add(1)
		}
	}
	return re, nil
}

func evalInExpr(e *parser.InExpr, schema []catalog.Column, row []any, ctx *EvalContext) (any, error) {
	targetVal, err := EvalRowCtx(e.Expr, schema, row, ctx)
	if err != nil {
		return nil, err
	}
	matched := false
	if e.Subquery != nil && ctx != nil && ctx.RunSubquery != nil {
		rows, err := ctx.RunSubquery(e.Subquery)
		if err != nil {
			return nil, err
		}
		for _, r := range rows {
			if len(r) > 0 && compareValues(targetVal, r[0]) == 0 {
				matched = true
				break
			}
		}
	} else {
		for _, vExpr := range e.Values {
			itemVal, err := EvalRowCtx(vExpr, schema, row, ctx)
			if err != nil {
				return nil, err
			}
			if compareValues(targetVal, itemVal) == 0 {
				matched = true
				break
			}
		}
	}
	if e.Not {
		return !matched, nil
	}
	return matched, nil
}

func evalAnyAll(e *parser.AnyAllExpr, schema []catalog.Column, row []any, ctx *EvalContext) (any, error) {
	leftVal, err := EvalRowCtx(e.Left, schema, row, ctx)
	if err != nil {
		return nil, err
	}
	rightVal, err := EvalRowCtx(e.Right, schema, row, ctx)
	if err != nil {
		return nil, err
	}
	var items []any
	switch rv := rightVal.(type) {
	case []any:
		items = rv
	case []string:
		for _, s := range rv {
			items = append(items, s)
		}
	case string:
		trimmed := strings.Trim(rv, "{}")
		if trimmed != "" {
			for _, part := range strings.Split(trimmed, ",") {
				items = append(items, strings.Trim(strings.TrimSpace(part), "\"'"))
			}
		}
	default:
		if rightVal != nil {
			items = []any{rightVal}
		}
	}
	if e.IsAll {
		for _, item := range items {
			if !evalCmpOp(e.Op, leftVal, item) {
				return false, nil
			}
		}
		return true, nil
	}
	for _, item := range items {
		if evalCmpOp(e.Op, leftVal, item) {
			return true, nil
		}
	}
	return false, nil
}

func evalCmpOp(op string, leftVal, rightVal any) bool {
	switch op {
	case "=":
		return compareValues(leftVal, rightVal) == 0
	case "!=", "<>":
		return compareValues(leftVal, rightVal) != 0
	case "<":
		return compareValues(leftVal, rightVal) < 0
	case "<=":
		return compareValues(leftVal, rightVal) <= 0
	case ">":
		return compareValues(leftVal, rightVal) > 0
	case ">=":
		return compareValues(leftVal, rightVal) >= 0
	}
	return false
}

func evalBinaryOp(e *parser.BinaryOpExpr, schema []catalog.Column, row []any, ctx *EvalContext) (any, error) {
	op := asciiUpperFast(e.Op)

	if op == "AND" {
		l, err := EvalRowCtx(e.Left, schema, row, ctx)
		if err != nil {
			return nil, err
		}
		lb, _ := toBool(l)
		if !lb {
			return false, nil
		}
		r, err := EvalRowCtx(e.Right, schema, row, ctx)
		if err != nil {
			return nil, err
		}
		rb, _ := toBool(r)
		return rb, nil
	}
	if op == "OR" {
		l, err := EvalRowCtx(e.Left, schema, row, ctx)
		if err != nil {
			return nil, err
		}
		lb, _ := toBool(l)
		if lb {
			return true, nil
		}
		r, err := EvalRowCtx(e.Right, schema, row, ctx)
		if err != nil {
			return nil, err
		}
		rb, _ := toBool(r)
		return rb, nil
	}

	leftVal, err := EvalRowCtx(e.Left, schema, row, ctx)
	if err != nil {
		return nil, err
	}
	rightVal, err := EvalRowCtx(e.Right, schema, row, ctx)
	if err != nil {
		return nil, err
	}

	switch op {
	case "<=>":
		v1, err := ToVector(leftVal)
		if err != nil {
			return nil, err
		}
		v2, err := ToVector(rightVal)
		if err != nil {
			return nil, err
		}
		return CosineDistance(v1, v2), nil
	case "<->":
		v1, err := ToVector(leftVal)
		if err != nil {
			return nil, err
		}
		v2, err := ToVector(rightVal)
		if err != nil {
			return nil, err
		}
		return L2Distance(v1, v2), nil
	case "<#>":
		v1, err := ToVector(leftVal)
		if err != nil {
			return nil, err
		}
		v2, err := ToVector(rightVal)
		if err != nil {
			return nil, err
		}
		return -InnerProduct(v1, v2), nil
	case "IS":
		return leftVal == nil, nil
	case "IS NOT":
		return leftVal != nil, nil
	case "IS DISTINCT FROM":
		return compareValues(leftVal, rightVal) != 0, nil
	case "IS NOT DISTINCT FROM":
		return compareValues(leftVal, rightVal) == 0, nil
	case "=", "!=", "<>", "<", "<=", ">", ">=":
		return evalCmpOp(op, leftVal, rightVal), nil
	case "LIKE":
		return matchLike(valueToString(leftVal), valueToString(rightVal)), nil
	case "ILIKE":
		return matchLike(strings.ToLower(valueToString(leftVal)), strings.ToLower(valueToString(rightVal))), nil
	case "~", "~*", "!~", "!~*":
		pat := valueToString(rightVal)
		if strings.HasSuffix(op, "*") {
			pat = "(?i)" + pat
		}
		re, err := getCompiledRegex(pat)
		if err != nil {
			return false, nil
		}
		matched := re.MatchString(valueToString(leftVal))
		if strings.HasPrefix(op, "!") {
			return !matched, nil
		}
		return matched, nil
	case "||":
		if leftVal == nil || rightVal == nil {
			return nil, nil
		}
		return valueToString(leftVal) + valueToString(rightVal), nil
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
