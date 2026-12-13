package executor

import (
	"math"
	"math/rand"
	"strconv"
	"strings"
	"time"
	"unicode/utf8"

	"gosql/internal/catalog"
	"gosql/internal/sql/parser"
)

func evalFuncCall(fn *parser.FuncCallExpr, schema []catalog.Column, row []any, ctx *EvalContext) (any, error) {
	name := asciiUpperFast(fn.Name)
	evalArg := func(idx int) (any, error) {
		if idx >= len(fn.Args) {
			return nil, nil
		}
		return EvalRowCtx(fn.Args[idx], schema, row, ctx)
	}

	switch name {
	case "VERSION":
		return "PostgreSQL 16.0 (GoSQL High-Performance Engine 1.0.0)", nil
	case "CURRENT_SCHEMA":
		return "public", nil
	case "CURRENT_DATABASE", "CURRENT_USER", "SESSION_USER":
		return "postgres", nil
	case "CURRENT_SETTING":
		arg, _ := evalArg(0)
		switch strings.ToLower(valueToString(arg)) {
		case "server_version":
			return "16.0", nil
		case "server_version_num":
			return "160000", nil
		case "standard_conforming_strings":
			return "on", nil
		case "transaction_isolation":
			return "repeatable read", nil
		case "client_encoding", "server_encoding":
			return "UTF8", nil
		default:
			return "", nil
		}
	case "FORMAT_TYPE":
		oidVal, _ := evalArg(0)
		return formatPGTypeOID(oidVal), nil
	case "PG_TYPEOF":
		v, _ := evalArg(0)
		return pgTypeOf(v), nil
	case "PG_GET_INDEXDEF":
		return "CREATE UNIQUE INDEX tbl_pkey ON public.tbl USING btree (id)", nil
	case "PG_GET_EXPR", "PG_GET_USERBYID":
		return "", nil
	case "PG_TABLE_IS_VISIBLE":
		return true, nil
	case "OBJ_DESCRIPTION", "COL_DESCRIPTION":
		return nil, nil
	case "COALESCE":
		for _, a := range fn.Args {
			v, err := EvalRowCtx(a, schema, row, ctx)
			if err != nil {
				return nil, err
			}
			if v != nil {
				return v, nil
			}
		}
		return nil, nil
	case "NULLIF":
		a0, _ := evalArg(0)
		a1, _ := evalArg(1)
		if compareValues(a0, a1) == 0 {
			return nil, nil
		}
		return a0, nil
	case "LOWER":
		v, _ := evalArg(0)
		if v == nil {
			return nil, nil
		}
		return strings.ToLower(valueToString(v)), nil
	case "UPPER":
		v, _ := evalArg(0)
		if v == nil {
			return nil, nil
		}
		return strings.ToUpper(valueToString(v)), nil
	case "TRIM", "BTRIM":
		v, _ := evalArg(0)
		if v == nil {
			return nil, nil
		}
		return strings.TrimSpace(valueToString(v)), nil
	case "LENGTH", "CHAR_LENGTH", "CHARACTER_LENGTH":
		v, _ := evalArg(0)
		if v == nil {
			return nil, nil
		}
		return int64(utf8.RuneCountInString(valueToString(v))), nil
	case "REPLACE":
		s, _ := evalArg(0)
		oldStr, _ := evalArg(1)
		newStr, _ := evalArg(2)
		return strings.ReplaceAll(valueToString(s), valueToString(oldStr), valueToString(newStr)), nil
	case "CONCAT":
		var sb strings.Builder
		var numBuf [32]byte
		for _, a := range fn.Args {
			v, _ := EvalRowCtx(a, schema, row, ctx)
			if v == nil {
				continue
			}
			switch val := v.(type) {
			case string:
				sb.WriteString(val)
			case int64:
				sb.Write(strconv.AppendInt(numBuf[:0], val, 10))
			case float64:
				sb.Write(strconv.AppendFloat(numBuf[:0], val, 'g', -1, 64))
			default:
				sb.WriteString(valueToString(v))
			}
		}
		return sb.String(), nil
	case "SUBSTRING", "SUBSTR":
		s, _ := evalArg(0)
		posV, _ := evalArg(1)
		str := valueToString(s)
		startF, _ := toFloat64(posV)
		start := max(int(startF)-1, 0)
		if start >= len(str) {
			return "", nil
		}
		if len(fn.Args) >= 3 {
			lenV, _ := evalArg(2)
			lF, _ := toFloat64(lenV)
			end := min(start+int(lF), len(str))
			return str[start:end], nil
		}
		return str[start:], nil
	case "NOW", "CURRENT_TIMESTAMP", "STATEMENT_TIMESTAMP", "CLOCK_TIMESTAMP":
		return time.Now().UTC().Format(time.RFC3339Nano), nil
	case "ABS":
		v, _ := evalArg(0)
		if f, ok := toFloat64(v); ok {
			return math.Abs(f), nil
		}
		return nil, nil
	case "ROUND":
		v, _ := evalArg(0)
		if f, ok := toFloat64(v); ok {
			return math.Round(f), nil
		}
		return nil, nil
	case "FLOOR":
		v, _ := evalArg(0)
		if f, ok := toFloat64(v); ok {
			return math.Floor(f), nil
		}
		return nil, nil
	case "CEIL", "CEILING":
		v, _ := evalArg(0)
		if f, ok := toFloat64(v); ok {
			return math.Ceil(f), nil
		}
		return nil, nil
	case "SQRT":
		v, _ := evalArg(0)
		if f, ok := toFloat64(v); ok {
			return math.Sqrt(f), nil
		}
		return nil, nil
	case "RANDOM":
		return rand.Float64(), nil
	case "COSINE_DISTANCE", "L2_DISTANCE", "INNER_PRODUCT":
		v1, err := evalVectorArg(fn.Args[0], schema, row, ctx)
		if err != nil {
			return nil, err
		}
		v2, err := evalVectorArg(fn.Args[1], schema, row, ctx)
		if err != nil {
			return nil, err
		}
		switch name {
		case "COSINE_DISTANCE":
			return CosineDistance(v1, v2), nil
		case "L2_DISTANCE":
			return L2Distance(v1, v2), nil
		default:
			return InnerProduct(v1, v2), nil
		}
	default:
		if len(fn.Args) > 0 {
			return EvalRowCtx(fn.Args[0], schema, row, ctx)
		}
		return nil, nil
	}
}
