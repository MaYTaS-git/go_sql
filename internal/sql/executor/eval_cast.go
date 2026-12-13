package executor

import (
	"fmt"
	"strconv"
	"strings"
	"unicode/utf8"

	"gosql/internal/catalog"
	"gosql/internal/sql/parser"
)

func valueToString(v any) string {
	switch val := v.(type) {
	case string:
		return val
	case int64:
		return strconv.FormatInt(val, 10)
	case int:
		return strconv.Itoa(val)
	case int32:
		return strconv.FormatInt(int64(val), 10)
	case float64:
		return strconv.FormatFloat(val, 'g', -1, 64)
	case float32:
		return strconv.FormatFloat(float64(val), 'g', -1, 32)
	case bool:
		if val {
			return "true"
		}
		return "false"
	default:
		return fmt.Sprintf("%v", v)
	}
}

func asciiUpperFast(s string) string {
	for i := 0; i < len(s); i++ {
		c := s[i]
		if (c >= 'a' && c <= 'z') || c >= 0x80 {
			return strings.ToUpper(s)
		}
	}
	return s
}

func evalVectorArg(expr parser.Expression, schema []catalog.Column, row []any, ctx *EvalContext) ([]float64, error) {
	val, err := EvalRowCtx(expr, schema, row, ctx)
	if err != nil {
		return nil, err
	}
	return ToVector(val)
}

func evalCast(v any, targetType string) any {
	if v == nil {
		return nil
	}
	upper := asciiUpperFast(targetType)
	if idx := strings.IndexByte(upper, '('); idx >= 0 {
		upper = upper[:idx]
	}
	switch upper {
	case "INT", "INT2", "INT4", "INT8", "INTEGER", "BIGINT", "SMALLINT", "OID":
		switch val := v.(type) {
		case int64:
			return val
		case float64:
			return int64(val)
		case string:
			n, _ := strconv.ParseInt(strings.TrimSpace(val), 10, 64)
			return n
		case bool:
			if val {
				return int64(1)
			}
			return int64(0)
		}
	case "FLOAT", "FLOAT4", "FLOAT8", "REAL", "DOUBLE", "DOUBLE PRECISION", "NUMERIC", "DECIMAL":
		if f, ok := toFloat64(v); ok {
			return f
		}
		if s, ok := v.(string); ok {
			f, _ := strconv.ParseFloat(strings.TrimSpace(s), 64)
			return f
		}
	case "BOOL", "BOOLEAN":
		b, _ := toBool(v)
		return b
	case "TEXT", "VARCHAR", "CHARACTER VARYING", "CHAR", "REGCLASS", "NAME":
		return valueToString(v)
	case "VECTOR":
		if vec, err := ToVector(v); err == nil {
			return vec
		}
	}
	return v
}

func formatPGTypeOID(v any) string {
	f, _ := toFloat64(v)
	switch int(f) {
	case 16:
		return "boolean"
	case 17:
		return "bytea"
	case 20:
		return "bigint"
	case 21:
		return "smallint"
	case 23:
		return "integer"
	case 25:
		return "text"
	case 700:
		return "real"
	case 701:
		return "double precision"
	case 1043:
		return "character varying"
	case 1114:
		return "timestamp without time zone"
	case 1184:
		return "timestamp with time zone"
	case 1700:
		return "numeric"
	case 2950:
		return "uuid"
	case 3802:
		return "jsonb"
	case 16384:
		return "vector"
	default:
		return "text"
	}
}

func pgTypeOf(v any) string {
	switch v.(type) {
	case nil:
		return "unknown"
	case bool:
		return "boolean"
	case int, int32, int64:
		return "bigint"
	case float32, float64:
		return "double precision"
	case []byte:
		return "bytea"
	case []float64:
		return "vector"
	default:
		return "text"
	}
}

func toBool(v any) (bool, bool) {
	if v == nil {
		return false, false
	}
	switch val := v.(type) {
	case bool:
		return val, true
	case int64:
		return val != 0, true
	case string:
		lower := strings.ToLower(strings.TrimSpace(val))
		return lower == "t" || lower == "true" || lower == "1", true
	}
	return false, false
}

func matchLike(str, pattern string) bool {
	if pattern == "%" {
		return true
	}
	if !strings.ContainsAny(pattern, "%_") {
		return str == pattern
	}
	if strings.HasPrefix(pattern, "%") && strings.HasSuffix(pattern, "%") && !strings.ContainsRune(pattern[1:len(pattern)-1], '%') && !strings.ContainsRune(pattern, '_') {
		return strings.Contains(str, pattern[1:len(pattern)-1])
	}
	if strings.HasPrefix(pattern, "%") && !strings.ContainsRune(pattern[1:], '%') && !strings.ContainsRune(pattern, '_') {
		return strings.HasSuffix(str, pattern[1:])
	}
	if strings.HasSuffix(pattern, "%") && !strings.ContainsRune(pattern[:len(pattern)-1], '%') && !strings.ContainsRune(pattern, '_') {
		return strings.HasPrefix(str, pattern[:len(pattern)-1])
	}
	return matchLikeGeneral(str, pattern)
}

func matchLikeGeneral(s, p string) bool {
	si, pi := 0, 0
	starP, starS := -1, -1
	for si < len(s) {
		if pi < len(p) && p[pi] == '%' {
			starP = pi
			starS = si
			pi++
			continue
		}
		sr, sLen := utf8.DecodeRuneInString(s[si:])
		if pi < len(p) {
			pr, pLen := utf8.DecodeRuneInString(p[pi:])
			if (pr == '_' && sr != '\n') || pr == sr {
				si += sLen
				pi += pLen
				continue
			}
		}
		if starP >= 0 {
			starSr, starLen := utf8.DecodeRuneInString(s[starS:])
			if starSr != '\n' {
				starS += starLen
				si = starS
				pi = starP + 1
				continue
			}
		}
		return false
	}
	for pi < len(p) && p[pi] == '%' {
		pi++
	}
	return pi == len(p)
}
