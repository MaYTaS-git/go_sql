package executor

import (
	"fmt"
	"regexp"
	"strconv"
	"strings"

	"gosql/internal/catalog"
	"gosql/internal/sql/parser"
)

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
	upper := strings.ToUpper(targetType)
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
		return fmt.Sprintf("%v", v)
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
	var sb strings.Builder
	sb.WriteString("^")
	for _, r := range pattern {
		switch r {
		case '%':
			sb.WriteString(".*")
		case '_':
			sb.WriteByte('.')
		default:
			if strings.ContainsRune(`.+*?^$()[]{}|\`, r) {
				sb.WriteByte('\\')
			}
			sb.WriteRune(r)
		}
	}
	sb.WriteString("$")
	re, err := regexp.Compile(sb.String())
	if err != nil {
		return false
	}
	return re.MatchString(str)
}
