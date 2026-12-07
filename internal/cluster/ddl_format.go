package cluster

import (
	"fmt"
	"strconv"
	"strings"

	"gosql/internal/sql/executor"
	"gosql/internal/sql/parser"
)

// FormatStatementSQL renders a parsed/bound SQL AST back into executable SQL text for shard execution.
func FormatStatementSQL(stmt parser.Statement) string {
	switch s := stmt.(type) {
	case *parser.SelectStmt:
		return formatSelectSQL(s)
	case *parser.InsertStmt:
		n := len(s.Values)
		if len(s.RawTuples) > 0 {
			n = len(s.RawTuples)
		}
		if n == 0 {
			return ""
		}
		indices := make([]int, n)
		for i := range indices {
			indices[i] = i
		}
		return formatInsertSubsetSQL(s, indices)
	case *parser.UpdateStmt:
		var sb strings.Builder
		sb.WriteString("UPDATE ")
		if s.Schema != "" {
			sb.WriteString(s.Schema)
			sb.WriteByte('.')
		}
		sb.WriteString(s.TableName)
		sb.WriteString(" SET ")
		for i, a := range s.Assignments {
			if i > 0 {
				sb.WriteString(", ")
			}
			sb.WriteString(a.Column)
			sb.WriteString(" = ")
			sb.WriteString(formatExprSQL(a.Value))
		}
		if s.Where != nil {
			sb.WriteString(" WHERE ")
			sb.WriteString(formatExprSQL(s.Where))
		}
		if len(s.Returning) > 0 {
			sb.WriteString(" RETURNING ")
			appendSelectItemsSQL(&sb, s.Returning)
		}
		return sb.String()
	case *parser.DeleteStmt:
		var sb strings.Builder
		sb.WriteString("DELETE FROM ")
		if s.Schema != "" {
			sb.WriteString(s.Schema)
			sb.WriteByte('.')
		}
		sb.WriteString(s.TableName)
		if s.Where != nil {
			sb.WriteString(" WHERE ")
			sb.WriteString(formatExprSQL(s.Where))
		}
		if len(s.Returning) > 0 {
			sb.WriteString(" RETURNING ")
			appendSelectItemsSQL(&sb, s.Returning)
		}
		return sb.String()
	default:
		return ""
	}
}

func collectEqualityLiterals(expr parser.Expression, out map[string]any) {
	bin, ok := expr.(*parser.BinaryOpExpr)
	if !ok {
		return
	}
	if strings.EqualFold(bin.Op, "AND") {
		collectEqualityLiterals(bin.Left, out)
		collectEqualityLiterals(bin.Right, out)
		return
	}
	if bin.Op != "=" && bin.Op != "==" {
		return
	}
	if col, ok := bin.Left.(*parser.ColumnRefExpr); ok {
		if v, err := executor.EvalRow(bin.Right, nil, nil); err == nil {
			out[strings.ToLower(col.Name)] = v
		}
		return
	}
	if col, ok := bin.Right.(*parser.ColumnRefExpr); ok {
		if v, err := executor.EvalRow(bin.Left, nil, nil); err == nil {
			out[strings.ToLower(col.Name)] = v
		}
	}
}

func appendSelectItemsSQL(sb *strings.Builder, items []parser.SelectItem) {
	for i, it := range items {
		if i > 0 {
			sb.WriteString(", ")
		}
		if it.IsAll {
			if it.Table != "" {
				sb.WriteString(it.Table)
				sb.WriteString(".*")
			} else {
				sb.WriteByte('*')
			}
			continue
		}
		sb.WriteString(formatExprSQL(it.Expr))
		if it.Alias != "" {
			sb.WriteString(" AS ")
			sb.WriteString(it.Alias)
		}
	}
}

func formatSQLLiteral(v any) string {
	switch val := v.(type) {
	case nil:
		return "NULL"
	case int:
		return strconv.Itoa(val)
	case int64:
		return strconv.FormatInt(val, 10)
	case float64:
		return strconv.FormatFloat(val, 'g', -1, 64)
	case bool:
		if val {
			return "TRUE"
		}
		return "FALSE"
	case string:
		return "'" + strings.ReplaceAll(val, "'", "''") + "'"
	default:
		return "'" + strings.ReplaceAll(fmt.Sprint(val), "'", "''") + "'"
	}
}
