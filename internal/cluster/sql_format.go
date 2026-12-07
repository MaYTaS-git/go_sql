package cluster

import (
	"fmt"
	"strconv"
	"strings"

	"gosql/internal/sql/parser"
)

func formatSelectSQL(s *parser.SelectStmt) string {
	var sb strings.Builder
	if len(s.CTEs) > 0 {
		sb.WriteString("WITH ")
		for i, cte := range s.CTEs {
			if i > 0 {
				sb.WriteString(", ")
			}
			sb.WriteString(cte.Name)
			sb.WriteString(" AS (")
			sb.WriteString(formatSelectSQL(cte.Query))
			sb.WriteByte(')')
		}
		sb.WriteByte(' ')
	}
	sb.WriteString("SELECT ")
	if s.Distinct {
		sb.WriteString("DISTINCT ")
	}
	for i, it := range s.Items {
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
	if s.From != "" {
		sb.WriteString(" FROM ")
		if s.FromSchema != "" {
			sb.WriteString(s.FromSchema + ".")
		}
		sb.WriteString(s.From)
		if s.FromAlias != "" {
			sb.WriteString(" " + s.FromAlias)
		}
	} else if s.FromSubquery != nil {
		sb.WriteString(" FROM (" + formatSelectSQL(s.FromSubquery) + ")")
		if s.FromAlias != "" {
			sb.WriteString(" " + s.FromAlias)
		}
	}
	for _, j := range s.Joins {
		sb.WriteByte(' ')
		sb.WriteString(j.Type)
		sb.WriteString(" JOIN ")
		if j.FromSubquery != nil {
			sb.WriteString("(" + formatSelectSQL(j.FromSubquery) + ")")
		} else {
			sb.WriteString(j.Table)
		}
		if j.Alias != "" {
			sb.WriteByte(' ')
			sb.WriteString(j.Alias)
		}
		if j.On != nil {
			sb.WriteString(" ON ")
			sb.WriteString(formatExprSQL(j.On))
		}
	}
	if s.Where != nil {
		sb.WriteString(" WHERE ")
		sb.WriteString(formatExprSQL(s.Where))
	}
	if len(s.GroupBy) > 0 {
		sb.WriteString(" GROUP BY ")
		for i, g := range s.GroupBy {
			if i > 0 {
				sb.WriteString(", ")
			}
			sb.WriteString(formatExprSQL(g))
		}
	}
	if s.Having != nil {
		sb.WriteString(" HAVING ")
		sb.WriteString(formatExprSQL(s.Having))
	}
	if len(s.OrderBy) > 0 {
		sb.WriteString(" ORDER BY ")
		for i, o := range s.OrderBy {
			if i > 0 {
				sb.WriteString(", ")
			}
			sb.WriteString(formatExprSQL(o.Expr))
			if o.Desc {
				sb.WriteString(" DESC")
			}
		}
	}
	if s.Limit != nil {
		sb.WriteString(" LIMIT ")
		sb.WriteString(formatExprSQL(s.Limit))
	}
	if s.Offset != nil {
		sb.WriteString(" OFFSET ")
		sb.WriteString(formatExprSQL(s.Offset))
	}
	if s.Union != nil {
		if s.UnionAll {
			sb.WriteString(" UNION ALL ")
		} else {
			sb.WriteString(" UNION ")
		}
		sb.WriteString(formatSelectSQL(s.Union))
	}
	return sb.String()
}

func formatInsertSubsetSQL(ins *parser.InsertStmt, rowIndices []int) string {
	var sb strings.Builder
	sb.WriteString("INSERT INTO ")
	if ins.Schema != "" {
		sb.WriteString(ins.Schema)
		sb.WriteByte('.')
	}
	sb.WriteString(ins.TableName)
	if len(ins.Columns) > 0 {
		sb.WriteString(" (")
		for i, c := range ins.Columns {
			if i > 0 {
				sb.WriteString(", ")
			}
			sb.WriteString(c)
		}
		sb.WriteByte(')')
	}
	sb.WriteString(" VALUES ")
	for ri, rowIdx := range rowIndices {
		if ri > 0 {
			sb.WriteString(", ")
		}
		sb.WriteByte('(')
		if len(ins.RawTuples) > 0 {
			for ci, v := range ins.RawTuples[rowIdx] {
				if ci > 0 {
					sb.WriteString(", ")
				}
				sb.WriteString(formatSQLLiteral(v))
			}
		} else {
			for ci, ex := range ins.Values[rowIdx] {
				if ci > 0 {
					sb.WriteString(", ")
				}
				sb.WriteString(formatExprSQL(ex))
			}
		}
		sb.WriteByte(')')
	}
	if ins.OnConflict != nil {
		sb.WriteString(" ON CONFLICT")
		if len(ins.OnConflict.TargetCols) > 0 {
			sb.WriteString(" (")
			sb.WriteString(strings.Join(ins.OnConflict.TargetCols, ", "))
			sb.WriteByte(')')
		}
		if ins.OnConflict.DoNothing {
			sb.WriteString(" DO NOTHING")
		} else if len(ins.OnConflict.Assignments) > 0 {
			sb.WriteString(" DO UPDATE SET ")
			for i, a := range ins.OnConflict.Assignments {
				if i > 0 {
					sb.WriteString(", ")
				}
				sb.WriteString(a.Column)
				sb.WriteString(" = ")
				sb.WriteString(formatExprSQL(a.Value))
			}
		}
	}
	if len(ins.Returning) > 0 {
		sb.WriteString(" RETURNING ")
		appendSelectItemsSQL(&sb, ins.Returning)
	}
	return sb.String()
}

func formatExprSQL(ex parser.Expression) string {
	switch e := ex.(type) {
	case *parser.LiteralExpr:
		return formatSQLLiteral(e.Value)
	case *parser.VectorLiteralExpr:
		var sb strings.Builder
		sb.WriteString("'[")
		for i, f := range e.Values {
			if i > 0 {
				sb.WriteByte(',')
			}
			sb.WriteString(strconv.FormatFloat(f, 'g', -1, 64))
		}
		sb.WriteString("]'")
		return sb.String()
	case *parser.ColumnRefExpr:
		if e.Table != "" {
			return e.Table + "." + e.Name
		}
		return e.Name
	case *parser.UnaryOpExpr:
		if strings.EqualFold(e.Op, "NOT") {
			return "(NOT " + formatExprSQL(e.Expr) + ")"
		}
		return "(" + e.Op + formatExprSQL(e.Expr) + ")"
	case *parser.BinaryOpExpr:
		return "(" + formatExprSQL(e.Left) + " " + e.Op + " " + formatExprSQL(e.Right) + ")"
	case *parser.CastExpr:
		return "CAST(" + formatExprSQL(e.Expr) + " AS " + e.TargetType + ")"
	case *parser.IsNullExpr:
		if e.Not {
			return "(" + formatExprSQL(e.Expr) + " IS NOT NULL)"
		}
		return "(" + formatExprSQL(e.Expr) + " IS NULL)"
	case *parser.BetweenExpr:
		return fmt.Sprintf("(%s%s BETWEEN %s AND %s)", formatExprSQL(e.Expr), negClause(e.Not), formatExprSQL(e.Low), formatExprSQL(e.High))
	case *parser.InExpr:
		if e.Subquery != nil {
			return fmt.Sprintf("(%s%s IN (%s))", formatExprSQL(e.Expr), negClause(e.Not), formatSelectSQL(e.Subquery))
		}
		vals := make([]string, len(e.Values))
		for i, v := range e.Values {
			vals[i] = formatExprSQL(v)
		}
		return fmt.Sprintf("(%s%s IN (%s))", formatExprSQL(e.Expr), negClause(e.Not), strings.Join(vals, ", "))
	case *parser.SubqueryExpr:
		if e.Exists {
			return "EXISTS (" + formatSelectSQL(e.Query) + ")"
		}
		return "(" + formatSelectSQL(e.Query) + ")"
	case *parser.CaseExpr:
		var sb strings.Builder
		sb.WriteString("CASE")
		if e.Arg != nil {
			sb.WriteString(" " + formatExprSQL(e.Arg))
		}
		for _, w := range e.Whens {
			sb.WriteString(" WHEN " + formatExprSQL(w.Cond) + " THEN " + formatExprSQL(w.Then))
		}
		if e.Else != nil {
			sb.WriteString(" ELSE " + formatExprSQL(e.Else))
		}
		return sb.String() + " END"
	case *parser.FuncCallExpr:
		var sb strings.Builder
		if e.Schema != "" {
			sb.WriteString(e.Schema)
			sb.WriteByte('.')
		}
		sb.WriteString(e.Name)
		sb.WriteByte('(')
		if e.IsStar {
			sb.WriteByte('*')
		} else {
			if e.Distinct {
				sb.WriteString("DISTINCT ")
			}
			for i, a := range e.Args {
				if i > 0 {
					sb.WriteString(", ")
				}
				sb.WriteString(formatExprSQL(a))
			}
		}
		sb.WriteByte(')')
		return sb.String()
	default:
		return "NULL"
	}
}

func negClause(not bool) string {
	if not {
		return " NOT"
	}
	return ""
}
