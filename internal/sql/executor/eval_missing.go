package executor

import (
	"gosql/internal/catalog"
	"gosql/internal/sql/parser"
)

func findMissingColInExpr(expr parser.Expression, schema []catalog.Column) string {
	if expr == nil || len(schema) == 0 {
		return ""
	}
	switch e := expr.(type) {
	case *parser.ColumnRefExpr:
		if e.Name == "*" {
			return ""
		}
		if resolveColumnIndex(schema, e.Table, e.Name) < 0 {
			return e.Name
		}
	case *parser.BinaryOpExpr:
		if m := findMissingColInExpr(e.Left, schema); m != "" {
			return m
		}
		return findMissingColInExpr(e.Right, schema)
	case *parser.UnaryOpExpr:
		return findMissingColInExpr(e.Expr, schema)
	case *parser.CastExpr:
		return findMissingColInExpr(e.Expr, schema)
	case *parser.IsNullExpr:
		return findMissingColInExpr(e.Expr, schema)
	case *parser.BetweenExpr:
		if m := findMissingColInExpr(e.Expr, schema); m != "" {
			return m
		}
		if m := findMissingColInExpr(e.Low, schema); m != "" {
			return m
		}
		return findMissingColInExpr(e.High, schema)
	case *parser.InExpr:
		if m := findMissingColInExpr(e.Expr, schema); m != "" {
			return m
		}
		for _, v := range e.Values {
			if m := findMissingColInExpr(v, schema); m != "" {
				return m
			}
		}
	case *parser.ArrayExpr:
		for _, el := range e.Elements {
			if m := findMissingColInExpr(el, schema); m != "" {
				return m
			}
		}
	case *parser.CaseExpr:
		if m := findMissingColInExpr(e.Arg, schema); m != "" {
			return m
		}
		for _, w := range e.Whens {
			if m := findMissingColInExpr(w.Cond, schema); m != "" {
				return m
			}
			if m := findMissingColInExpr(w.Then, schema); m != "" {
				return m
			}
		}
		return findMissingColInExpr(e.Else, schema)
	case *parser.FuncCallExpr:
		for _, a := range e.Args {
			if m := findMissingColInExpr(a, schema); m != "" {
				return m
			}
		}
	}
	return ""
}
