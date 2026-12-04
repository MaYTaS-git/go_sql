package planner

import "gosql/internal/sql/parser"

func walkStmtParams(stmt parser.Statement, fn func(int)) {
	switch s := stmt.(type) {
	case *parser.SelectStmt:
		walkExprParams(s.Where, fn)
		walkExprParams(s.Having, fn)
		walkExprParams(s.Limit, fn)
		walkExprParams(s.Offset, fn)
		for _, it := range s.Items {
			walkExprParams(it.Expr, fn)
		}
		for _, o := range s.OrderBy {
			walkExprParams(o.Expr, fn)
		}
	case *parser.InsertStmt:
		for _, r := range s.Values {
			for _, ex := range r {
				walkExprParams(ex, fn)
			}
		}
		if s.OnConflict != nil {
			for _, a := range s.OnConflict.Assignments {
				walkExprParams(a.Value, fn)
			}
		}
	case *parser.UpdateStmt:
		for _, a := range s.Assignments {
			walkExprParams(a.Value, fn)
		}
		walkExprParams(s.Where, fn)
	case *parser.DeleteStmt:
		walkExprParams(s.Where, fn)
	}
}

func walkExprParams(expr parser.Expression, fn func(int)) {
	if expr == nil {
		return
	}
	switch e := expr.(type) {
	case *parser.ParamExpr:
		fn(e.Index)
	case *parser.BinaryOpExpr:
		walkExprParams(e.Left, fn)
		walkExprParams(e.Right, fn)
	case *parser.UnaryOpExpr:
		walkExprParams(e.Expr, fn)
	case *parser.CastExpr:
		walkExprParams(e.Expr, fn)
	case *parser.AnyAllExpr:
		walkExprParams(e.Left, fn)
		walkExprParams(e.Right, fn)
	case *parser.IsNullExpr:
		walkExprParams(e.Expr, fn)
	case *parser.BetweenExpr:
		walkExprParams(e.Expr, fn)
		walkExprParams(e.Low, fn)
		walkExprParams(e.High, fn)
	case *parser.InExpr:
		walkExprParams(e.Expr, fn)
		for _, v := range e.Values {
			walkExprParams(v, fn)
		}
	case *parser.FuncCallExpr:
		for _, a := range e.Args {
			walkExprParams(a, fn)
		}
	case *parser.ArrayExpr:
		for _, el := range e.Elements {
			walkExprParams(el, fn)
		}
	}
}
