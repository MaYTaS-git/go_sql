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

func bindInExprCOW(e *parser.InExpr, params []any) (parser.Expression, bool, error) {
	ex, ec, err := bindExprCOW(e.Expr, params)
	if err != nil {
		return nil, false, err
	}
	vals, vc, err := bindExprSliceCOW(e.Values, params)
	if err != nil {
		return nil, false, err
	}
	if !ec && !vc {
		return e, false, nil
	}
	return &parser.InExpr{Expr: ex, Values: vals, Subquery: e.Subquery, Not: e.Not}, true, nil
}

func bindExprSliceCOW(src []parser.Expression, params []any) ([]parser.Expression, bool, error) {
	var out []parser.Expression
	for i, v := range src {
		bv, c, err := bindExprCOW(v, params)
		if err != nil {
			return nil, false, err
		}
		if c {
			if out == nil {
				out = make([]parser.Expression, len(src))
				copy(out, src[:i])
			}
			out[i] = bv
		} else if out != nil {
			out[i] = v
		}
	}
	if out == nil {
		return src, false, nil
	}
	return out, true, nil
}

func bindInsertStmt(s *parser.InsertStmt, params []any) (parser.Statement, error) {
	cp := *s
	changed := false
	valsCopied := false
	for i, row := range s.Values {
		rowCopied := false
		for j, ex := range row {
			bex, ec, err := bindExprCOW(ex, params)
			if err != nil {
				return nil, err
			}
			if ec {
				if !valsCopied {
					cp.Values = make([][]parser.Expression, len(s.Values))
					copy(cp.Values, s.Values)
					valsCopied = true
					changed = true
				}
				if !rowCopied {
					nr := make([]parser.Expression, len(row))
					copy(nr, row)
					cp.Values[i] = nr
					rowCopied = true
				}
				cp.Values[i][j] = bex
			}
		}
	}
	if s.OnConflict != nil {
		var uc parser.UpsertClause
		asCopied := false
		for i, a := range s.OnConflict.Assignments {
			bval, ac, err := bindExprCOW(a.Value, params)
			if err != nil {
				return nil, err
			}
			if ac {
				if !asCopied {
					uc = *s.OnConflict
					uc.Assignments = make([]parser.Assignment, len(s.OnConflict.Assignments))
					copy(uc.Assignments, s.OnConflict.Assignments)
					asCopied = true
					changed = true
				}
				uc.Assignments[i].Value = bval
			}
		}
		if asCopied {
			cp.OnConflict = &uc
		}
	}
	if !changed {
		return s, nil
	}
	return &cp, nil
}

func bindUpdateStmt(s *parser.UpdateStmt, params []any) (parser.Statement, error) {
	cp := *s
	changed := false
	asCopied := false
	for i, a := range s.Assignments {
		bval, ac, err := bindExprCOW(a.Value, params)
		if err != nil {
			return nil, err
		}
		if ac {
			if !asCopied {
				cp.Assignments = make([]parser.Assignment, len(s.Assignments))
				copy(cp.Assignments, s.Assignments)
				asCopied = true
				changed = true
			}
			cp.Assignments[i].Value = bval
		}
	}
	if s.Where != nil {
		w, wc, err := bindExprCOW(s.Where, params)
		if err != nil {
			return nil, err
		}
		if wc {
			cp.Where = w
			changed = true
		}
	}
	if !changed {
		return s, nil
	}
	return &cp, nil
}
