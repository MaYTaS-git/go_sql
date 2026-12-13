package planner

import (
	"fmt"

	"gosql/internal/sql/parser"
)

// MaxParamIndex returns the highest $N parameter placeholder index referenced in stmt.
func MaxParamIndex(stmt parser.Statement) int {
	maxIdx := 0
	walkStmtParams(stmt, func(idx int) {
		if idx > maxIdx {
			maxIdx = idx
		}
	})
	return maxIdx
}

// BindStatementParams returns a copy-on-write cloned Statement with ParamExpr nodes replaced by LiteralExprs.
func BindStatementParams(stmt parser.Statement, params []any) (parser.Statement, error) {
	if len(params) == 0 && MaxParamIndex(stmt) == 0 {
		return stmt, nil
	}
	return bindStmt(stmt, params)
}

func bindStmt(stmt parser.Statement, params []any) (parser.Statement, error) {
	switch s := stmt.(type) {
	case *parser.SelectStmt:
		return bindSelectStmt(s, params)
	case *parser.InsertStmt:
		return bindInsertStmt(s, params)
	case *parser.UpdateStmt:
		return bindUpdateStmt(s, params)
	case *parser.DeleteStmt:
		if s.Where == nil {
			return s, nil
		}
		w, changed, err := bindExprCOW(s.Where, params)
		if err != nil {
			return nil, err
		}
		if !changed {
			return s, nil
		}
		cp := *s
		cp.Where = w
		return &cp, nil
	default:
		return stmt, nil
	}
}

func bindSelectStmt(s *parser.SelectStmt, params []any) (parser.Statement, error) {
	cp := *s
	changed := false
	var err error
	if s.Where != nil {
		var wc bool
		if cp.Where, wc, err = bindExprCOW(s.Where, params); err != nil {
			return nil, err
		}
		changed = changed || wc
	}
	if s.Having != nil {
		var hc bool
		if cp.Having, hc, err = bindExprCOW(s.Having, params); err != nil {
			return nil, err
		}
		changed = changed || hc
	}
	if s.Limit != nil {
		var lc bool
		if cp.Limit, lc, err = bindExprCOW(s.Limit, params); err != nil {
			return nil, err
		}
		changed = changed || lc
	}
	if s.Offset != nil {
		var oc bool
		if cp.Offset, oc, err = bindExprCOW(s.Offset, params); err != nil {
			return nil, err
		}
		changed = changed || oc
	}
	if len(s.Items) > 0 {
		itemsCopied := false
		for i, it := range s.Items {
			if it.Expr == nil {
				continue
			}
			ex, ic, err := bindExprCOW(it.Expr, params)
			if err != nil {
				return nil, err
			}
			if ic {
				if !itemsCopied {
					cp.Items = make([]parser.SelectItem, len(s.Items))
					copy(cp.Items, s.Items)
					itemsCopied = true
					changed = true
				}
				cp.Items[i].Expr = ex
			}
		}
	}
	if len(s.OrderBy) > 0 {
		ordCopied := false
		for i, o := range s.OrderBy {
			if o.Expr == nil {
				continue
			}
			ex, oc, err := bindExprCOW(o.Expr, params)
			if err != nil {
				return nil, err
			}
			if oc {
				if !ordCopied {
					cp.OrderBy = make([]parser.OrderByItem, len(s.OrderBy))
					copy(cp.OrderBy, s.OrderBy)
					ordCopied = true
					changed = true
				}
				cp.OrderBy[i].Expr = ex
			}
		}
	}
	if len(s.Joins) > 0 {
		joinCopied := false
		for i, j := range s.Joins {
			if j.On == nil {
				continue
			}
			on, jc, err := bindExprCOW(j.On, params)
			if err != nil {
				return nil, err
			}
			if jc {
				if !joinCopied {
					cp.Joins = make([]parser.JoinClause, len(s.Joins))
					copy(cp.Joins, s.Joins)
					joinCopied = true
					changed = true
				}
				cp.Joins[i].On = on
			}
		}
	}
	if !changed {
		return s, nil
	}
	return &cp, nil
}

func bindExprCOW(expr parser.Expression, params []any) (parser.Expression, bool, error) {
	if expr == nil {
		return nil, false, nil
	}
	switch e := expr.(type) {
	case *parser.ParamExpr:
		if e.Index < 1 || e.Index > len(params) {
			return nil, false, fmt.Errorf("there is no parameter $%d", e.Index)
		}
		return &parser.LiteralExpr{Value: params[e.Index-1]}, true, nil
	case *parser.BinaryOpExpr:
		l, lc, err := bindExprCOW(e.Left, params)
		if err != nil {
			return nil, false, err
		}
		r, rc, err := bindExprCOW(e.Right, params)
		if err != nil {
			return nil, false, err
		}
		if !lc && !rc {
			return expr, false, nil
		}
		return &parser.BinaryOpExpr{Left: l, Op: e.Op, Right: r}, true, nil
	case *parser.UnaryOpExpr:
		sub, c, err := bindExprCOW(e.Expr, params)
		if err != nil || !c {
			return expr, false, err
		}
		return &parser.UnaryOpExpr{Op: e.Op, Expr: sub}, true, nil
	case *parser.CastExpr:
		sub, c, err := bindExprCOW(e.Expr, params)
		if err != nil || !c {
			return expr, false, err
		}
		return &parser.CastExpr{Expr: sub, TargetType: e.TargetType}, true, nil
	case *parser.AnyAllExpr:
		l, lc, err := bindExprCOW(e.Left, params)
		if err != nil {
			return nil, false, err
		}
		r, rc, err := bindExprCOW(e.Right, params)
		if err != nil {
			return nil, false, err
		}
		if !lc && !rc {
			return expr, false, nil
		}
		return &parser.AnyAllExpr{Left: l, Op: e.Op, Right: r, IsAll: e.IsAll}, true, nil
	case *parser.IsNullExpr:
		sub, c, err := bindExprCOW(e.Expr, params)
		if err != nil || !c {
			return expr, false, err
		}
		return &parser.IsNullExpr{Expr: sub, Not: e.Not}, true, nil
	case *parser.BetweenExpr:
		ex, ec, err := bindExprCOW(e.Expr, params)
		if err != nil {
			return nil, false, err
		}
		lo, lc, err := bindExprCOW(e.Low, params)
		if err != nil {
			return nil, false, err
		}
		hi, hc, err := bindExprCOW(e.High, params)
		if err != nil {
			return nil, false, err
		}
		if !ec && !lc && !hc {
			return expr, false, nil
		}
		return &parser.BetweenExpr{Expr: ex, Low: lo, High: hi, Not: e.Not}, true, nil
	case *parser.InExpr:
		return bindInExprCOW(e, params)
	case *parser.FuncCallExpr:
		args, copied, err := bindExprSliceCOW(e.Args, params)
		if err != nil || !copied {
			return expr, false, err
		}
		return &parser.FuncCallExpr{Schema: e.Schema, Name: e.Name, Distinct: e.Distinct, Args: args, IsStar: e.IsStar}, true, nil
	case *parser.ArrayExpr:
		elems, copied, err := bindExprSliceCOW(e.Elements, params)
		if err != nil || !copied {
			return expr, false, err
		}
		return &parser.ArrayExpr{Elements: elems}, true, nil
	default:
		return expr, false, nil
	}
}
