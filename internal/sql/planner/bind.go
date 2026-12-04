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

// BindStatementParams returns a shallow-cloned Statement with ParamExpr nodes replaced by LiteralExprs.
func BindStatementParams(stmt parser.Statement, params []any) (parser.Statement, error) {
	if len(params) == 0 && MaxParamIndex(stmt) == 0 {
		return stmt, nil
	}
	return bindStmt(stmt, params)
}

func bindStmt(stmt parser.Statement, params []any) (parser.Statement, error) {
	switch s := stmt.(type) {
	case *parser.SelectStmt:
		cp := *s
		var err error
		if s.Where != nil {
			if cp.Where, err = bindExpr(s.Where, params); err != nil {
				return nil, err
			}
		}
		if s.Having != nil {
			if cp.Having, err = bindExpr(s.Having, params); err != nil {
				return nil, err
			}
		}
		if s.Limit != nil {
			if cp.Limit, err = bindExpr(s.Limit, params); err != nil {
				return nil, err
			}
		}
		if s.Offset != nil {
			if cp.Offset, err = bindExpr(s.Offset, params); err != nil {
				return nil, err
			}
		}
		if len(s.Items) > 0 {
			cp.Items = make([]parser.SelectItem, len(s.Items))
			for i, it := range s.Items {
				cp.Items[i] = it
				if it.Expr != nil {
					if cp.Items[i].Expr, err = bindExpr(it.Expr, params); err != nil {
						return nil, err
					}
				}
			}
		}
		if len(s.OrderBy) > 0 {
			cp.OrderBy = make([]parser.OrderByItem, len(s.OrderBy))
			for i, o := range s.OrderBy {
				cp.OrderBy[i] = o
				if o.Expr != nil {
					if cp.OrderBy[i].Expr, err = bindExpr(o.Expr, params); err != nil {
						return nil, err
					}
				}
			}
		}
		if len(s.Joins) > 0 {
			cp.Joins = make([]parser.JoinClause, len(s.Joins))
			for i, j := range s.Joins {
				cp.Joins[i] = j
				if j.On != nil {
					if cp.Joins[i].On, err = bindExpr(j.On, params); err != nil {
						return nil, err
					}
				}
			}
		}
		return &cp, nil

	case *parser.InsertStmt:
		cp := *s
		cp.Values = make([][]parser.Expression, len(s.Values))
		for i, row := range s.Values {
			cp.Values[i] = make([]parser.Expression, len(row))
			for j, ex := range row {
				var err error
				if cp.Values[i][j], err = bindExpr(ex, params); err != nil {
					return nil, err
				}
			}
		}
		if s.OnConflict != nil {
			uc := *s.OnConflict
			uc.Assignments = make([]parser.Assignment, len(s.OnConflict.Assignments))
			for i, a := range s.OnConflict.Assignments {
				uc.Assignments[i] = a
				var err error
				if uc.Assignments[i].Value, err = bindExpr(a.Value, params); err != nil {
					return nil, err
				}
			}
			cp.OnConflict = &uc
		}
		return &cp, nil

	case *parser.UpdateStmt:
		cp := *s
		cp.Assignments = make([]parser.Assignment, len(s.Assignments))
		for i, a := range s.Assignments {
			cp.Assignments[i] = a
			var err error
			if cp.Assignments[i].Value, err = bindExpr(a.Value, params); err != nil {
				return nil, err
			}
		}
		if s.Where != nil {
			var err error
			if cp.Where, err = bindExpr(s.Where, params); err != nil {
				return nil, err
			}
		}
		return &cp, nil

	case *parser.DeleteStmt:
		cp := *s
		if s.Where != nil {
			var err error
			if cp.Where, err = bindExpr(s.Where, params); err != nil {
				return nil, err
			}
		}
		return &cp, nil

	default:
		return stmt, nil
	}
}

func bindExpr(expr parser.Expression, params []any) (parser.Expression, error) {
	if expr == nil {
		return nil, nil
	}
	switch e := expr.(type) {
	case *parser.ParamExpr:
		if e.Index < 1 || e.Index > len(params) {
			return nil, fmt.Errorf("there is no parameter $%d", e.Index)
		}
		return &parser.LiteralExpr{Value: params[e.Index-1]}, nil
	case *parser.BinaryOpExpr:
		l, err := bindExpr(e.Left, params)
		if err != nil {
			return nil, err
		}
		r, err := bindExpr(e.Right, params)
		if err != nil {
			return nil, err
		}
		return &parser.BinaryOpExpr{Left: l, Op: e.Op, Right: r}, nil
	case *parser.UnaryOpExpr:
		sub, err := bindExpr(e.Expr, params)
		if err != nil {
			return nil, err
		}
		return &parser.UnaryOpExpr{Op: e.Op, Expr: sub}, nil
	case *parser.CastExpr:
		sub, err := bindExpr(e.Expr, params)
		if err != nil {
			return nil, err
		}
		return &parser.CastExpr{Expr: sub, TargetType: e.TargetType}, nil
	case *parser.AnyAllExpr:
		l, err := bindExpr(e.Left, params)
		if err != nil {
			return nil, err
		}
		r, err := bindExpr(e.Right, params)
		if err != nil {
			return nil, err
		}
		return &parser.AnyAllExpr{Left: l, Op: e.Op, Right: r, IsAll: e.IsAll}, nil
	case *parser.IsNullExpr:
		sub, err := bindExpr(e.Expr, params)
		if err != nil {
			return nil, err
		}
		return &parser.IsNullExpr{Expr: sub, Not: e.Not}, nil
	case *parser.BetweenExpr:
		ex, err := bindExpr(e.Expr, params)
		if err != nil {
			return nil, err
		}
		lo, err := bindExpr(e.Low, params)
		if err != nil {
			return nil, err
		}
		hi, err := bindExpr(e.High, params)
		if err != nil {
			return nil, err
		}
		return &parser.BetweenExpr{Expr: ex, Low: lo, High: hi, Not: e.Not}, nil
	case *parser.InExpr:
		ex, err := bindExpr(e.Expr, params)
		if err != nil {
			return nil, err
		}
		vals := make([]parser.Expression, len(e.Values))
		for i, v := range e.Values {
			if vals[i], err = bindExpr(v, params); err != nil {
				return nil, err
			}
		}
		return &parser.InExpr{Expr: ex, Values: vals, Subquery: e.Subquery, Not: e.Not}, nil
	case *parser.FuncCallExpr:
		args := make([]parser.Expression, len(e.Args))
		for i, a := range e.Args {
			var err error
			if args[i], err = bindExpr(a, params); err != nil {
				return nil, err
			}
		}
		return &parser.FuncCallExpr{Schema: e.Schema, Name: e.Name, Distinct: e.Distinct, Args: args, IsStar: e.IsStar}, nil
	case *parser.ArrayExpr:
		elems := make([]parser.Expression, len(e.Elements))
		for i, el := range e.Elements {
			var err error
			if elems[i], err = bindExpr(el, params); err != nil {
				return nil, err
			}
		}
		return &parser.ArrayExpr{Elements: elems}, nil
	default:
		return expr, nil
	}
}
