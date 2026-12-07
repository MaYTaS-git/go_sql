package cluster

import (
	"fmt"

	"gosql/internal/sql/parser"
)

// expandExprSubqueries materializes IN (SELECT ...) and scalar/EXISTS subqueries across shards into literal expressions.
func (c *Coordinator) expandExprSubqueries(db string, expr parser.Expression, readHLC uint64) (parser.Expression, bool, error) {
	if expr == nil {
		return nil, false, nil
	}
	switch e := expr.(type) {
	case *parser.InExpr:
		subExpr, subCh, err := c.expandExprSubqueries(db, e.Expr, readHLC)
		if err != nil {
			return nil, false, err
		}
		if e.Subquery == nil {
			if !subCh {
				return expr, false, nil
			}
			cp := *e
			cp.Expr = subExpr
			return &cp, true, nil
		}
		res, err := c.handleClusterSelect(db, "", e.Subquery, readHLC)
		if err != nil {
			return nil, false, err
		}
		if len(res.Rows) == 0 {
			return &parser.LiteralExpr{Value: e.Not}, true, nil
		}
		vals := make([]parser.Expression, 0, len(res.Rows))
		for _, r := range res.Rows {
			if len(r) > 0 {
				vals = append(vals, &parser.LiteralExpr{Value: r[0]})
			}
		}
		return &parser.InExpr{Expr: subExpr, Values: vals, Not: e.Not}, true, nil

	case *parser.SubqueryExpr:
		res, err := c.handleClusterSelect(db, "", e.Query, readHLC)
		if err != nil {
			return nil, false, err
		}
		if e.Exists {
			return &parser.LiteralExpr{Value: len(res.Rows) > 0}, true, nil
		}
		if len(res.Rows) == 0 {
			return &parser.LiteralExpr{Value: nil}, true, nil
		}
		if len(res.Rows) > 1 {
			return nil, false, fmt.Errorf("more than one row returned by a subquery used as an expression")
		}
		return &parser.LiteralExpr{Value: res.Rows[0][0]}, true, nil

	case *parser.BinaryOpExpr:
		l, lc, err := c.expandExprSubqueries(db, e.Left, readHLC)
		if err != nil {
			return nil, false, err
		}
		r, rc, err := c.expandExprSubqueries(db, e.Right, readHLC)
		if err != nil {
			return nil, false, err
		}
		if !lc && !rc {
			return expr, false, nil
		}
		return &parser.BinaryOpExpr{Left: l, Op: e.Op, Right: r}, true, nil

	case *parser.UnaryOpExpr:
		sub, ch, err := c.expandExprSubqueries(db, e.Expr, readHLC)
		if err != nil || !ch {
			return expr, false, err
		}
		return &parser.UnaryOpExpr{Op: e.Op, Expr: sub}, true, nil

	case *parser.BetweenExpr:
		ex, ec, err := c.expandExprSubqueries(db, e.Expr, readHLC)
		if err != nil {
			return nil, false, err
		}
		lo, lc, err := c.expandExprSubqueries(db, e.Low, readHLC)
		if err != nil {
			return nil, false, err
		}
		hi, hc, err := c.expandExprSubqueries(db, e.High, readHLC)
		if err != nil {
			return nil, false, err
		}
		if !ec && !lc && !hc {
			return expr, false, nil
		}
		return &parser.BetweenExpr{Expr: ex, Low: lo, High: hi, Not: e.Not}, true, nil

	case *parser.IsNullExpr:
		sub, ch, err := c.expandExprSubqueries(db, e.Expr, readHLC)
		if err != nil || !ch {
			return expr, false, err
		}
		return &parser.IsNullExpr{Expr: sub, Not: e.Not}, true, nil

	case *parser.CastExpr:
		sub, ch, err := c.expandExprSubqueries(db, e.Expr, readHLC)
		if err != nil || !ch {
			return expr, false, err
		}
		return &parser.CastExpr{Expr: sub, TargetType: e.TargetType}, true, nil

	default:
		return expr, false, nil
	}
}
