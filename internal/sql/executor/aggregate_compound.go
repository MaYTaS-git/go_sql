package executor

import (
	"fmt"
	"strings"

	"gosql/internal/catalog"
	"gosql/internal/sql/parser"
)

type compoundAggPlan struct {
	evalItems  []parser.SelectItem
	evalHaving parser.Expression
	extraCols  []catalog.Column
	extraExprs []*parser.FuncCallExpr
}

func buildCompoundAggPlan(items []parser.SelectItem, having parser.Expression, outSchema, childSchema []catalog.Column) *compoundAggPlan {
	var plan *compoundAggPlan
	ensure := func() {
		if plan == nil {
			cloned := make([]parser.SelectItem, len(items))
			copy(cloned, items)
			plan = &compoundAggPlan{evalItems: cloned}
		}
	}
	for i, it := range items {
		if fn, ok := it.Expr.(*parser.FuncCallExpr); ok && isAggregateFunc(fn.Name) {
			continue
		}
		if !exprHasAggCall(it.Expr) {
			continue
		}
		ensure()
		plan.evalItems[i].Expr = plan.rewriteExpr(it.Expr, childSchema)
	}
	if having != nil {
		rw := rewriteHavingExpr(having, items, outSchema)
		if exprHasAggCall(rw) {
			ensure()
			plan.evalHaving = plan.rewriteExpr(rw, childSchema)
		}
	}
	return plan
}

func (p *compoundAggPlan) rewriteExpr(expr parser.Expression, childSchema []catalog.Column) parser.Expression {
	if expr == nil {
		return nil
	}
	switch e := expr.(type) {
	case *parser.FuncCallExpr:
		if isAggregateFunc(e.Name) {
			idx := len(p.extraExprs)
			p.extraExprs = append(p.extraExprs, e)
			name := fmt.Sprintf("__cagg_%d", idx)
			dt := inferAggFuncType(e, childSchema)
			p.extraCols = append(p.extraCols, catalog.Column{Name: name, Type: dt})
			return &parser.ColumnRefExpr{Name: name}
		}
		args := make([]parser.Expression, len(e.Args))
		for i, a := range e.Args {
			args[i] = p.rewriteExpr(a, childSchema)
		}
		cp := *e
		cp.Args = args
		return &cp
	case *parser.BinaryOpExpr:
		return &parser.BinaryOpExpr{
			Left:  p.rewriteExpr(e.Left, childSchema),
			Op:    e.Op,
			Right: p.rewriteExpr(e.Right, childSchema),
		}
	case *parser.UnaryOpExpr:
		return &parser.UnaryOpExpr{Op: e.Op, Expr: p.rewriteExpr(e.Expr, childSchema)}
	case *parser.CastExpr:
		return &parser.CastExpr{Expr: p.rewriteExpr(e.Expr, childSchema), TargetType: e.TargetType}
	case *parser.CaseExpr:
		whens := make([]parser.CaseWhen, len(e.Whens))
		for i, w := range e.Whens {
			whens[i] = parser.CaseWhen{
				Cond: p.rewriteExpr(w.Cond, childSchema),
				Then: p.rewriteExpr(w.Then, childSchema),
			}
		}
		return &parser.CaseExpr{
			Arg:   p.rewriteExpr(e.Arg, childSchema),
			Whens: whens,
			Else:  p.rewriteExpr(e.Else, childSchema),
		}
	case *parser.IsNullExpr:
		return &parser.IsNullExpr{Expr: p.rewriteExpr(e.Expr, childSchema), Not: e.Not}
	case *parser.BetweenExpr:
		return &parser.BetweenExpr{
			Expr: p.rewriteExpr(e.Expr, childSchema),
			Low:  p.rewriteExpr(e.Low, childSchema),
			High: p.rewriteExpr(e.High, childSchema),
			Not:  e.Not,
		}
	}
	return expr
}

func exprHasAggCall(expr parser.Expression) bool {
	if expr == nil {
		return false
	}
	switch e := expr.(type) {
	case *parser.FuncCallExpr:
		if isAggregateFunc(e.Name) {
			return true
		}
		for _, a := range e.Args {
			if exprHasAggCall(a) {
				return true
			}
		}
	case *parser.BinaryOpExpr:
		return exprHasAggCall(e.Left) || exprHasAggCall(e.Right)
	case *parser.UnaryOpExpr:
		return exprHasAggCall(e.Expr)
	case *parser.CastExpr:
		return exprHasAggCall(e.Expr)
	case *parser.IsNullExpr:
		return exprHasAggCall(e.Expr)
	case *parser.BetweenExpr:
		return exprHasAggCall(e.Expr) || exprHasAggCall(e.Low) || exprHasAggCall(e.High)
	case *parser.CaseExpr:
		if exprHasAggCall(e.Arg) || exprHasAggCall(e.Else) {
			return true
		}
		for _, w := range e.Whens {
			if exprHasAggCall(w.Cond) || exprHasAggCall(w.Then) {
				return true
			}
		}
	}
	return false
}

func inferAggFuncType(fn *parser.FuncCallExpr, childSchema []catalog.Column) catalog.DataType {
	switch strings.ToUpper(fn.Name) {
	case "COUNT":
		return catalog.TypeInt64
	case "SUM", "AVG":
		return catalog.TypeFloat64
	case "ARRAY_AGG":
		return catalog.TypeString
	case "MIN", "MAX":
		if len(fn.Args) > 0 {
			if cr, ok := fn.Args[0].(*parser.ColumnRefExpr); ok {
				if ci := resolveColumnIndex(childSchema, cr.Table, cr.Name); ci >= 0 {
					return childSchema[ci].Type
				}
			}
		}
	}
	return catalog.TypeFloat64
}

func evalAggStateValue(st *aggItemState) any {
	switch st.fnName {
	case "COUNT":
		return st.count
	case "SUM":
		if !st.hasSum || st.sum != st.sum {
			return nil
		}
		return st.sum
	case "AVG":
		if st.count == 0 {
			return nil
		}
		return st.sum / float64(st.count)
	case "MIN":
		return st.minVal
	case "MAX":
		return st.maxVal
	case "ARRAY_AGG":
		var sb strings.Builder
		sb.WriteByte('{')
		for ai, av := range st.arrVals {
			if ai > 0 {
				sb.WriteByte(',')
			}
			sb.WriteString(fmt.Sprintf("%v", av))
		}
		sb.WriteByte('}')
		return sb.String()
	}
	return nil
}

func initSingleAggState(fn *parser.FuncCallExpr, childSchema []catalog.Column) aggItemState {
	st := aggItemState{
		fnName:   strings.ToUpper(fn.Name),
		isStar:   fn.IsStar,
		distinct: fn.Distinct,
		argCol:   -1,
	}
	if len(fn.Args) > 0 {
		st.argExpr = fn.Args[0]
		if cr, ok := fn.Args[0].(*parser.ColumnRefExpr); ok {
			st.argCol = resolveColumnIndex(childSchema, cr.Table, cr.Name)
		}
	}
	if st.distinct {
		st.seen = make(map[string]struct{})
	}
	return st
}

func rewriteHavingExpr(expr parser.Expression, items []parser.SelectItem, outSchema []catalog.Column) parser.Expression {
	if expr == nil {
		return nil
	}
	switch e := expr.(type) {
	case *parser.FuncCallExpr:
		for i, it := range items {
			if fn, ok := it.Expr.(*parser.FuncCallExpr); ok && i < len(outSchema) && sameFuncCall(fn, e) {
				return &parser.ColumnRefExpr{Name: outSchema[i].Name}
			}
		}
		return expr
	case *parser.BinaryOpExpr:
		return &parser.BinaryOpExpr{
			Left:  rewriteHavingExpr(e.Left, items, outSchema),
			Op:    e.Op,
			Right: rewriteHavingExpr(e.Right, items, outSchema),
		}
	case *parser.UnaryOpExpr:
		return &parser.UnaryOpExpr{Op: e.Op, Expr: rewriteHavingExpr(e.Expr, items, outSchema)}
	default:
		return expr
	}
}

func sameFuncCall(a, b *parser.FuncCallExpr) bool {
	if !strings.EqualFold(a.Name, b.Name) || a.IsStar != b.IsStar || len(a.Args) != len(b.Args) {
		return false
	}
	for i := range a.Args {
		ca, okA := a.Args[i].(*parser.ColumnRefExpr)
		cb, okB := b.Args[i].(*parser.ColumnRefExpr)
		if !okA || !okB || !strings.EqualFold(ca.Name, cb.Name) {
			return false
		}
	}
	return true
}
