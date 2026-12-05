package executor

import (
	"fmt"
	"strings"

	"gosql/internal/catalog"
	"gosql/internal/sql/parser"
)

// AggregateExecutor performs streaming grouped or scalar aggregations without buffering input rows.
type AggregateExecutor struct {
	child   Executor
	groupBy []parser.Expression
	items   []parser.SelectItem
	having  parser.Expression
	schema  []catalog.Column
	rows    [][]any
	pos     int
	chunk   *BatchChunk
}

// NewAggregateExecutor creates a streaming aggregate execution operator.
func NewAggregateExecutor(child Executor, groupBy []parser.Expression, items []parser.SelectItem) *AggregateExecutor {
	return NewAggregateExecutorWithHaving(child, groupBy, items, nil)
}

// NewAggregateExecutorWithHaving creates an aggregate operator with optional HAVING predicate.
func NewAggregateExecutorWithHaving(child Executor, groupBy []parser.Expression, items []parser.SelectItem, having parser.Expression) *AggregateExecutor {
	childSchema := child.Schema()
	var outSchema []catalog.Column
	for i, item := range items {
		name := item.Alias
		colType := catalog.TypeInt64
		if fn, ok := item.Expr.(*parser.FuncCallExpr); ok {
			if name == "" {
				name = strings.ToLower(fn.Name)
			}
			switch strings.ToUpper(fn.Name) {
			case "SUM", "AVG":
				colType = catalog.TypeFloat64
			case "ARRAY_AGG":
				colType = catalog.TypeString
			case "COUNT":
				colType = catalog.TypeInt64
			case "MIN", "MAX":
				if len(fn.Args) > 0 {
					if cr, ok := fn.Args[0].(*parser.ColumnRefExpr); ok {
						if ci := resolveColumnIndex(childSchema, cr.Table, cr.Name); ci >= 0 {
							colType = childSchema[ci].Type
						}
					}
				}
			default:
				colType = inferExprType(item.Expr, childSchema)
			}
		} else if cr, ok := item.Expr.(*parser.ColumnRefExpr); ok {
			if name == "" {
				name = cr.Name
			}
			if ci := resolveColumnIndex(childSchema, cr.Table, cr.Name); ci >= 0 {
				colType = childSchema[ci].Type
			}
		} else if name == "" {
			name = fmt.Sprintf("col_%d", i+1)
		}

		outSchema = append(outSchema, catalog.Column{
			ID:   uint32(i + 1),
			Name: name,
			Type: colType,
		})
	}

	return &AggregateExecutor{
		child:   child,
		groupBy: groupBy,
		items:   items,
		having:  having,
		schema:  outSchema,
	}
}

func isAggregateFunc(name string) bool {
	switch strings.ToUpper(name) {
	case "COUNT", "SUM", "AVG", "MIN", "MAX", "ARRAY_AGG":
		return true
	default:
		return false
	}
}

func (a *AggregateExecutor) initGroupStates(childSchema []catalog.Column) []aggItemState {
	states := make([]aggItemState, len(a.items))
	for i, item := range a.items {
		fn, ok := item.Expr.(*parser.FuncCallExpr)
		if !ok || !isAggregateFunc(fn.Name) {
			continue
		}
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
		states[i] = st
	}
	return states
}

func (a *AggregateExecutor) Init() error {
	if err := a.child.Init(); err != nil {
		return err
	}
	a.rows = nil
	a.pos = 0
	childSchema := a.child.Schema()

	if len(a.groupBy) == 0 {
		states := a.initGroupStates(childSchema)
		rowBuf := make([]any, len(childSchema))
		for {
			chunk, err := a.child.Next()
			if err != nil {
				return err
			}
			if chunk == nil {
				break
			}
			a.accumulateScalarChunk(chunk, childSchema, states, rowBuf)
		}
		outRow := finalizeGroup(a.items, childSchema, nil, states)
		a.rows = [][]any{outRow}
		return nil
	}

	if a.having != nil {
		a.having = rewriteHavingExpr(a.having, a.items, a.schema)
	}
	if spec, ok := compileFastGroupSpec(a.groupBy, a.items, childSchema, a.schema); ok {
		tbl := newFastGroupTable(spec)
		for {
			chunk, err := a.child.Next()
			if err != nil {
				return err
			}
			if chunk == nil {
				break
			}
			tbl.accumulateChunk(chunk)
		}
		a.rows = tbl.materialize(a.having)
		return nil
	}

	groups := make(map[string]*aggGroup)
	groupOrder := make([]string, 0, 64)
	rowBuf := make([]any, len(childSchema))
	var keyBuf strings.Builder

	for {
		chunk, err := a.child.Next()
		if err != nil {
			return err
		}
		if chunk == nil {
			break
		}
		for r := 0; r < chunk.Length; r++ {
			chunk.GetRow(r, rowBuf)
			keyBuf.Reset()
			for _, gExpr := range a.groupBy {
				v, _ := EvalRow(gExpr, childSchema, rowBuf)
				keyBuf.WriteString(fmt.Sprintf("%v|", v))
			}
			key := keyBuf.String()
			grp, ok := groups[key]
			if !ok {
				rowCopy := make([]any, len(rowBuf))
				copy(rowCopy, rowBuf)
				CloneRowStrings(rowCopy)
				grp = &aggGroup{
					firstRow: rowCopy,
					states:   a.initGroupStates(childSchema),
				}
				groups[key] = grp
				groupOrder = append(groupOrder, key)
			}
			for si := range grp.states {
				st := &grp.states[si]
				if st.fnName == "" {
					continue
				}
				if st.fnName == "COUNT" && (st.isStar || st.argExpr == nil) {
					st.count++
					continue
				}
				v, err := EvalRow(st.argExpr, childSchema, rowBuf)
				if err == nil {
					accumulateValue(st, v)
				}
			}
		}
	}

	for _, key := range groupOrder {
		grp := groups[key]
		outRow := finalizeGroup(a.items, childSchema, grp.firstRow, grp.states)
		if a.having != nil {
			res, err := EvalRow(a.having, a.schema, outRow)
			if err != nil {
				continue
			}
			b, ok := toBool(res)
			if !ok || !b {
				continue
			}
		}
		a.rows = append(a.rows, outRow)
	}
	return nil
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

func (a *AggregateExecutor) Schema() []catalog.Column { return a.schema }

func (a *AggregateExecutor) Next() (*BatchChunk, error) {
	if a.pos >= len(a.rows) {
		return nil, nil
	}
	if a.chunk == nil {
		a.chunk = AllocChunk(a.schema)
	} else {
		a.chunk.Reset()
	}
	for a.pos < len(a.rows) && a.chunk.Length < a.chunk.Capacity {
		a.chunk.AppendRow(a.rows[a.pos])
		a.pos++
	}
	return a.chunk, nil
}

func (a *AggregateExecutor) Close() error {
	if a.chunk != nil {
		FreeChunk(a.chunk)
		a.chunk = nil
	}
	return a.child.Close()
}
