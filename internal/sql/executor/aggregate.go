package executor

import (
	"fmt"
	"strings"

	"gosql/internal/catalog"
	"gosql/internal/sql/parser"
)

// AggregateExecutor performs streaming grouped or scalar aggregations without buffering input rows.
type AggregateExecutor struct {
	child    Executor
	groupBy  []parser.Expression
	items    []parser.SelectItem
	having   parser.Expression
	schema   []catalog.Column
	compound *compoundAggPlan
	rows     [][]any
	pos      int
	chunk    *BatchChunk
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
		} else {
			colType = inferExprType(item.Expr, childSchema)
			if name == "" {
				name = fmt.Sprintf("col_%d", i+1)
			}
		}

		outSchema = append(outSchema, catalog.Column{
			ID:   uint32(i + 1),
			Name: name,
			Type: colType,
		})
	}

	return &AggregateExecutor{
		child:    child,
		groupBy:  groupBy,
		items:    items,
		having:   having,
		schema:   outSchema,
		compound: buildCompoundAggPlan(items, having, outSchema, childSchema),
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
	extra := 0
	if a.compound != nil {
		extra = len(a.compound.extraExprs)
	}
	states := make([]aggItemState, len(a.items)+extra)
	for i, item := range a.items {
		fn, ok := item.Expr.(*parser.FuncCallExpr)
		if !ok || !isAggregateFunc(fn.Name) {
			continue
		}
		states[i] = initSingleAggState(fn, childSchema)
	}
	if a.compound != nil {
		for j, fn := range a.compound.extraExprs {
			states[len(a.items)+j] = initSingleAggState(fn, childSchema)
		}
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
		outRow := finalizeGroupCompound(a.items, a.compound, childSchema, nil, states)
		a.rows = [][]any{outRow}
		return nil
	}

	if a.having != nil {
		a.having = rewriteHavingExpr(a.having, a.items, a.schema)
	}
	if a.compound == nil && !exprHasAggCall(a.having) {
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
		outRow, evalSchema, evalRow := finalizeGroupCompoundRow(a.items, a.compound, childSchema, grp.firstRow, grp.states)
		if a.having != nil {
			hExpr, hSchema, hRow := a.having, a.schema, outRow
			if a.compound != nil && a.compound.evalHaving != nil {
				hExpr, hSchema, hRow = a.compound.evalHaving, evalSchema, evalRow
			}
			res, err := EvalRow(hExpr, hSchema, hRow)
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
