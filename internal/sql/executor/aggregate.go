package executor

import (
	"fmt"
	"strings"

	"gosql/internal/catalog"
	"gosql/internal/sql/parser"
)

// AggregateExecutor performs grouped or scalar aggregations (COUNT, SUM, AVG, MIN, MAX).
type AggregateExecutor struct {
	child   Executor
	groupBy []parser.Expression
	items   []parser.SelectItem
	schema  []catalog.Column
	rows    [][]any
	pos     int
	chunk   *BatchChunk
}

// NewAggregateExecutor creates an aggregate execution operator.
func NewAggregateExecutor(child Executor, groupBy []parser.Expression, items []parser.SelectItem) *AggregateExecutor {
	var outSchema []catalog.Column
	for i, item := range items {
		name := item.Alias
		if name == "" {
			if fn, ok := item.Expr.(*parser.FuncCallExpr); ok {
				name = strings.ToLower(fn.Name)
			} else {
				name = fmt.Sprintf("col_%d", i+1)
			}
		}
		outSchema = append(outSchema, catalog.Column{
			ID:   uint32(i + 1),
			Name: name,
			Type: catalog.TypeInt64,
		})
	}

	return &AggregateExecutor{
		child:   child,
		groupBy: groupBy,
		items:   items,
		schema:  outSchema,
	}
}

func (a *AggregateExecutor) Init() error {
	if err := a.child.Init(); err != nil {
		return err
	}
	a.rows = nil
	a.pos = 0

	childSchema := a.child.Schema()
	var allChildRows [][]any
	for {
		chunk, err := a.child.Next()
		if err != nil {
			return err
		}
		if chunk == nil {
			break
		}
		for i := 0; i < chunk.Length; i++ {
			row := make([]any, len(childSchema))
			chunk.GetRow(i, row)
			allChildRows = append(allChildRows, row)
		}
	}

	// Compute scalar aggregate (single row output when no GROUP BY)
	if len(a.groupBy) == 0 {
		outRow := make([]any, len(a.items))
		for i, item := range a.items {
			outRow[i] = a.computeAgg(item.Expr, childSchema, allChildRows)
		}
		a.rows = [][]any{outRow}
		return nil
	}

	// Group-By aggregation
	groups := make(map[string][][]any)
	for _, row := range allChildRows {
		key := ""
		for _, grpExpr := range a.groupBy {
			v, _ := EvalRow(grpExpr, childSchema, row)
			key += fmt.Sprintf("%v|", v)
		}
		groups[key] = append(groups[key], row)
	}

	for _, groupRows := range groups {
		outRow := make([]any, len(a.items))
		for i, item := range a.items {
			outRow[i] = a.computeAgg(item.Expr, childSchema, groupRows)
		}
		a.rows = append(a.rows, outRow)
	}

	return nil
}

func (a *AggregateExecutor) computeAgg(expr parser.Expression, schema []catalog.Column, rows [][]any) any {
	fn, ok := expr.(*parser.FuncCallExpr)
	if !ok {
		// Non-aggregate item (e.g. group-by column)
		if len(rows) > 0 {
			v, _ := EvalRow(expr, schema, rows[0])
			return v
		}
		return nil
	}

	fnName := strings.ToUpper(fn.Name)
	switch fnName {
	case "COUNT":
		if fn.IsStar || len(fn.Args) == 0 {
			return int64(len(rows))
		}
		count := int64(0)
		for _, row := range rows {
			v, err := EvalRow(fn.Args[0], schema, row)
			if err == nil && v != nil {
				count++
			}
		}
		return count

	case "SUM":
		var sum float64
		hasVal := false
		for _, row := range rows {
			v, err := EvalRow(fn.Args[0], schema, row)
			if err == nil && v != nil {
				if f, ok := toFloat64(v); ok {
					sum += f
					hasVal = true
				}
			}
		}
		if !hasVal {
			return nil
		}
		return sum

	case "AVG":
		var sum float64
		count := int64(0)
		for _, row := range rows {
			v, err := EvalRow(fn.Args[0], schema, row)
			if err == nil && v != nil {
				if f, ok := toFloat64(v); ok {
					sum += f
					count++
				}
			}
		}
		if count == 0 {
			return nil
		}
		return sum / float64(count)

	case "MIN":
		var minVal any
		for _, row := range rows {
			v, err := EvalRow(fn.Args[0], schema, row)
			if err == nil && v != nil {
				if minVal == nil || compareValues(v, minVal) < 0 {
					minVal = v
				}
			}
		}
		return minVal

	case "MAX":
		var maxVal any
		for _, row := range rows {
			v, err := EvalRow(fn.Args[0], schema, row)
			if err == nil && v != nil {
				if maxVal == nil || compareValues(v, maxVal) > 0 {
					maxVal = v
				}
			}
		}
		return maxVal

	default:
		return nil
	}
}

func (a *AggregateExecutor) Schema() []catalog.Column {
	return a.schema
}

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
