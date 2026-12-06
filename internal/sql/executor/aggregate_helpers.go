package executor

import (
	"fmt"
	"strings"

	"gosql/internal/catalog"
	"gosql/internal/sql/parser"
)

type aggItemState struct {
	fnName   string
	isStar   bool
	distinct bool
	argExpr  parser.Expression
	argCol   int
	count    int64
	sum      float64
	hasSum   bool
	minVal   any
	maxVal   any
	arrVals  []any
	seen     map[string]struct{}
}

type aggGroup struct {
	firstRow []any
	states   []aggItemState
}

func (a *AggregateExecutor) accumulateScalarChunk(chunk *BatchChunk, schema []catalog.Column, states []aggItemState, rowBuf []any) {
	n := chunk.Length
	for si := range states {
		st := &states[si]
		if st.fnName == "" {
			continue
		}
		if st.fnName == "COUNT" && (st.isStar || st.argExpr == nil) {
			st.count += int64(n)
			continue
		}
		if st.argCol >= 0 && !st.distinct && (st.fnName == "SUM" || st.fnName == "AVG" || st.fnName == "COUNT" || st.fnName == "MIN" || st.fnName == "MAX") {
			cv := &chunk.Columns[st.argCol]
			if cv.Type == catalog.TypeFloat64 || cv.Type == catalog.TypeFloat32 ||
				cv.Type == catalog.TypeInt64 || cv.Type == catalog.TypeInt32 || cv.Type == catalog.TypeInt16 ||
				cv.Type == catalog.TypeString || cv.Type == catalog.TypeJSON || cv.Type == catalog.TypeUUID {
				accumulateTypedCol(st, cv.Type, cv.Nulls, cv.Int64s, cv.Float64s, cv.Strings, chunk.SelVector[:n], chunk.HasSel, n)
				continue
			}
		}
		for i := range n {
			chunk.GetRow(i, rowBuf)
			v, err := EvalRow(st.argExpr, schema, rowBuf)
			if err == nil {
				accumulateValue(st, v)
			}
		}
	}
}

func accumulateValue(st *aggItemState, v any) {
	if v == nil {
		return
	}
	if st.distinct {
		k := fmt.Sprintf("%T:%v", v, v)
		if _, exists := st.seen[k]; exists {
			return
		}
		st.seen[k] = struct{}{}
	}
	switch st.fnName {
	case "COUNT":
		st.count++
	case "SUM", "AVG":
		if f, ok := toFloat64(v); ok {
			st.sum += f
			st.count++
			st.hasSum = true
		}
	case "MIN":
		if st.minVal == nil || compareValues(v, st.minVal) < 0 {
			if s, ok := v.(string); ok {
				v = strings.Clone(s)
			}
			st.minVal = v
		}
	case "MAX":
		if st.maxVal == nil || compareValues(v, st.maxVal) > 0 {
			if s, ok := v.(string); ok {
				v = strings.Clone(s)
			}
			st.maxVal = v
		}
	case "ARRAY_AGG":
		if s, ok := v.(string); ok {
			v = strings.Clone(s)
		}
		st.arrVals = append(st.arrVals, v)
	}
}

func finalizeGroup(items []parser.SelectItem, childSchema []catalog.Column, firstRow []any, states []aggItemState) []any {
	return finalizeGroupCompound(items, nil, childSchema, firstRow, states)
}

func finalizeGroupCompound(items []parser.SelectItem, comp *compoundAggPlan, childSchema []catalog.Column, firstRow []any, states []aggItemState) []any {
	out, _, _ := finalizeGroupCompoundRow(items, comp, childSchema, firstRow, states)
	return out
}

func finalizeGroupCompoundRow(items []parser.SelectItem, comp *compoundAggPlan, childSchema []catalog.Column, firstRow []any, states []aggItemState) ([]any, []catalog.Column, []any) {
	evalItems := items
	evalSchema := childSchema
	evalRow := firstRow
	if comp != nil && len(comp.extraCols) > 0 {
		evalItems = comp.evalItems
		evalSchema = make([]catalog.Column, 0, len(childSchema)+len(comp.extraCols))
		evalSchema = append(evalSchema, childSchema...)
		evalSchema = append(evalSchema, comp.extraCols...)
		evalRow = make([]any, len(childSchema)+len(comp.extraCols))
		copy(evalRow, firstRow)
		for j := range comp.extraCols {
			evalRow[len(childSchema)+j] = evalAggStateValue(&states[len(items)+j])
		}
	}

	out := make([]any, len(items))
	for i, item := range evalItems {
		st := &states[i]
		if st.fnName == "" {
			if evalRow != nil || comp != nil {
				out[i], _ = EvalRow(item.Expr, evalSchema, evalRow)
			}
			continue
		}
		out[i] = evalAggStateValue(st)
	}
	return out, evalSchema, evalRow
}
