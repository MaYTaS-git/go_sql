package executor

import (
	"fmt"
	"math"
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
		if st.argCol >= 0 && !st.distinct && (st.fnName == "SUM" || st.fnName == "AVG" || st.fnName == "COUNT") {
			cv := &chunk.Columns[st.argCol]
			if !chunk.HasSel && (cv.Type == catalog.TypeFloat64 || cv.Type == catalog.TypeFloat32) {
				vals, nulls := cv.Float64s, cv.Nulls
				for i := range n {
					if !nulls[i] {
						st.sum += vals[i]
						st.count++
						st.hasSum = true
					}
				}
				continue
			}
			if !chunk.HasSel && (cv.Type == catalog.TypeInt64 || cv.Type == catalog.TypeInt32 || cv.Type == catalog.TypeInt16) {
				vals, nulls := cv.Int64s, cv.Nulls
				var intSum int64
				for i := range n {
					if !nulls[i] {
						intSum += vals[i]
						st.count++
						st.hasSum = true
					}
				}
				st.sum += float64(intSum)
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
	out := make([]any, len(items))
	for i, item := range items {
		st := &states[i]
		if st.fnName == "" {
			if firstRow != nil {
				out[i], _ = EvalRow(item.Expr, childSchema, firstRow)
			}
			continue
		}
		switch st.fnName {
		case "COUNT":
			out[i] = st.count
		case "SUM":
			if !st.hasSum {
				out[i] = nil
			} else if !math.IsNaN(st.sum) {
				out[i] = st.sum
			}
		case "AVG":
			if st.count == 0 {
				out[i] = nil
			} else {
				out[i] = st.sum / float64(st.count)
			}
		case "MIN":
			out[i] = st.minVal
		case "MAX":
			out[i] = st.maxVal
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
			out[i] = sb.String()
		}
	}
	return out
}
