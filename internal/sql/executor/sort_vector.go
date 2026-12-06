package executor

import (
	"math"
	"strings"

	"gosql/internal/catalog"
	"gosql/internal/sql/parser"
)

// ExtractVectorOrderExpr inspects an ORDER BY item for a vector distance expression: col <op> const_vec.
func ExtractVectorOrderExpr(expr parser.Expression) (col *parser.ColumnRefExpr, metric VectorMetric, qVec []float64, ok bool) {
	if bin, isBin := expr.(*parser.BinaryOpExpr); isBin {
		switch bin.Op {
		case "<=>":
			metric = MetricCosine
		case "<->":
			metric = MetricL2
		case "<#>":
			metric = MetricIP
		default:
			return nil, 0, nil, false
		}
		if c, isCol := bin.Left.(*parser.ColumnRefExpr); isCol {
			if q, qOK := evalConstVec(bin.Right); qOK {
				return c, metric, q, true
			}
		} else if c, isCol := bin.Right.(*parser.ColumnRefExpr); isCol {
			if q, qOK := evalConstVec(bin.Left); qOK {
				return c, metric, q, true
			}
		}
		return nil, 0, nil, false
	}
	if fn, isFn := expr.(*parser.FuncCallExpr); isFn && len(fn.Args) == 2 {
		switch strings.ToUpper(fn.Name) {
		case "COSINE_DISTANCE":
			metric = MetricCosine
		case "L2_DISTANCE":
			metric = MetricL2
		case "INNER_PRODUCT":
			metric = MetricIP
		default:
			return nil, 0, nil, false
		}
		if c, isCol := fn.Args[0].(*parser.ColumnRefExpr); isCol {
			if q, qOK := evalConstVec(fn.Args[1]); qOK {
				return c, metric, q, true
			}
		}
	}
	return nil, 0, nil, false
}

func evalConstVec(expr parser.Expression) ([]float64, bool) {
	if vl, ok := expr.(*parser.VectorLiteralExpr); ok && len(vl.Values) > 0 {
		return vl.Values, true
	}
	lit, ok := expr.(*parser.LiteralExpr)
	if !ok {
		return nil, false
	}
	vec, err := ToVector(lit.Value)
	if err != nil || len(vec) == 0 {
		return nil, false
	}
	return vec, true
}

func (s *SortExecutor) initVectorTopK(schema []catalog.Column) (bool, error) {
	if s.topK <= 0 || len(s.orderBy) != 1 || s.orderBy[0].Desc {
		return false, nil
	}
	colRef, metric, qVec, ok := ExtractVectorOrderExpr(s.orderBy[0].Expr)
	if !ok {
		return false, nil
	}
	colIdx := resolveColumnIndex(schema, colRef.Table, colRef.Name)
	if colIdx < 0 || schema[colIdx].Type != catalog.TypeVector {
		return false, nil
	}

	sqrtNormQ := math.Sqrt(InnerProduct(qVec, qVec))
	items := make([]sortItem, 0, min(s.topK, 1024))
	better := func(a, b sortItem) bool { return typedBetter(a, b, catalog.TypeFloat64, false) }
	var seq uint64

	for {
		chunk, err := s.child.Next()
		if err != nil {
			return true, err
		}
		if chunk == nil {
			break
		}
		cv := &chunk.Columns[colIdx]
		for i := 0; i < chunk.Length; i++ {
			actual := i
			if chunk.HasSel {
				actual = int(chunk.SelVector[i])
			}
			var dist float64
			isNull := cv.Nulls[actual] || actual >= len(cv.Vectors) || len(cv.Vectors[actual]) == 0
			if !isNull {
				v := cv.Vectors[actual]
				switch metric {
				case MetricCosine:
					dist = CosineDistancePreNorm(v, qVec, sqrtNormQ)
				case MetricL2:
					dist = L2DistanceSquared(v, qVec)
				case MetricIP:
					dist = -InnerProduct(v, qVec)
				}
			}
			cand := sortItem{keyF: dist, isNull: isNull, seq: seq}
			seq++
			if len(items) == s.topK && !better(cand, items[0]) {
				continue
			}
			row := make([]any, len(schema))
			chunk.GetRow(i, row)
			CloneRowStrings(row)
			cand.row = row
			if len(items) < s.topK {
				items = append(items, cand)
				siftUpHeap(items, len(items)-1, better)
			} else {
				items[0] = cand
				siftDownHeap(items, 0, better)
			}
		}
	}

	sortDist := func(i, j sortItem) int {
		if c := cmpTypedSortItem(i, j, catalog.TypeFloat64, false); c != 0 {
			return c
		}
		if i.seq < j.seq {
			return -1
		}
		return 1
	}
	// Small K heap output sort.
	for i := 0; i < len(items); i++ {
		for j := i + 1; j < len(items); j++ {
			if sortDist(items[j], items[i]) < 0 {
				items[i], items[j] = items[j], items[i]
			}
		}
	}
	s.allRows = make([][]any, len(items))
	for i := range items {
		s.allRows[i] = items[i].row
	}
	return true, nil
}
