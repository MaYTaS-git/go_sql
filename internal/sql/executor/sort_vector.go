package executor

import (
	"math"
	"slices"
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
	if s.topK <= 0 || len(s.orderBy) != 1 {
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

	desc := s.orderBy[0].Desc
	sqrtNormQ := math.Sqrt(InnerProduct(qVec, qVec))
	items := make([]topKFloatItem, 0, min(s.topK, 1024))
	var owned []*BatchChunk
	var seq uint64
	full, hasThresh := false, false
	var thresh float64

	better := func(a, b topKFloatItem) bool {
		if a.null != b.null {
			if desc {
				return !a.null
			}
			return a.null
		}
		if !a.null && a.key != b.key {
			if desc {
				return a.key > b.key
			}
			return a.key < b.key
		}
		return a.seq < b.seq
	}

	for {
		chunk, err := s.child.Next()
		if err != nil {
			freeOwnedChunks(owned)
			return true, err
		}
		if chunk == nil {
			break
		}
		cv := &chunk.Columns[colIdx]
		nulls := cv.Nulls
		vecs := cv.Vectors
		hasSel := chunk.HasSel
		selVec := chunk.SelVector
		n := chunk.Length
		for i := 0; i < n; i++ {
			actual := i
			if hasSel {
				actual = int(selVec[i])
			}
			var dist float64
			isNull := nulls[actual] || actual >= len(vecs) || len(vecs[actual]) == 0
			if !isNull {
				v := vecs[actual]
				switch metric {
				case MetricCosine:
					dist = CosineDistancePreNorm(v, qVec, sqrtNormQ)
				case MetricL2:
					dist = L2DistanceSquared(v, qVec)
				case MetricIP:
					dist = -InnerProduct(v, qVec)
				}
				if hasThresh {
					if desc {
						if dist <= thresh {
							seq++
							continue
						}
					} else if dist >= thresh {
						seq++
						continue
					}
				}
			} else if full && desc {
				seq++
				continue
			}
			cand := topKFloatItem{key: dist, seq: seq, null: isNull}
			seq++
			if full && !better(cand, items[0]) {
				continue
			}
			if len(items) < s.topK {
				var slot uint32
				owned, slot = appendChunkRowSlot(owned, schema, chunk, i, actual)
				cand.slot = slot
				items = append(items, cand)
				for c := len(items) - 1; c > 0; {
					p := (c - 1) >> 1
					if !better(items[p], items[c]) {
						break
					}
					items[p], items[c] = items[c], items[p]
					c = p
				}
				full = len(items) == s.topK
			} else {
				slot := items[0].slot
				copyChunkRowToSlot(owned[slot>>16], int(slot&0xFFFF), chunk, i, actual)
				cand.slot = slot
				items[0] = cand
				siftDownTopK(items, better)
			}
			hasThresh = full && !items[0].null
			if hasThresh {
				thresh = items[0].key
			}
		}
	}

	slices.SortFunc(items, func(a, b topKFloatItem) int {
		if better(a, b) {
			return -1
		}
		return 1
	})
	refs := make([]uint32, len(items))
	for i := range items {
		refs[i] = items[i].slot
	}
	s.ownedChunks = owned
	s.sortedRefs = refs
	return true, nil
}
