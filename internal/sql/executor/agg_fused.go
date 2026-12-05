package executor

import (
	"strings"

	"gosql/internal/catalog"
)

func bMask(b bool) uint64 {
	if b {
		return ^uint64(0)
	}
	return 0
}

func sumFloat64Unroll8(vals []float64) float64 {
	n := len(vals)
	var s0, s1, s2, s3, s4, s5, s6, s7 float64
	i := 0
	for ; i+8 <= n; i += 8 {
		w := vals[i : i+8 : i+8]
		s0 += w[0]
		s1 += w[1]
		s2 += w[2]
		s3 += w[3]
		s4 += w[4]
		s5 += w[5]
		s6 += w[6]
		s7 += w[7]
	}
	for ; i < n; i++ {
		s0 += vals[i]
	}
	return ((s0 + s1) + (s2 + s3)) + ((s4 + s5) + (s6 + s7))
}

func sumInt64Unroll8(vals []int64) int64 {
	n := len(vals)
	var s0, s1, s2, s3, s4, s5, s6, s7 int64
	i := 0
	for ; i+8 <= n; i += 8 {
		w := vals[i : i+8 : i+8]
		s0 += w[0]
		s1 += w[1]
		s2 += w[2]
		s3 += w[3]
		s4 += w[4]
		s5 += w[5]
		s6 += w[6]
		s7 += w[7]
	}
	for ; i < n; i++ {
		s0 += vals[i]
	}
	return ((s0 + s1) + (s2 + s3)) + ((s4 + s5) + (s6 + s7))
}

func accumulateDirectFromCacheOpt(c cachedChunk, schema []catalog.Column, states []aggItemState) {
	n := c.Length
	if n <= 0 {
		return
	}
	for si := range states {
		st := &states[si]
		if st.fnName == "" {
			continue
		}
		if st.fnName == "COUNT" && (st.isStar || st.argExpr == nil) {
			st.count += int64(n)
			continue
		}
		if st.argCol < 0 || st.argCol >= len(c.Cols) {
			continue
		}
		col := c.Cols[st.argCol]
		dt := schema[st.argCol].Type
		z := col.Zone
		if z.Computed {
			if z.AllNull {
				continue
			}
			switch st.fnName {
			case "COUNT":
				if !z.AnyNull {
					st.count += int64(n)
					continue
				}
			case "MIN":
				mergeZoneMin(st, dt, z)
				continue
			case "MAX":
				mergeZoneMax(st, dt, z)
				continue
			case "SUM", "AVG":
				if !z.AnyNull {
					if dt == catalog.TypeFloat64 || dt == catalog.TypeFloat32 {
						st.sum += sumFloat64Unroll8(col.Float64s[:n])
						st.count += int64(n)
						st.hasSum = true
						continue
					}
					if dt == catalog.TypeInt64 || dt == catalog.TypeInt32 || dt == catalog.TypeInt16 {
						st.sum += float64(sumInt64Unroll8(col.Int64s[:n]))
						st.count += int64(n)
						st.hasSum = true
						continue
					}
				}
			}
		}
		accumulateTypedCol(st, dt, col.Nulls, col.Int64s, col.Float64s, col.Strings, nil, false, n)
	}
}

func mergeZoneMin(st *aggItemState, dt catalog.DataType, z colZoneStats) {
	switch dt {
	case catalog.TypeInt64, catalog.TypeInt32, catalog.TypeInt16, catalog.TypeTimestamp:
		if st.minVal == nil || z.MinI < st.minVal.(int64) {
			st.minVal = z.MinI
		}
	case catalog.TypeFloat64, catalog.TypeFloat32:
		if st.minVal == nil || z.MinF < st.minVal.(float64) {
			st.minVal = z.MinF
		}
	case catalog.TypeString, catalog.TypeJSON, catalog.TypeUUID:
		if st.minVal == nil || z.MinS < st.minVal.(string) {
			st.minVal = strings.Clone(z.MinS)
		}
	}
}

func mergeZoneMax(st *aggItemState, dt catalog.DataType, z colZoneStats) {
	switch dt {
	case catalog.TypeInt64, catalog.TypeInt32, catalog.TypeInt16, catalog.TypeTimestamp:
		if st.maxVal == nil || z.MaxI > st.maxVal.(int64) {
			st.maxVal = z.MaxI
		}
	case catalog.TypeFloat64, catalog.TypeFloat32:
		if st.maxVal == nil || z.MaxF > st.maxVal.(float64) {
			st.maxVal = z.MaxF
		}
	case catalog.TypeString, catalog.TypeJSON, catalog.TypeUUID:
		if st.maxVal == nil || z.MaxS > st.maxVal.(string) {
			st.maxVal = strings.Clone(z.MaxS)
		}
	}
}

// tryFusedFilterAggCache runs a branchless single-pass fused filter+aggregate over raw chunk vectors
// when all filter/aggregate columns contain no NULLs (proven via chunk Zone Maps).
func tryFusedFilterAggCache(c cachedChunk, pred VectorPredicate, schema []catalog.Column, states []aggItemState) bool {
	n := c.Length
	if n <= 0 || pred == nil {
		return false
	}
	aggCol, aggFloat, aggInt, countOnly, supported := analyzeFusedStates(c, schema, states)
	if !supported {
		return false
	}

	switch k := pred.(type) {
	case *float64CompareKernel:
		if k.colIdx < 0 || k.colIdx >= len(c.Cols) {
			return false
		}
		fc := c.Cols[k.colIdx]
		if !fc.Zone.Computed || fc.Zone.AnyNull || len(fc.Float64s) < n {
			return false
		}
		fVals := fc.Float64s[:n]
		if countOnly {
			cnt := fusedCountFloat(fVals, k.op, k.target)
			applyFusedCountOnly(states, cnt)
			return true
		}
		ac := c.Cols[aggCol]
		if aggFloat && len(ac.Float64s) >= n {
			sum, cnt := fusedSumFloatOnFloat(fVals, k.op, k.target, ac.Float64s[:n])
			applyFusedSumCount(states, sum, cnt)
			return true
		}
		if aggInt && len(ac.Int64s) >= n {
			sum, cnt := fusedSumIntOnFloat(fVals, k.op, k.target, ac.Int64s[:n])
			applyFusedSumCount(states, float64(sum), cnt)
			return true
		}
	case *int64CompareKernel:
		if k.colIdx < 0 || k.colIdx >= len(c.Cols) {
			return false
		}
		ic := c.Cols[k.colIdx]
		if !ic.Zone.Computed || ic.Zone.AnyNull || len(ic.Int64s) < n {
			return false
		}
		iVals := ic.Int64s[:n]
		if countOnly {
			cnt := fusedCountInt(iVals, k.op, k.target)
			applyFusedCountOnly(states, cnt)
			return true
		}
		ac := c.Cols[aggCol]
		if aggFloat && len(ac.Float64s) >= n {
			sum, cnt := fusedSumFloatOnInt(iVals, k.op, k.target, ac.Float64s[:n])
			applyFusedSumCount(states, sum, cnt)
			return true
		}
		if aggInt && len(ac.Int64s) >= n {
			sum, cnt := fusedSumIntOnInt(iVals, k.op, k.target, ac.Int64s[:n])
			applyFusedSumCount(states, float64(sum), cnt)
			return true
		}
	}
	return false
}

func analyzeFusedStates(c cachedChunk, schema []catalog.Column, states []aggItemState) (aggCol int, isFloat, isInt, countOnly, ok bool) {
	aggCol = -1
	hasNonStarCount := false
	hasSumAvg := false
	for si := range states {
		st := &states[si]
		if st.fnName == "" {
			continue
		}
		switch st.fnName {
		case "COUNT":
			if !st.isStar && st.argExpr != nil {
				if st.argCol < 0 || st.argCol >= len(c.Cols) || !c.Cols[st.argCol].Zone.Computed || c.Cols[st.argCol].Zone.AnyNull {
					return 0, false, false, false, false
				}
				hasNonStarCount = true
			}
		case "SUM", "AVG":
			if st.argCol < 0 || st.argCol >= len(c.Cols) || !c.Cols[st.argCol].Zone.Computed || c.Cols[st.argCol].Zone.AnyNull {
				return 0, false, false, false, false
			}
			if aggCol >= 0 && aggCol != st.argCol {
				return 0, false, false, false, false
			}
			dt := schema[st.argCol].Type
			if dt == catalog.TypeFloat64 || dt == catalog.TypeFloat32 {
				isFloat = true
			} else if dt == catalog.TypeInt64 || dt == catalog.TypeInt32 || dt == catalog.TypeInt16 {
				isInt = true
			} else {
				return 0, false, false, false, false
			}
			aggCol = st.argCol
			hasSumAvg = true
		default:
			return 0, false, false, false, false
		}
	}
	_ = hasNonStarCount
	return aggCol, isFloat, isInt, !hasSumAvg, true
}

func applyFusedCountOnly(states []aggItemState, cnt int64) {
	if cnt == 0 {
		return
	}
	for si := range states {
		if states[si].fnName == "COUNT" {
			states[si].count += cnt
		}
	}
}

func applyFusedSumCount(states []aggItemState, sum float64, cnt int64) {
	if cnt == 0 {
		return
	}
	for si := range states {
		switch states[si].fnName {
		case "COUNT":
			states[si].count += cnt
		case "SUM", "AVG":
			states[si].sum += sum
			states[si].count += cnt
			states[si].hasSum = true
		}
	}
}
