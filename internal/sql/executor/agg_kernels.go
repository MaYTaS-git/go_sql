package executor

import (
	"strings"

	"gosql/internal/catalog"
)

func accumulateTypedCol(
	st *aggItemState,
	dt catalog.DataType,
	nulls []bool,
	ints []int64,
	floats []float64,
	strs []string,
	sel []uint16,
	hasSel bool,
	n int,
) {
	switch st.fnName {
	case "COUNT":
		if !hasSel {
			for i := 0; i < n; i++ {
				if !nulls[i] {
					st.count++
				}
			}
		} else {
			for i := 0; i < n; i++ {
				if !nulls[sel[i]] {
					st.count++
				}
			}
		}
	case "SUM", "AVG":
		if dt == catalog.TypeFloat64 || dt == catalog.TypeFloat32 {
			if !hasSel {
				for i := 0; i < n; i++ {
					if !nulls[i] {
						st.sum += floats[i]
						st.count++
						st.hasSum = true
					}
				}
			} else {
				for i := 0; i < n; i++ {
					idx := sel[i]
					if !nulls[idx] {
						st.sum += floats[idx]
						st.count++
						st.hasSum = true
					}
				}
			}
		} else if dt == catalog.TypeInt64 || dt == catalog.TypeInt32 || dt == catalog.TypeInt16 {
			var s int64
			if !hasSel {
				for i := 0; i < n; i++ {
					if !nulls[i] {
						s += ints[i]
						st.count++
						st.hasSum = true
					}
				}
			} else {
				for i := 0; i < n; i++ {
					idx := sel[i]
					if !nulls[idx] {
						s += ints[idx]
						st.count++
						st.hasSum = true
					}
				}
			}
			st.sum += float64(s)
		}
	case "MIN":
		accumulateMinCol(st, dt, nulls, ints, floats, strs, sel, hasSel, n)
	case "MAX":
		accumulateMaxCol(st, dt, nulls, ints, floats, strs, sel, hasSel, n)
	}
}

func accumulateMinCol(st *aggItemState, dt catalog.DataType, nulls []bool, ints []int64, floats []float64, strs []string, sel []uint16, hasSel bool, n int) {
	switch dt {
	case catalog.TypeInt64, catalog.TypeInt32, catalog.TypeInt16, catalog.TypeTimestamp:
		best, has := int64(0), false
		if st.minVal != nil {
			best, has = st.minVal.(int64), true
		}
		for i := 0; i < n; i++ {
			idx := i
			if hasSel {
				idx = int(sel[i])
			}
			if !nulls[idx] && (!has || ints[idx] < best) {
				best, has = ints[idx], true
			}
		}
		if has {
			st.minVal = best
		}
	case catalog.TypeFloat64, catalog.TypeFloat32:
		best, has := 0.0, false
		if st.minVal != nil {
			best, has = st.minVal.(float64), true
		}
		for i := 0; i < n; i++ {
			idx := i
			if hasSel {
				idx = int(sel[i])
			}
			if !nulls[idx] && (!has || floats[idx] < best) {
				best, has = floats[idx], true
			}
		}
		if has {
			st.minVal = best
		}
	case catalog.TypeString, catalog.TypeJSON, catalog.TypeUUID:
		best, has := "", false
		if st.minVal != nil {
			best, has = st.minVal.(string), true
		}
		changed := false
		for i := 0; i < n; i++ {
			idx := i
			if hasSel {
				idx = int(sel[i])
			}
			if !nulls[idx] && (!has || strs[idx] < best) {
				best, has, changed = strs[idx], true, true
			}
		}
		if changed {
			st.minVal = strings.Clone(best)
		}
	}
}

func accumulateMaxCol(st *aggItemState, dt catalog.DataType, nulls []bool, ints []int64, floats []float64, strs []string, sel []uint16, hasSel bool, n int) {
	switch dt {
	case catalog.TypeInt64, catalog.TypeInt32, catalog.TypeInt16, catalog.TypeTimestamp:
		best, has := int64(0), false
		if st.maxVal != nil {
			best, has = st.maxVal.(int64), true
		}
		for i := 0; i < n; i++ {
			idx := i
			if hasSel {
				idx = int(sel[i])
			}
			if !nulls[idx] && (!has || ints[idx] > best) {
				best, has = ints[idx], true
			}
		}
		if has {
			st.maxVal = best
		}
	case catalog.TypeFloat64, catalog.TypeFloat32:
		best, has := 0.0, false
		if st.maxVal != nil {
			best, has = st.maxVal.(float64), true
		}
		for i := 0; i < n; i++ {
			idx := i
			if hasSel {
				idx = int(sel[i])
			}
			if !nulls[idx] && (!has || floats[idx] > best) {
				best, has = floats[idx], true
			}
		}
		if has {
			st.maxVal = best
		}
	case catalog.TypeString, catalog.TypeJSON, catalog.TypeUUID:
		best, has := "", false
		if st.maxVal != nil {
			best, has = st.maxVal.(string), true
		}
		changed := false
		for i := 0; i < n; i++ {
			idx := i
			if hasSel {
				idx = int(sel[i])
			}
			if !nulls[idx] && (!has || strs[idx] > best) {
				best, has, changed = strs[idx], true, true
			}
		}
		if changed {
			st.maxVal = strings.Clone(best)
		}
	}
}
