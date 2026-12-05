package executor

import "math"

func evalChunkZoneMap(pred VectorPredicate, c cachedChunk) ZoneDecision {
	if pred == nil {
		return ZoneMatchAll
	}
	switch k := pred.(type) {
	case *int64CompareKernel:
		if k.colIdx < 0 || k.colIdx >= len(c.Cols) {
			return ZoneMixed
		}
		return evalOrderedZone(c.Cols[k.colIdx].Zone, k.op, k.target, true)
	case *float64CompareKernel:
		if k.colIdx < 0 || k.colIdx >= len(c.Cols) || math.IsNaN(k.target) {
			return ZoneMixed
		}
		z := c.Cols[k.colIdx].Zone
		if !z.Computed {
			return ZoneMixed
		}
		if z.AllNull {
			return ZoneSkipAll
		}
		return evalOrderedZoneCmp(z.AnyNull, z.MinF, z.MaxF, k.op, k.target)
	case *stringCompareKernel:
		if k.colIdx < 0 || k.colIdx >= len(c.Cols) {
			return ZoneMixed
		}
		z := c.Cols[k.colIdx].Zone
		if !z.Computed {
			return ZoneMixed
		}
		if z.AllNull {
			return ZoneSkipAll
		}
		return evalOrderedZoneCmp(z.AnyNull, z.MinS, z.MaxS, k.op, k.target)
	case *boolCompareKernel:
		if k.colIdx < 0 || k.colIdx >= len(c.Cols) {
			return ZoneMixed
		}
		z := c.Cols[k.colIdx].Zone
		if !z.Computed {
			return ZoneMixed
		}
		if z.AllNull {
			return ZoneSkipAll
		}
		want := int64(0)
		if k.target {
			want = 1
		}
		if want < z.MinI || want > z.MaxI {
			return ZoneSkipAll
		}
		if !z.AnyNull && z.MinI == want && z.MaxI == want {
			return ZoneMatchAll
		}
		return ZoneMixed
	case *andVectorKernel:
		d1 := evalChunkZoneMap(k.left, c)
		if d1 == ZoneSkipAll {
			return ZoneSkipAll
		}
		d2 := evalChunkZoneMap(k.right, c)
		if d2 == ZoneSkipAll {
			return ZoneSkipAll
		}
		if d1 == ZoneMatchAll && d2 == ZoneMatchAll {
			return ZoneMatchAll
		}
		return ZoneMixed
	case *orVectorKernel:
		d1 := evalChunkZoneMap(k.left, c)
		if d1 == ZoneMatchAll {
			return ZoneMatchAll
		}
		d2 := evalChunkZoneMap(k.right, c)
		if d2 == ZoneMatchAll {
			return ZoneMatchAll
		}
		if d1 == ZoneSkipAll && d2 == ZoneSkipAll {
			return ZoneSkipAll
		}
		return ZoneMixed
	}
	return ZoneMixed
}

func evalOrderedZone(z colZoneStats, op string, target int64, _ bool) ZoneDecision {
	if !z.Computed {
		return ZoneMixed
	}
	if z.AllNull {
		return ZoneSkipAll
	}
	return evalOrderedZoneCmp(z.AnyNull, z.MinI, z.MaxI, op, target)
}

func evalOrderedZoneCmp[T int64 | float64 | string](anyNull bool, minV, maxV T, op string, target T) ZoneDecision {
	switch op {
	case ">":
		if maxV <= target {
			return ZoneSkipAll
		}
		if !anyNull && minV > target {
			return ZoneMatchAll
		}
	case ">=":
		if maxV < target {
			return ZoneSkipAll
		}
		if !anyNull && minV >= target {
			return ZoneMatchAll
		}
	case "<":
		if minV >= target {
			return ZoneSkipAll
		}
		if !anyNull && maxV < target {
			return ZoneMatchAll
		}
	case "<=":
		if minV > target {
			return ZoneSkipAll
		}
		if !anyNull && maxV <= target {
			return ZoneMatchAll
		}
	case "=", "==":
		if target < minV || target > maxV {
			return ZoneSkipAll
		}
		if !anyNull && minV == target && maxV == target {
			return ZoneMatchAll
		}
	case "!=", "<>":
		if minV == target && maxV == target {
			return ZoneSkipAll
		}
		if !anyNull && (target < minV || target > maxV) {
			return ZoneMatchAll
		}
	}
	return ZoneMixed
}
