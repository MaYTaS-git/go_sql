package executor

import (
	"math"
	"unsafe"

	"gosql/internal/catalog"
)

// colZoneStats stores per-chunk min/max/null bounds for metadata pruning and O(1) aggregates.
type colZoneStats struct {
	Computed bool
	AnyNull  bool
	AllNull  bool
	MinI     int64
	MaxI     int64
	MinF     float64
	MaxF     float64
	MinS     string
	MaxS     string
}

// ZoneDecision classifies whether a chunk's Zone Map guarantees full skip, full match, or mixed rows.
type ZoneDecision uint8

const (
	ZoneMixed ZoneDecision = iota
	ZoneSkipAll
	ZoneMatchAll
)

func computeChunkZoneStats(c *cachedChunk) {
	n := c.Length
	if n <= 0 {
		return
	}
	for ci := range c.Cols {
		cv := &c.Cols[ci]
		if len(cv.Nulls) < n {
			cv.Zone = colZoneStats{}
			continue
		}
		anyNull := false
		allNull := true
		for i := 0; i < n; i++ {
			if cv.Nulls[i] {
				anyNull = true
			} else {
				allNull = false
			}
		}
		if allNull {
			cv.Zone = colZoneStats{Computed: true, AnyNull: true, AllNull: true}
			continue
		}
		z := colZoneStats{Computed: true, AnyNull: anyNull, AllNull: false}
		if len(cv.Int64s) >= n {
			var minV, maxV int64
			has := false
			if !anyNull {
				minV, maxV, has = cv.Int64s[0], cv.Int64s[0], true
				for i := 1; i < n; i++ {
					v := cv.Int64s[i]
					if v < minV {
						minV = v
					}
					if v > maxV {
						maxV = v
					}
				}
			} else {
				for i := 0; i < n; i++ {
					if !cv.Nulls[i] {
						v := cv.Int64s[i]
						if !has || v < minV {
							minV = v
						}
						if !has || v > maxV {
							maxV = v
						}
						has = true
					}
				}
			}
			z.MinI, z.MaxI = minV, maxV
		} else if len(cv.Float64s) >= n {
			var minV, maxV float64
			has := false
			valid := true
			if !anyNull {
				v0 := cv.Float64s[0]
				if math.IsNaN(v0) {
					valid = false
				} else {
					minV, maxV, has = v0, v0, true
					for i := 1; i < n; i++ {
						v := cv.Float64s[i]
						if math.IsNaN(v) {
							valid = false
							break
						}
						if v < minV {
							minV = v
						}
						if v > maxV {
							maxV = v
						}
					}
				}
			} else {
				for i := 0; i < n; i++ {
					if !cv.Nulls[i] {
						v := cv.Float64s[i]
						if math.IsNaN(v) {
							valid = false
							break
						}
						if !has || v < minV {
							minV = v
						}
						if !has || v > maxV {
							maxV = v
						}
						has = true
					}
				}
			}
			if !valid || !has {
				z.Computed = false
			} else {
				z.MinF, z.MaxF = minV, maxV
			}
		} else if len(cv.Bools) >= n {
			minB, maxB := int64(1), int64(0)
			for i := 0; i < n; i++ {
				if !cv.Nulls[i] {
					if cv.Bools[i] {
						maxB = 1
					} else {
						minB = 0
					}
				}
			}
			z.MinI, z.MaxI = minB, maxB
		} else if len(cv.Strings) >= n {
			var minS, maxS string
			has := false
			for i := 0; i < n; i++ {
				if !cv.Nulls[i] {
					v := cv.Strings[i]
					if !has || v < minS {
						minS = v
					}
					if !has || v > maxS {
						maxS = v
					}
					has = true
				}
			}
			z.MinS, z.MaxS = minS, maxS
		} else {
			z.Computed = false
		}
		cv.Zone = z
	}
}

func freezeTailChunk(tail *cachedChunk) cachedChunk {
	n := tail.Length
	cols := make([]cachedColVec, len(tail.Cols))
	for i := range tail.Cols {
		src := &tail.Cols[i]
		dst := cachedColVec{Nulls: make([]bool, n)}
		copy(dst.Nulls, src.Nulls[:n])
		if src.Bools != nil {
			dst.Bools = make([]bool, n)
			copy(dst.Bools, src.Bools[:n])
		} else if src.Int64s != nil {
			dst.Int64s = make([]int64, n)
			copy(dst.Int64s, src.Int64s[:n])
		} else if src.Float64s != nil {
			dst.Float64s = make([]float64, n)
			copy(dst.Float64s, src.Float64s[:n])
		} else if src.Strings != nil {
			dst.Strings = make([]string, n)
			if len(src.StrArena) > 0 {
				arena := make([]byte, len(src.StrArena))
				copy(arena, src.StrArena)
				baseSrc := uintptr(unsafe.Pointer(&src.StrArena[0]))
				for r := 0; r < n; r++ {
					s := src.Strings[r]
					if !src.Nulls[r] && len(s) > 0 {
						p := uintptr(unsafe.Pointer(unsafe.StringData(s)))
						off := int(p - baseSrc)
						if off >= 0 && off+len(s) <= len(arena) {
							dst.Strings[r] = unsafe.String(&arena[off], len(s))
						}
					}
				}
				dst.StrArena = arena
			}
		}
		cols[i] = dst
	}
	out := cachedChunk{Length: n, Cols: cols}
	computeChunkZoneStats(&out)
	return out
}

var _ = catalog.TypeInt64
