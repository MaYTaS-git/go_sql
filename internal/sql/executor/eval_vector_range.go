package executor

import "strings"

type stringLikeVectorKernel struct {
	colIdx int
	mode   int // 0=prefix, 1=suffix, 2=contains
	pat    string
	icase  bool
	ascii  bool
}

func (k *stringLikeVectorKernel) EvalVector(chunk *BatchChunk, outSel []uint16) int {
	col := &chunk.Columns[k.colIdx]
	slice, nulls := col.Strings, col.Nulls
	count := 0
	for i := range chunk.Length {
		if nulls[i] {
			continue
		}
		s := slice[i]
		var matched bool
		if !k.icase {
			switch k.mode {
			case 0:
				matched = strings.HasPrefix(s, k.pat)
			case 1:
				matched = strings.HasSuffix(s, k.pat)
			case 2:
				matched = strings.Contains(s, k.pat)
			}
		} else if k.ascii {
			switch k.mode {
			case 0:
				matched = asciiCaseHasPrefix(s, k.pat)
			case 1:
				matched = asciiCaseHasSuffix(s, k.pat)
			case 2:
				matched = asciiCaseContains(s, k.pat)
			}
		} else {
			ls := strings.ToLower(s)
			switch k.mode {
			case 0:
				matched = strings.HasPrefix(ls, k.pat)
			case 1:
				matched = strings.HasSuffix(ls, k.pat)
			case 2:
				matched = strings.Contains(ls, k.pat)
			}
		}
		if matched {
			outSel[count] = uint16(i)
			count++
		}
	}
	return count
}

func isASCII(s string) bool {
	for i := 0; i < len(s); i++ {
		if s[i] >= 0x80 {
			return false
		}
	}
	return true
}

func asciiLowerByte(b byte) byte {
	if b >= 'A' && b <= 'Z' {
		return b + ('a' - 'A')
	}
	return b
}

func asciiCaseEqual(a, b string) bool {
	if len(a) != len(b) {
		return false
	}
	for i := 0; i < len(a); i++ {
		if asciiLowerByte(a[i]) != asciiLowerByte(b[i]) {
			return false
		}
	}
	return true
}

func asciiCaseHasPrefix(s, lowerPat string) bool {
	return len(s) >= len(lowerPat) && asciiCaseEqual(s[:len(lowerPat)], lowerPat)
}

func asciiCaseHasSuffix(s, lowerPat string) bool {
	return len(s) >= len(lowerPat) && asciiCaseEqual(s[len(s)-len(lowerPat):], lowerPat)
}

func asciiCaseContains(s, lowerPat string) bool {
	m := len(lowerPat)
	if m == 0 {
		return true
	}
	if len(s) < m {
		return false
	}
	first := lowerPat[0]
	limit := len(s) - m
	for i := 0; i <= limit; i++ {
		if asciiLowerByte(s[i]) == first && asciiCaseEqual(s[i:i+m], lowerPat) {
			return true
		}
	}
	return false
}

type betweenKernel[T int64 | float64] struct {
	colIdx int
	lo, hi T
	isInt  bool
}

func (k *betweenKernel[T]) EvalVector(chunk *BatchChunk, outSel []uint16) int {
	c := &chunk.Columns[k.colIdx]
	nulls := c.Nulls
	n := chunk.Length
	count := 0
	if k.isInt {
		slice := c.Int64s
		lo, hi := int64(k.lo), int64(k.hi)
		for i := range n {
			if !nulls[i] && slice[i] >= lo && slice[i] <= hi {
				outSel[count] = uint16(i)
				count++
			}
		}
		return count
	}
	slice := c.Float64s
	lo, hi := float64(k.lo), float64(k.hi)
	for i := range n {
		if !nulls[i] && slice[i] >= lo && slice[i] <= hi {
			outSel[count] = uint16(i)
			count++
		}
	}
	return count
}

func (k *betweenKernel[T]) EvalSubset(chunk *BatchChunk, inSel []uint16, n int, outSel []uint16) int {
	c := &chunk.Columns[k.colIdx]
	nulls := c.Nulls
	count := 0
	if k.isInt {
		slice := c.Int64s
		lo, hi := int64(k.lo), int64(k.hi)
		for i := 0; i < n; i++ {
			idx := inSel[i]
			if !nulls[idx] && slice[idx] >= lo && slice[idx] <= hi {
				outSel[count] = idx
				count++
			}
		}
		return count
	}
	slice := c.Float64s
	lo, hi := float64(k.lo), float64(k.hi)
	for i := 0; i < n; i++ {
		idx := inSel[i]
		if !nulls[idx] && slice[idx] >= lo && slice[idx] <= hi {
			outSel[count] = idx
			count++
		}
	}
	return count
}

func toInt64Lit(v any) (int64, bool) {
	switch x := v.(type) {
	case int64:
		return x, true
	case int:
		return int64(x), true
	case int32:
		return int64(x), true
	case float64:
		return int64(x), true
	}
	return 0, false
}

type inFloat64VectorKernel struct {
	colIdx int
	set    map[float64]struct{}
	vals   []float64
}

func (k *inFloat64VectorKernel) EvalVector(chunk *BatchChunk, outSel []uint16) int {
	col := &chunk.Columns[k.colIdx]
	slice, nulls := col.Float64s, col.Nulls
	n := chunk.Length
	count := 0
	if len(k.vals) <= 8 {
		for i := range n {
			if nulls[i] {
				continue
			}
			v := slice[i]
			for _, t := range k.vals {
				if v == t {
					outSel[count] = uint16(i)
					count++
					break
				}
			}
		}
		return count
	}
	for i := range n {
		if !nulls[i] {
			if _, ok := k.set[slice[i]]; ok {
				outSel[count] = uint16(i)
				count++
			}
		}
	}
	return count
}
