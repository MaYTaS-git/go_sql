package executor

func evalOrderedCompare[T int64 | float64 | string](slice []T, nulls []bool, n int, op string, target T, outSel []uint16) int {
	count := 0
	switch op {
	case ">":
		for i := range n {
			if !nulls[i] && slice[i] > target {
				outSel[count] = uint16(i)
				count++
			}
		}
	case ">=":
		for i := range n {
			if !nulls[i] && slice[i] >= target {
				outSel[count] = uint16(i)
				count++
			}
		}
	case "<":
		for i := range n {
			if !nulls[i] && slice[i] < target {
				outSel[count] = uint16(i)
				count++
			}
		}
	case "<=":
		for i := range n {
			if !nulls[i] && slice[i] <= target {
				outSel[count] = uint16(i)
				count++
			}
		}
	case "=", "==":
		for i := range n {
			if !nulls[i] && slice[i] == target {
				outSel[count] = uint16(i)
				count++
			}
		}
	case "!=", "<>":
		for i := range n {
			if !nulls[i] && slice[i] != target {
				outSel[count] = uint16(i)
				count++
			}
		}
	}
	return count
}

func evalOrderedSubset[T int64 | float64 | string](slice []T, nulls []bool, inSel []uint16, n int, op string, target T, outSel []uint16) int {
	count := 0
	switch op {
	case ">":
		for i := 0; i < n; i++ {
			idx := inSel[i]
			if !nulls[idx] && slice[idx] > target {
				outSel[count] = idx
				count++
			}
		}
	case ">=":
		for i := 0; i < n; i++ {
			idx := inSel[i]
			if !nulls[idx] && slice[idx] >= target {
				outSel[count] = idx
				count++
			}
		}
	case "<":
		for i := 0; i < n; i++ {
			idx := inSel[i]
			if !nulls[idx] && slice[idx] < target {
				outSel[count] = idx
				count++
			}
		}
	case "<=":
		for i := 0; i < n; i++ {
			idx := inSel[i]
			if !nulls[idx] && slice[idx] <= target {
				outSel[count] = idx
				count++
			}
		}
	case "=", "==":
		for i := 0; i < n; i++ {
			idx := inSel[i]
			if !nulls[idx] && slice[idx] == target {
				outSel[count] = idx
				count++
			}
		}
	case "!=", "<>":
		for i := 0; i < n; i++ {
			idx := inSel[i]
			if !nulls[idx] && slice[idx] != target {
				outSel[count] = idx
				count++
			}
		}
	}
	return count
}

func evalColColCompare[T int64 | float64](s1, s2 []T, n1, n2 []bool, n int, op string, outSel []uint16) int {
	count := 0
	switch op {
	case ">":
		for i := range n {
			if !n1[i] && !n2[i] && s1[i] > s2[i] {
				outSel[count] = uint16(i)
				count++
			}
		}
	case ">=":
		for i := range n {
			if !n1[i] && !n2[i] && s1[i] >= s2[i] {
				outSel[count] = uint16(i)
				count++
			}
		}
	case "<":
		for i := range n {
			if !n1[i] && !n2[i] && s1[i] < s2[i] {
				outSel[count] = uint16(i)
				count++
			}
		}
	case "<=":
		for i := range n {
			if !n1[i] && !n2[i] && s1[i] <= s2[i] {
				outSel[count] = uint16(i)
				count++
			}
		}
	case "=", "==":
		for i := range n {
			if !n1[i] && !n2[i] && s1[i] == s2[i] {
				outSel[count] = uint16(i)
				count++
			}
		}
	case "!=", "<>":
		for i := range n {
			if !n1[i] && !n2[i] && s1[i] != s2[i] {
				outSel[count] = uint16(i)
				count++
			}
		}
	}
	return count
}

type int64CompareKernel struct {
	colIdx int
	op     string
	target int64
}

func (k *int64CompareKernel) EvalVector(chunk *BatchChunk, outSel []uint16) int {
	c := &chunk.Columns[k.colIdx]
	return evalOrderedCompare(c.Int64s, c.Nulls, chunk.Length, k.op, k.target, outSel)
}

func (k *int64CompareKernel) EvalSubset(chunk *BatchChunk, inSel []uint16, n int, outSel []uint16) int {
	c := &chunk.Columns[k.colIdx]
	return evalOrderedSubset(c.Int64s, c.Nulls, inSel, n, k.op, k.target, outSel)
}

type float64CompareKernel struct {
	colIdx int
	op     string
	target float64
}

func (k *float64CompareKernel) EvalVector(chunk *BatchChunk, outSel []uint16) int {
	c := &chunk.Columns[k.colIdx]
	return evalOrderedCompare(c.Float64s, c.Nulls, chunk.Length, k.op, k.target, outSel)
}

func (k *float64CompareKernel) EvalSubset(chunk *BatchChunk, inSel []uint16, n int, outSel []uint16) int {
	c := &chunk.Columns[k.colIdx]
	return evalOrderedSubset(c.Float64s, c.Nulls, inSel, n, k.op, k.target, outSel)
}

type boolCompareKernel struct {
	colIdx int
	target bool
}

func (k *boolCompareKernel) EvalVector(chunk *BatchChunk, outSel []uint16) int {
	col := &chunk.Columns[k.colIdx]
	slice, nulls := col.Bools, col.Nulls
	count := 0
	for i := range chunk.Length {
		if !nulls[i] && slice[i] == k.target {
			outSel[count] = uint16(i)
			count++
		}
	}
	return count
}

func (k *boolCompareKernel) EvalSubset(chunk *BatchChunk, inSel []uint16, n int, outSel []uint16) int {
	col := &chunk.Columns[k.colIdx]
	slice, nulls := col.Bools, col.Nulls
	count := 0
	for i := 0; i < n; i++ {
		idx := inSel[i]
		if !nulls[idx] && slice[idx] == k.target {
			outSel[count] = idx
			count++
		}
	}
	return count
}

type stringCompareKernel struct {
	colIdx int
	op     string
	target string
}

func (k *stringCompareKernel) EvalVector(chunk *BatchChunk, outSel []uint16) int {
	c := &chunk.Columns[k.colIdx]
	return evalOrderedCompare(c.Strings, c.Nulls, chunk.Length, k.op, k.target, outSel)
}

func (k *stringCompareKernel) EvalSubset(chunk *BatchChunk, inSel []uint16, n int, outSel []uint16) int {
	c := &chunk.Columns[k.colIdx]
	return evalOrderedSubset(c.Strings, c.Nulls, inSel, n, k.op, k.target, outSel)
}

type int64ColCompareKernel struct {
	c1, c2 int
	op     string
}

func (k *int64ColCompareKernel) EvalVector(chunk *BatchChunk, outSel []uint16) int {
	col1, col2 := &chunk.Columns[k.c1], &chunk.Columns[k.c2]
	return evalColColCompare(col1.Int64s, col2.Int64s, col1.Nulls, col2.Nulls, chunk.Length, k.op, outSel)
}

type float64ColCompareKernel struct {
	c1, c2 int
	op     string
}

func (k *float64ColCompareKernel) EvalVector(chunk *BatchChunk, outSel []uint16) int {
	col1, col2 := &chunk.Columns[k.c1], &chunk.Columns[k.c2]
	return evalColColCompare(col1.Float64s, col2.Float64s, col1.Nulls, col2.Nulls, chunk.Length, k.op, outSel)
}
