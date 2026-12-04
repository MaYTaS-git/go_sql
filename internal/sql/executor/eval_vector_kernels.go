package executor

type int64CompareKernel struct {
	colIdx int
	op     string
	target int64
}

func (k *int64CompareKernel) EvalVector(chunk *BatchChunk, outSel []uint16) int {
	col := &chunk.Columns[k.colIdx]
	slice, nulls := col.Int64s, col.Nulls
	n := chunk.Length
	count := 0

	switch k.op {
	case ">":
		for i := range n {
			if !nulls[i] && slice[i] > k.target {
				outSel[count] = uint16(i)
				count++
			}
		}
	case ">=":
		for i := range n {
			if !nulls[i] && slice[i] >= k.target {
				outSel[count] = uint16(i)
				count++
			}
		}
	case "<":
		for i := range n {
			if !nulls[i] && slice[i] < k.target {
				outSel[count] = uint16(i)
				count++
			}
		}
	case "<=":
		for i := range n {
			if !nulls[i] && slice[i] <= k.target {
				outSel[count] = uint16(i)
				count++
			}
		}
	case "=", "==":
		for i := range n {
			if !nulls[i] && slice[i] == k.target {
				outSel[count] = uint16(i)
				count++
			}
		}
	case "!=", "<>":
		for i := range n {
			if !nulls[i] && slice[i] != k.target {
				outSel[count] = uint16(i)
				count++
			}
		}
	}
	return count
}

type float64CompareKernel struct {
	colIdx int
	op     string
	target float64
}

func (k *float64CompareKernel) EvalVector(chunk *BatchChunk, outSel []uint16) int {
	col := &chunk.Columns[k.colIdx]
	slice, nulls := col.Float64s, col.Nulls
	n := chunk.Length
	count := 0

	switch k.op {
	case ">":
		for i := range n {
			if !nulls[i] && slice[i] > k.target {
				outSel[count] = uint16(i)
				count++
			}
		}
	case ">=":
		for i := range n {
			if !nulls[i] && slice[i] >= k.target {
				outSel[count] = uint16(i)
				count++
			}
		}
	case "<":
		for i := range n {
			if !nulls[i] && slice[i] < k.target {
				outSel[count] = uint16(i)
				count++
			}
		}
	case "<=":
		for i := range n {
			if !nulls[i] && slice[i] <= k.target {
				outSel[count] = uint16(i)
				count++
			}
		}
	case "=", "==":
		for i := range n {
			if !nulls[i] && slice[i] == k.target {
				outSel[count] = uint16(i)
				count++
			}
		}
	case "!=", "<>":
		for i := range n {
			if !nulls[i] && slice[i] != k.target {
				outSel[count] = uint16(i)
				count++
			}
		}
	}
	return count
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

type stringCompareKernel struct {
	colIdx int
	op     string
	target string
}

func (k *stringCompareKernel) EvalVector(chunk *BatchChunk, outSel []uint16) int {
	col := &chunk.Columns[k.colIdx]
	slice, nulls := col.Strings, col.Nulls
	count := 0
	switch k.op {
	case "=", "==":
		for i := range chunk.Length {
			if !nulls[i] && slice[i] == k.target {
				outSel[count] = uint16(i)
				count++
			}
		}
	case "!=", "<>":
		for i := range chunk.Length {
			if !nulls[i] && slice[i] != k.target {
				outSel[count] = uint16(i)
				count++
			}
		}
	}
	return count
}
