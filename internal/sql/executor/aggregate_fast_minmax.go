package executor

import "gosql/internal/catalog"

func (t *fastGroupTable) accSumAvg(chunk *BatchChunk, gIDs []int32, argCol int, dt catalog.DataType, si int) {
	n := len(gIDs)
	cv := &chunk.Columns[argCol]
	nulls := cv.Nulls
	isF := isFloatType(dt)
	accFlat := t.accFlat
	ni := t.numItems

	if !chunk.HasSel && !t.hasNull {
		nSlice := nulls[:n]
		if isF {
			vals := cv.Float64s[:n]
			for i := 0; i < n; i++ {
				if nSlice[i] {
					continue
				}
				acc := &accFlat[int(gIDs[i])*ni+si]
				acc.sum += vals[i]
				acc.count++
				acc.hasSum = true
			}
		} else {
			vals := cv.Int64s[:n]
			for i := 0; i < n; i++ {
				if nSlice[i] {
					continue
				}
				acc := &accFlat[int(gIDs[i])*ni+si]
				acc.sum += float64(vals[i])
				acc.count++
				acc.hasSum = true
			}
		}
		return
	}

	sel := chunk.SelVector
	hasSel := chunk.HasSel
	for i := 0; i < n; i++ {
		row := i
		if hasSel {
			row = int(sel[i])
		}
		if nulls[row] {
			continue
		}
		acc := t.accAt(gIDs[i], si)
		if isF {
			acc.sum += cv.Float64s[row]
		} else {
			acc.sum += float64(cv.Int64s[row])
		}
		acc.count++
		acc.hasSum = true
	}
}

func (t *fastGroupTable) accMinCol(chunk *BatchChunk, gIDs []int32, argCol int, dt catalog.DataType, si int) {
	n := len(gIDs)
	cv := &chunk.Columns[argCol]
	nulls := cv.Nulls
	sel := chunk.SelVector
	hasSel := chunk.HasSel

	if isIntType(dt) {
		vals := cv.Int64s
		for i := 0; i < n; i++ {
			row := i
			if hasSel {
				row = int(sel[i])
			}
			if nulls[row] {
				continue
			}
			acc := t.accAt(gIDs[i], si)
			v := vals[row]
			if !acc.hasMM || v < acc.minI {
				acc.minI, acc.hasMM = v, true
			}
		}
		return
	}
	if isFloatType(dt) {
		vals := cv.Float64s
		for i := 0; i < n; i++ {
			row := i
			if hasSel {
				row = int(sel[i])
			}
			if nulls[row] {
				continue
			}
			acc := t.accAt(gIDs[i], si)
			v := vals[row]
			if !acc.hasMM || v < acc.minF {
				acc.minF, acc.hasMM = v, true
			}
		}
		return
	}
	vals := cv.Strings
	for i := 0; i < n; i++ {
		row := i
		if hasSel {
			row = int(sel[i])
		}
		if nulls[row] {
			continue
		}
		acc := t.accAt(gIDs[i], si)
		v := vals[row]
		if !acc.hasMM || v < acc.minS {
			acc.minS, acc.hasMM = t.slab.intern(v), true
		}
	}
}

func (t *fastGroupTable) accMaxCol(chunk *BatchChunk, gIDs []int32, argCol int, dt catalog.DataType, si int) {
	n := len(gIDs)
	cv := &chunk.Columns[argCol]
	nulls := cv.Nulls
	sel := chunk.SelVector
	hasSel := chunk.HasSel

	if isIntType(dt) {
		vals := cv.Int64s
		for i := 0; i < n; i++ {
			row := i
			if hasSel {
				row = int(sel[i])
			}
			if nulls[row] {
				continue
			}
			acc := t.accAt(gIDs[i], si)
			v := vals[row]
			if !acc.hasMM || v > acc.maxI {
				acc.maxI, acc.hasMM = v, true
			}
		}
		return
	}
	if isFloatType(dt) {
		vals := cv.Float64s
		for i := 0; i < n; i++ {
			row := i
			if hasSel {
				row = int(sel[i])
			}
			if nulls[row] {
				continue
			}
			acc := t.accAt(gIDs[i], si)
			v := vals[row]
			if !acc.hasMM || v > acc.maxF {
				acc.maxF, acc.hasMM = v, true
			}
		}
		return
	}
	vals := cv.Strings
	for i := 0; i < n; i++ {
		row := i
		if hasSel {
			row = int(sel[i])
		}
		if nulls[row] {
			continue
		}
		acc := t.accAt(gIDs[i], si)
		v := vals[row]
		if !acc.hasMM || v > acc.maxS {
			acc.maxS, acc.hasMM = t.slab.intern(v), true
		}
	}
}
