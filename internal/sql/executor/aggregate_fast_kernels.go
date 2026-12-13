package executor

import "gosql/internal/catalog"

func (t *fastGroupTable) allocSlotInt(k int64) int32 {
	slot := int32(t.numSlots)
	t.keysI = append(t.keysI, k)
	t.growAccSlab()
	t.numSlots++
	return slot
}

func (t *fastGroupTable) allocSlotStr(k string) int32 {
	slot := int32(t.numSlots)
	t.keysS = append(t.keysS, k)
	t.growAccSlab()
	t.numSlots++
	return slot
}

func (t *fastGroupTable) growAccSlab() {
	ni := t.numItems
	if ni == 0 {
		return
	}
	off := t.numSlots * ni
	need := off + ni
	if need <= cap(t.accFlat) {
		t.accFlat = t.accFlat[:need]
		return
	}
	newCap := cap(t.accFlat) * 2
	if minCap := 32 * ni; newCap < minCap {
		newCap = minCap
	}
	if newCap < need {
		newCap = need
	}
	next := make([]fastGroupAcc, need, newCap)
	copy(next, t.accFlat)
	t.accFlat = next
}

func (t *fastGroupTable) getOrInsertIntFlag(k int64) (int32, bool) {
	m := &t.intTbl
	mask := uint32(len(m.entries) - 1)
	idx := uint32(mix64Fast(uint64(k))) & mask
	for {
		e := &m.entries[idx]
		if e.slotPlus1 == 0 {
			slot := t.allocSlotInt(k)
			e.key = k
			e.slotPlus1 = uint32(slot + 1)
			m.count++
			if m.count*3 >= len(m.entries)*2 {
				m.grow()
			}
			return slot, false
		}
		if e.key == k {
			return int32(e.slotPlus1 - 1), true
		}
		idx = (idx + 1) & mask
	}
}

func (t *fastGroupTable) getOrInsertStrFlag(k string) (int32, bool) {
	h := hashStrFast(k)
	m := &t.strTbl
	mask := uint32(len(m.entries) - 1)
	idx := uint32(h) & mask
	for {
		e := &m.entries[idx]
		if e.slotPlus1 == 0 {
			interned := t.slab.intern(k)
			slot := t.allocSlotStr(interned)
			e.hash = h
			e.key = interned
			e.slotPlus1 = uint32(slot + 1)
			m.count++
			if m.count*3 >= len(m.entries)*2 {
				m.grow()
			}
			return slot, false
		}
		if e.hash == h && e.key == k {
			return int32(e.slotPlus1 - 1), true
		}
		idx = (idx + 1) & mask
	}
}

func (t *fastGroupTable) accumulateChunk(chunk *BatchChunk) {
	n := chunk.Length
	if n == 0 {
		return
	}
	var stackIDs [DefaultBatchSize]int32
	gIDs := stackIDs[:]
	if n > len(stackIDs) {
		gIDs = make([]int32, n)
	} else {
		gIDs = stackIDs[:n]
	}
	t.resolveChunkGroupIDs(chunk, gIDs)

	spec := t.spec
	for si, fn := range spec.fnKinds {
		switch fn {
		case aggFnCountStar:
			t.accCountStar(gIDs, si, chunk.HasSel)
		case aggFnCountCol:
			t.accCountCol(chunk, gIDs, spec.argCols[si], si)
		case aggFnSum, aggFnAvg:
			t.accSumAvg(chunk, gIDs, spec.argCols[si], spec.argTypes[si], si)
		case aggFnMin:
			t.accMinCol(chunk, gIDs, spec.argCols[si], spec.argTypes[si], si)
		case aggFnMax:
			t.accMaxCol(chunk, gIDs, spec.argCols[si], spec.argTypes[si], si)
		}
	}
}

func (t *fastGroupTable) resolveChunkGroupIDs(chunk *BatchChunk, gIDs []int32) {
	n := len(gIDs)
	spec := t.spec
	gVec := &chunk.Columns[spec.grpCol]
	gNulls := gVec.Nulls
	sel := chunk.SelVector
	hasSel := chunk.HasSel

	if spec.isIntKey && spec.grpType != catalog.TypeBool {
		if !hasSel {
			gInts := gVec.Int64s[:n]
			gN := gNulls[:n]
			_ = gIDs[n-1]
			for i := 0; i < n; i++ {
				if gN[i] {
					t.ensureNullAcc()
					gIDs[i] = -1
					continue
				}
				gIDs[i], _ = t.getOrInsertIntFlag(gInts[i])
			}
			return
		}
		gInts := gVec.Int64s
		for i := 0; i < n; i++ {
			row := int(sel[i])
			if gNulls[row] {
				t.ensureNullAcc()
				gIDs[i] = -1
				continue
			}
			gIDs[i], _ = t.getOrInsertIntFlag(gInts[row])
		}
		return
	}

	if spec.isIntKey {
		for i := 0; i < n; i++ {
			row := i
			if hasSel {
				row = int(sel[i])
			}
			if gNulls[row] {
				t.ensureNullAcc()
				gIDs[i] = -1
				continue
			}
			var k int64
			if gVec.Bools[row] {
				k = 1
			}
			gIDs[i], _ = t.getOrInsertIntFlag(k)
		}
		return
	}

	for i := 0; i < n; i++ {
		row := i
		if hasSel {
			row = int(sel[i])
		}
		if gNulls[row] {
			t.ensureNullAcc()
			gIDs[i] = -1
			continue
		}
		gIDs[i], _ = t.getOrInsertStrFlag(gVec.Strings[row])
	}
}

func (t *fastGroupTable) accAt(g int32, si int) *fastGroupAcc {
	if g >= 0 {
		return &t.accFlat[int(g)*t.numItems+si]
	}
	return &t.nullAcc[si]
}

func (t *fastGroupTable) accCountStar(gIDs []int32, si int, _ bool) {
	accFlat := t.accFlat
	ni := t.numItems
	if !t.hasNull {
		for _, g := range gIDs {
			accFlat[int(g)*ni+si].count++
		}
		return
	}
	for _, g := range gIDs {
		t.accAt(g, si).count++
	}
}

func (t *fastGroupTable) accCountCol(chunk *BatchChunk, gIDs []int32, argCol, si int) {
	n := len(gIDs)
	cv := &chunk.Columns[argCol]
	nulls := cv.Nulls
	if !chunk.HasSel && !t.hasNull {
		accFlat := t.accFlat
		ni := t.numItems
		nSlice := nulls[:n]
		for i := 0; i < n; i++ {
			if nSlice[i] {
				continue
			}
			accFlat[int(gIDs[i])*ni+si].count++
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
		t.accAt(gIDs[i], si).count++
	}
}
