package executor

import "unsafe"

func collectOwnedChunksBudget(exec Executor, budget int64) ([]*BatchChunk, int, bool, error) {
	var out []*BatchChunk
	total := 0
	var used int64
	schema := exec.Schema()
	for {
		ch, err := exec.Next()
		if err != nil {
			freeOwnedChunks(out)
			return nil, 0, false, err
		}
		if ch == nil {
			break
		}
		if ch.Length == 0 {
			continue
		}
		dst := AllocChunk(schema)
		for ci := range ch.Columns {
			copyColumnSlice(&ch.Columns[ci], &dst.Columns[ci], ch)
			if isStrCol(dst.Columns[ci].Type) {
				materializeColStrings(&dst.Columns[ci], ch.Length)
			}
		}
		dst.Length = ch.Length
		dst.RawLen = ch.Length
		out = append(out, dst)
		total += dst.Length
		used += estimateOwnedChunkBytes(dst)
		if used > budget {
			return out, total, true, nil
		}
	}
	return out, total, false, nil
}

func (h *HashJoinExecutor) initGraceSpill(isInt, buildIsLeft bool, bChunks []*BatchChunk, bExec Executor, bCols, bKey int, pChunks []*BatchChunk, pExec Executor, pCols, pKey int) (*fastJoinState, error) {
	g, err := newGraceHashState(isInt, h.joinType == "LEFT", buildIsLeft, bCols, pCols, bKey, pKey)
	if err != nil {
		freeOwnedChunks(bChunks)
		freeOwnedChunks(pChunks)
		return nil, err
	}
	err = g.spillStream("build", bChunks, bExec, bKey, bCols)
	freeOwnedChunks(bChunks)
	if err != nil {
		freeOwnedChunks(pChunks)
		g.close()
		return nil, err
	}
	err = g.spillStream("probe", pChunks, pExec, pKey, pCols)
	freeOwnedChunks(pChunks)
	if err != nil {
		g.close()
		return nil, err
	}
	return &fastJoinState{grace: g}, nil
}

func materializeColStrings(cv *ColumnVector, n int) {
	need := 0
	for i := 0; i < n; i++ {
		if !cv.Nulls[i] {
			need += len(cv.Strings[i])
		}
	}
	if need == 0 {
		return
	}
	if cap(cv.StrArena) < need {
		cv.StrArena = make([]byte, 0, need)
	} else {
		cv.StrArena = cv.StrArena[:0]
	}
	for i := 0; i < n; i++ {
		if !cv.Nulls[i] && len(cv.Strings[i]) > 0 {
			s := cv.Strings[i]
			start := len(cv.StrArena)
			cv.StrArena = append(cv.StrArena, s...)
			cv.Strings[i] = unsafe.String(&cv.StrArena[start], len(s))
		}
	}
}

func rebindOutStrings(cv *ColumnVector, usedRows, minCap int) {
	if len(cv.StrArena) == 0 {
		return
	}
	newCap := cap(cv.StrArena)*2 + 4096
	if newCap < minCap {
		newCap = minCap
	}
	newArena := make([]byte, len(cv.StrArena), newCap)
	copy(newArena, cv.StrArena)
	oldBase := uintptr(unsafe.Pointer(&cv.StrArena[0]))
	for r := 0; r < usedRows; r++ {
		s := cv.Strings[r]
		if !cv.Nulls[r] && len(s) > 0 {
			p := uintptr(unsafe.Pointer(unsafe.StringData(s)))
			off := int(p - oldBase)
			if off >= 0 && off+len(s) <= len(newArena) {
				cv.Strings[r] = unsafe.String(&newArena[off], len(s))
			}
		}
	}
	cv.StrArena = newArena
}

func appendArenaStr(cv *ColumnVector, s string) string {
	if len(s) == 0 {
		return ""
	}
	if cap(cv.StrArena) == 0 {
		cv.StrArena = make([]byte, 0, DefaultBatchSize*24)
	}
	start := len(cv.StrArena)
	cv.StrArena = append(cv.StrArena, s...)
	return unsafe.String(&cv.StrArena[start], len(s))
}

func freeOwnedChunks(chunks []*BatchChunk) {
	for _, ch := range chunks {
		FreeChunk(ch)
	}
}

func copyArenaStringCell(d *ColumnVector, dstRow int, sv string) {
	if len(sv) == 0 {
		d.Strings[dstRow] = ""
		return
	}
	if cap(d.StrArena) == 0 {
		need := DefaultBatchSize * 24
		if len(sv) > need {
			need = len(sv)
		}
		d.StrArena = make([]byte, 0, need)
	} else if len(d.StrArena)+len(sv) > cap(d.StrArena) {
		d.Strings[dstRow] = sv
		rebindOutStrings(d, dstRow, len(d.StrArena)+len(sv))
	}
	start := len(d.StrArena)
	d.StrArena = append(d.StrArena, sv...)
	d.Strings[dstRow] = unsafe.String(&d.StrArena[start], len(sv))
}
