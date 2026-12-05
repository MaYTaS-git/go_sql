package executor

import (
	"unsafe"

	"gosql/internal/catalog"
	"gosql/internal/sql/parser"
)

type fastJoinState struct {
	buildInt    map[int64][]uint64
	buildStr    map[string][]uint64
	isInt       bool
	isLeftJoin  bool
	buildIsLeft bool
	buildChunks []*BatchChunk
	probeChunks []*BatchChunk
	probeKeyCol int
	streamLeft  bool
	curProbe    *BatchChunk
	probeCIdx   int
	probeRIdx   int
	curMatches  []uint64
	matchPos    int
	inMatch     bool
}

func (h *HashJoinExecutor) tryInitFastJoin(leftSchema, rightSchema []catalog.Column) (bool, error) {
	if h.onExpr != nil || (h.joinType != "INNER" && h.joinType != "LEFT") {
		return false, nil
	}
	lKeyExpr, rKeyExpr := h.orientJoinKeys(leftSchema, rightSchema)
	lc, okL := lKeyExpr.(*parser.ColumnRefExpr)
	rc, okR := rKeyExpr.(*parser.ColumnRefExpr)
	if !okL || !okR {
		return false, nil
	}
	lCol := resolveColumnIndex(leftSchema, lc.Table, lc.Name)
	rCol := resolveColumnIndex(rightSchema, rc.Table, rc.Name)
	if lCol < 0 || rCol < 0 {
		return false, nil
	}
	lt, rt := leftSchema[lCol].Type, rightSchema[rCol].Type
	isInt := isIntType(lt) && isIntType(rt)
	isStr := isStrCol(lt) && isStrCol(rt)
	if !isInt && !isStr {
		return false, nil
	}

	st := &fastJoinState{
		isInt:      isInt,
		isLeftJoin: h.joinType == "LEFT",
	}

	if st.isLeftJoin {
		rChunks, _, err := collectOwnedChunks(h.right)
		if err != nil {
			return true, err
		}
		st.buildChunks, st.probeKeyCol, st.streamLeft = rChunks, lCol, true
		buildHashFromChunks(st, rChunks, rCol)
	} else {
		lChunks, lRows, err := collectOwnedChunks(h.left)
		if err != nil {
			return true, err
		}
		rChunks, rRows, err := collectOwnedChunks(h.right)
		if err != nil {
			freeOwnedChunks(lChunks)
			return true, err
		}
		if lRows <= rRows {
			st.buildChunks, st.probeChunks, st.buildIsLeft, st.probeKeyCol = lChunks, rChunks, true, rCol
			buildHashFromChunks(st, lChunks, lCol)
		} else {
			st.buildChunks, st.probeChunks, st.buildIsLeft, st.probeKeyCol = rChunks, lChunks, false, lCol
			buildHashFromChunks(st, rChunks, rCol)
		}
	}

	h.fast = st
	return true, nil
}

func buildHashFromChunks(st *fastJoinState, chunks []*BatchChunk, keyCol int) {
	total := 0
	for _, ch := range chunks {
		total += ch.Length
	}
	if st.isInt {
		m := make(map[int64][]uint64, total)
		for ci, ch := range chunks {
			cv := &ch.Columns[keyCol]
			for ri := 0; ri < ch.Length; ri++ {
				if cv.Nulls[ri] {
					continue
				}
				ref := (uint64(ci) << 16) | uint64(ri)
				k := cv.Int64s[ri]
				m[k] = append(m[k], ref)
			}
		}
		st.buildInt = m
		return
	}
	m := make(map[string][]uint64, total)
	for ci, ch := range chunks {
		cv := &ch.Columns[keyCol]
		for ri := 0; ri < ch.Length; ri++ {
			if cv.Nulls[ri] {
				continue
			}
			ref := (uint64(ci) << 16) | uint64(ri)
			k := cv.Strings[ri]
			m[k] = append(m[k], ref)
		}
	}
	st.buildStr = m
}

func collectOwnedChunks(exec Executor) ([]*BatchChunk, int, error) {
	var out []*BatchChunk
	total := 0
	schema := exec.Schema()
	for {
		ch, err := exec.Next()
		if err != nil {
			freeOwnedChunks(out)
			return nil, 0, err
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
	}
	return out, total, nil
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

func materializeColStrings(cv *ColumnVector, n int) {
	for i := 0; i < n; i++ {
		if !cv.Nulls[i] && len(cv.Strings[i]) > 0 {
			cv.Strings[i] = appendArenaStr(cv, cv.Strings[i])
		}
	}
}

func freeOwnedChunks(chunks []*BatchChunk) {
	for _, ch := range chunks {
		FreeChunk(ch)
	}
}

func (h *HashJoinExecutor) nextFastJoin() (*BatchChunk, error) {
	st := h.fast
	if h.outChunk == nil {
		h.outChunk = AllocChunk(h.schema)
	} else {
		h.outChunk.Reset()
	}

	for h.outChunk.Length < h.outChunk.Capacity {
		if st.curProbe == nil || st.probeRIdx >= st.curProbe.Length {
			if st.streamLeft {
				ch, err := h.left.Next()
				if err != nil {
					return nil, err
				}
				if ch == nil {
					break
				}
				st.curProbe, st.probeRIdx, st.inMatch = ch, 0, false
			} else {
				if st.probeCIdx >= len(st.probeChunks) {
					break
				}
				st.curProbe = st.probeChunks[st.probeCIdx]
				st.probeCIdx++
				st.probeRIdx, st.inMatch = 0, false
			}
			continue
		}

		pActual := st.probeRIdx
		if st.curProbe.HasSel {
			pActual = int(st.curProbe.SelVector[st.probeRIdx])
		}

		if !st.inMatch {
			keyCol := &st.curProbe.Columns[st.probeKeyCol]
			st.curMatches = nil
			if !keyCol.Nulls[pActual] {
				if st.isInt {
					st.curMatches = st.buildInt[keyCol.Int64s[pActual]]
				} else {
					st.curMatches = st.buildStr[keyCol.Strings[pActual]]
				}
			}
			st.matchPos, st.inMatch = 0, true
			if len(st.curMatches) == 0 {
				if st.isLeftJoin {
					dstRow := h.outChunk.Length
					copyRowColsToOut(h.outChunk, dstRow, st.curProbe, pActual, 0)
					for i := 0; i < h.rightWidth; i++ {
						h.outChunk.Columns[h.leftWidth+i].Nulls[dstRow] = true
					}
					h.outChunk.Length++
					h.outChunk.RawLen = h.outChunk.Length
				}
				st.probeRIdx++
				st.inMatch = false
				continue
			}
		}

		for st.matchPos < len(st.curMatches) && h.outChunk.Length < h.outChunk.Capacity {
			ref := st.curMatches[st.matchPos]
			st.matchPos++
			bChunk, bRow, dstRow := st.buildChunks[int(ref>>16)], int(ref&0xFFFF), h.outChunk.Length
			if st.buildIsLeft {
				copyRowColsToOut(h.outChunk, dstRow, bChunk, bRow, 0)
				copyRowColsToOut(h.outChunk, dstRow, st.curProbe, pActual, h.leftWidth)
			} else {
				copyRowColsToOut(h.outChunk, dstRow, st.curProbe, pActual, 0)
				copyRowColsToOut(h.outChunk, dstRow, bChunk, bRow, h.leftWidth)
			}
			h.outChunk.Length++
			h.outChunk.RawLen = h.outChunk.Length
		}
		if st.matchPos >= len(st.curMatches) {
			st.probeRIdx++
			st.inMatch = false
		}
	}

	if h.outChunk.Length == 0 {
		return nil, nil
	}
	return h.outChunk, nil
}

func copyRowColsToOut(dst *BatchChunk, dstRow int, src *BatchChunk, srcRow, colOffset int) {
	for ci := range src.Columns {
		s, d := &src.Columns[ci], &dst.Columns[colOffset+ci]
		if s.Nulls[srcRow] {
			d.Nulls[dstRow] = true
			continue
		}
		d.Nulls[dstRow] = false
		switch d.Type {
		case catalog.TypeBool:
			d.Bools[dstRow] = s.Bools[srcRow]
		case catalog.TypeInt16, catalog.TypeInt32, catalog.TypeInt64, catalog.TypeTimestamp:
			d.Int64s[dstRow] = s.Int64s[srcRow]
		case catalog.TypeFloat32, catalog.TypeFloat64:
			d.Float64s[dstRow] = s.Float64s[srcRow]
		case catalog.TypeString, catalog.TypeJSON, catalog.TypeUUID, catalog.TypeNumeric:
			d.Strings[dstRow] = appendArenaStr(d, s.Strings[srcRow])
		case catalog.TypeBytes:
			b := s.Bytes[srcRow]
			cp := make([]byte, len(b))
			copy(cp, b)
			d.Bytes[dstRow] = cp
		case catalog.TypeVector:
			v := s.Vectors[srcRow]
			cp := make([]float64, len(v))
			copy(cp, v)
			d.Vectors[dstRow] = cp
		}
	}
}
