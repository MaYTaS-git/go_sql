package executor

import (
)

const flatJoinNullRef uint32 = 0xFFFFFFFF

type flatIntHash struct {
	buckets []int32
	mask    uint64
	next    []int32
	keys    []int64
	refs    []uint32
}

func hashJoinInt64(k int64) uint64 {
	x := uint64(k) * 0x9e3779b97f4a7c15
	return x ^ (x >> 32)
}

func nextPow2Join(n int) int {
	p := 16
	for p < n {
		p <<= 1
	}
	return p
}

func buildFlatIntHash(chunks []*BatchChunk, keyCol int) *flatIntHash {
	total := 0
	for _, ch := range chunks {
		total += ch.Length
	}
	if len(chunks) >= 65535 {
		return nil
	}
	bSize := nextPow2Join(max(16, total*2))
	h := &flatIntHash{
		buckets: make([]int32, bSize),
		mask:    uint64(bSize - 1),
		next:    make([]int32, total),
		keys:    make([]int64, total),
		refs:    make([]uint32, total),
	}
	idx := 0
	for ci, ch := range chunks {
		cv := &ch.Columns[keyCol]
		nulls := cv.Nulls
		ints := cv.Int64s
		for ri := 0; ri < ch.Length; ri++ {
			if nulls[ri] {
				continue
			}
			k := ints[ri]
			slot := int(hashJoinInt64(k) & h.mask)
			h.next[idx] = h.buckets[slot]
			h.buckets[slot] = int32(idx + 1)
			h.keys[idx] = k
			h.refs[idx] = (uint32(ci) << 16) | uint32(ri)
			idx++
		}
	}
	return h
}

func (h *HashJoinExecutor) nextFlatIntJoin() (*BatchChunk, error) {
	st := h.fast
	f := st.flat
	if h.outChunk == nil {
		h.outChunk = AllocChunk(h.schema)
	} else {
		h.outChunk.Reset()
	}

	outCap := h.outChunk.Capacity
	if outCap > DefaultBatchSize {
		outCap = DefaultBatchSize
	}
	var pRowsBuf [DefaultBatchSize]uint16
	var bRefsBuf [DefaultBatchSize]uint32
	nOut := 0

	for nOut == 0 {
		for nOut < outCap {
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
			}

			keyCol := &st.curProbe.Columns[st.probeKeyCol]
			nulls := keyCol.Nulls
			ints := keyCol.Int64s
			hasSel := st.curProbe.HasSel
			selVec := st.curProbe.SelVector

			if st.inMatch {
				pActual := st.probeRIdx
				if hasSel {
					pActual = int(selVec[st.probeRIdx])
				}
				k := ints[pActual]
				cur := st.flatNext
				for cur > 0 && nOut < outCap {
					idx := cur - 1
					cur = f.next[idx]
					if f.keys[idx] == k {
						pRowsBuf[nOut] = uint16(pActual)
						bRefsBuf[nOut] = f.refs[idx]
						nOut++
					}
				}
				if cur > 0 {
					st.flatNext = cur
					break
				}
				st.inMatch = false
				st.probeRIdx++
				continue
			}

			// Tight vectorized probe scan over the remainder of curProbe.
			pLen := st.curProbe.Length
			for st.probeRIdx < pLen && nOut < outCap {
				pActual := st.probeRIdx
				if hasSel {
					pActual = int(selVec[st.probeRIdx])
				}
				if nulls[pActual] {
					if st.isLeftJoin {
						pRowsBuf[nOut] = uint16(pActual)
						bRefsBuf[nOut] = flatJoinNullRef
						nOut++
					}
					st.probeRIdx++
					continue
				}
				k := ints[pActual]
				cur := f.buckets[int(hashJoinInt64(k)&f.mask)]
				matched := false
				for cur > 0 {
					idx := cur - 1
					cur = f.next[idx]
					if f.keys[idx] == k {
						matched = true
						pRowsBuf[nOut] = uint16(pActual)
						bRefsBuf[nOut] = f.refs[idx]
						nOut++
						if nOut == outCap {
							if cur > 0 {
								st.flatNext = cur
								st.inMatch = true
							} else {
								st.probeRIdx++
							}
							break
						}
					}
				}
				if st.inMatch || nOut == outCap {
					break
				}
				if !matched && st.isLeftJoin {
					pRowsBuf[nOut] = uint16(pActual)
					bRefsBuf[nOut] = flatJoinNullRef
					nOut++
				}
				st.probeRIdx++
			}
			if nOut == outCap {
				break
			}
		}

		if nOut == 0 {
			return nil, nil
		}
		probeOff, buildOff := h.leftWidth, 0
		if !st.buildIsLeft {
			probeOff, buildOff = 0, h.leftWidth
		}
		gatherProbeCols(h.outChunk, probeOff, st.curProbe, pRowsBuf[:nOut])
		buildWidth := h.rightWidth
		if st.buildIsLeft {
			buildWidth = h.leftWidth
		}
		gatherBuildCols(h.outChunk, buildOff, buildWidth, st.buildChunks, bRefsBuf[:nOut])
		h.outChunk.Length = nOut
		h.outChunk.RawLen = nOut
		return h.outChunk, nil
	}
	return nil, nil
}
