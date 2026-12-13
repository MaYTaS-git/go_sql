package executor

type flatStrHash struct {
	buckets []int32
	mask    uint64
	next    []int32
	hashes  []uint64
	keys    []string
	refs    []uint32
}

func hashJoinStr(s string) uint64 {
	const (
		offset64 = 14695981039346656037
		prime64  = 1099511628211
	)
	var h uint64 = offset64
	for i := 0; i < len(s); i++ {
		h ^= uint64(s[i])
		h *= prime64
	}
	return h ^ (h >> 32)
}

func buildFlatStrHash(chunks []*BatchChunk, keyCol int) *flatStrHash {
	total := 0
	for _, ch := range chunks {
		total += ch.Length
	}
	if len(chunks) >= 65535 {
		return nil
	}
	bSize := nextPow2Join(max(16, total*2))
	h := &flatStrHash{
		buckets: make([]int32, bSize),
		mask:    uint64(bSize - 1),
		next:    make([]int32, total),
		hashes:  make([]uint64, total),
		keys:    make([]string, total),
		refs:    make([]uint32, total),
	}
	idx := 0
	for ci, ch := range chunks {
		cv := &ch.Columns[keyCol]
		nulls := cv.Nulls
		strs := cv.Strings
		for ri := 0; ri < ch.Length; ri++ {
			if nulls[ri] {
				continue
			}
			k := strs[ri]
			hv := hashJoinStr(k)
			slot := int(hv & h.mask)
			h.next[idx] = h.buckets[slot]
			h.buckets[slot] = int32(idx + 1)
			h.hashes[idx] = hv
			h.keys[idx] = k
			h.refs[idx] = (uint32(ci) << 16) | uint32(ri)
			idx++
		}
	}
	return h
}

func (h *HashJoinExecutor) nextFlatStrJoin() (*BatchChunk, error) {
	st := h.fast
	f := st.flatStr
	if h.outChunk == nil {
		h.outChunk = AllocChunk(h.schema)
	} else {
		h.outChunk.Reset()
	}

	outCap := min(h.outChunk.Capacity, DefaultBatchSize)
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
			strs := keyCol.Strings
			hasSel := st.curProbe.HasSel
			selVec := st.curProbe.SelVector

			if st.inMatch {
				pActual := st.probeRIdx
				if hasSel {
					pActual = int(selVec[st.probeRIdx])
				}
				k := strs[pActual]
				hv := hashJoinStr(k)
				cur := st.flatNext
				for cur > 0 && nOut < outCap {
					idx := cur - 1
					cur = f.next[idx]
					if f.hashes[idx] == hv && f.keys[idx] == k {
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
				k := strs[pActual]
				hv := hashJoinStr(k)
				cur := f.buckets[int(hv&f.mask)]
				matched := false
				for cur > 0 {
					idx := cur - 1
					cur = f.next[idx]
					if f.hashes[idx] == hv && f.keys[idx] == k {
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
