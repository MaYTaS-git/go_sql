package executor

func (h *HNSWIndex) readNodeNeighbors(id int32, level int, concurrent bool, buf []int32) []int32 {
	if concurrent {
		h.nodeMu[id].Lock()
		defer h.nodeMu[id].Unlock()
	}
	buf = buf[:0]
	if level == 0 {
		base := int(id) * h.m0Cap
		cnt := int(h.l0Counts[id])
		for i := 0; i < cnt; i++ {
			nb := h.l0Neighbors[base+i]
			if nb >= 0 {
				buf = append(buf, nb)
			}
		}
		return buf
	}
	if level-1 < len(h.upper[id]) {
		for nb := range h.upper[id][level-1] {
			buf = append(buf, int32(nb))
		}
	}
	return buf
}

func (h *HNSWIndex) addEdgeConcurrent(src, dst int32, level int, concurrent bool) {
	if concurrent {
		h.nodeMu[src].Lock()
	}
	if level == 0 {
		cnt := int(h.l0Counts[src])
		base := int(src) * h.m0Cap
		for i := 0; i < cnt; i++ {
			if h.l0Neighbors[base+i] == dst {
				if concurrent {
					h.nodeMu[src].Unlock()
				}
				return
			}
		}
		if cnt < h.m0Cap {
			h.l0Neighbors[base+cnt] = dst
			h.l0Counts[src] = uint8(cnt + 1)
			if concurrent {
				h.nodeMu[src].Unlock()
			}
			return
		}
		var nbsStack [40]int32
		copy(nbsStack[:cnt], h.l0Neighbors[base:base+cnt])
		nbs := append(nbsStack[:cnt], dst)
		if concurrent {
			h.nodeMu[src].Unlock()
		}
		var candsStack [40]distNode
		cands := candsStack[:0]
		for _, nb := range nbs {
			cands = append(cands, distNode{id: nb, dist: h.distNodes32(src, nb)})
		}
		sortDistNodesAsc(cands)
		var selStack [36]int32
		sel := h.selectNeighborsHeuristic(cands, h.m0, selStack[:0])
		if concurrent {
			h.nodeMu[src].Lock()
		}
		h.l0Counts[src] = uint8(len(sel))
		for i, nb := range sel {
			h.l0Neighbors[base+i] = nb
		}
		for i := len(sel); i < h.m0Cap; i++ {
			h.l0Neighbors[base+i] = -1
		}
		if concurrent {
			h.nodeMu[src].Unlock()
		}
		return
	}

	idx := level - 1
	if idx < len(h.upper[src]) {
		m := h.upper[src][idx]
		m[int(dst)] = struct{}{}
		if len(m) > h.m+4 {
			var candsStack [32]distNode
			cands := candsStack[:0]
			for nb := range m {
				cands = append(cands, distNode{id: int32(nb), dist: h.distNodes32(src, int32(nb))})
			}
			if concurrent {
				h.nodeMu[src].Unlock()
			}
			sortDistNodesAsc(cands)
			var selStack [32]int32
			sel := h.selectNeighborsHeuristic(cands, h.m, selStack[:0])
			if concurrent {
				h.nodeMu[src].Lock()
			}
			clear(m)
			for _, nb := range sel {
				m[int(nb)] = struct{}{}
			}
		}
	}
	if concurrent {
		h.nodeMu[src].Unlock()
	}
}
