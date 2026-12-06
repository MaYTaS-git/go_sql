package executor

import "math"

func (h *HNSWIndex) greedyStepLocked(q []float32, curr int32, currDist float32, level int) (int32, float32) {
	return h.greedyStepConcurrent(q, curr, currDist, level, false)
}

func (h *HNSWIndex) greedyStepConcurrent(q []float32, curr int32, currDist float32, level int, concurrent bool) (int32, float32) {
	var nbStack [40]int32
	for {
		changed := false
		if !concurrent {
			if level == 0 {
				base := int(curr) * h.m0Cap
				cnt := int(h.l0Counts[curr])
				for i := 0; i < cnt; i++ {
					nb := h.l0Neighbors[base+i]
					if nb < 0 {
						continue
					}
					d := h.distPrepared32(q, nb)
					if d < currDist {
						currDist = d
						curr = nb
						changed = true
					}
				}
			} else if level-1 < len(h.upper[curr]) {
				for nbInt := range h.upper[curr][level-1] {
					nb := int32(nbInt)
					d := h.distPrepared32(q, nb)
					if d < currDist {
						currDist = d
						curr = nb
						changed = true
					}
				}
			}
		} else {
			nbs := h.readNodeNeighbors(curr, level, true, nbStack[:0])
			for _, nb := range nbs {
				d := h.distPrepared32(q, nb)
				if d < currDist {
					currDist = d
					curr = nb
					changed = true
				}
			}
		}
		if !changed {
			return curr, currDist
		}
	}
}

func (h *HNSWIndex) searchLayerLocked(q []float32, entry int32, ef, level int, sc *hnswScratch) []distNode {
	return h.searchLayerConcurrent(q, entry, ef, level, sc, false)
}

func (h *HNSWIndex) searchLayerConcurrent(q []float32, entry int32, ef, level int, sc *hnswScratch, concurrent bool) []distNode {
	sc.ensureNodes(len(h.levels))
	sc.candMin = sc.candMin[:0]
	sc.resMax = sc.resMax[:0]
	sc.outBuf = sc.outBuf[:0]

	gen := sc.visitGen
	sc.visit[entry] = gen
	ed := h.distPrepared32(q, entry)
	sc.candMin.push(distNode{id: entry, dist: ed})
	sc.resMax.push(distNode{id: entry, dist: ed})
	var nbStack [40]int32

	for len(sc.candMin) > 0 {
		c := sc.candMin.pop()
		if c.dist > sc.resMax[0].dist && len(sc.resMax) >= ef {
			break
		}
		if !concurrent {
			if level == 0 {
				base := int(c.id) * h.m0Cap
				cnt := int(h.l0Counts[c.id])
				for i := 0; i < cnt; i++ {
					nb := h.l0Neighbors[base+i]
					if nb < 0 || sc.visit[nb] == gen {
						continue
					}
					sc.visit[nb] = gen
					d := h.distPrepared32(q, nb)
					if len(sc.resMax) < ef || d < sc.resMax[0].dist {
						dn := distNode{id: nb, dist: d}
						sc.candMin.push(dn)
						sc.resMax.push(dn)
						if len(sc.resMax) > ef {
							sc.resMax.pop()
						}
					}
				}
			} else if level-1 < len(h.upper[c.id]) {
				for nbInt := range h.upper[c.id][level-1] {
					nb := int32(nbInt)
					if sc.visit[nb] == gen {
						continue
					}
					sc.visit[nb] = gen
					d := h.distPrepared32(q, nb)
					if len(sc.resMax) < ef || d < sc.resMax[0].dist {
						dn := distNode{id: nb, dist: d}
						sc.candMin.push(dn)
						sc.resMax.push(dn)
						if len(sc.resMax) > ef {
							sc.resMax.pop()
						}
					}
				}
			}
		} else {
			nbs := h.readNodeNeighbors(c.id, level, true, nbStack[:0])
			for _, nb := range nbs {
				if sc.visit[nb] == gen {
					continue
				}
				sc.visit[nb] = gen
				d := h.distPrepared32(q, nb)
				if len(sc.resMax) < ef || d < sc.resMax[0].dist {
					dn := distNode{id: nb, dist: d}
					sc.candMin.push(dn)
					sc.resMax.push(dn)
					if len(sc.resMax) > ef {
						sc.resMax.pop()
					}
				}
			}
		}
	}
	sc.outBuf = append(sc.outBuf, sc.resMax...)
	sortDistNodesAsc(sc.outBuf)
	return sc.outBuf
}

// Search performs approximate nearest-neighbor retrieval with O(log N) latency.
func (h *HNSWIndex) Search(query []float64, k, ef int) []VectorHit {
	if k <= 0 {
		return nil
	}
	if ef < k {
		ef = k
	}
	h.mu.RLock()
	defer h.mu.RUnlock()

	if h.entryID < 0 || len(h.pkMap) == 0 || len(query) != h.dim {
		return nil
	}

	sc := hnswScratchPool.Get().(*hnswScratch)
	defer hnswScratchPool.Put(sc)

	if cap(sc.qBuf) < h.dim {
		sc.qBuf = make([]float32, h.dim)
	} else {
		sc.qBuf = sc.qBuf[:h.dim]
	}
	if h.metric == MetricCosine {
		normalizeVec32Into(sc.qBuf, query)
	} else {
		convertVec32Into(sc.qBuf, query)
	}
	q := sc.qBuf

	if len(h.levels) <= 256 {
		sc.outBuf = sc.outBuf[:0]
		for id := range h.levels {
			if !h.deleted[id] {
				sc.outBuf = append(sc.outBuf, distNode{id: int32(id), dist: h.distPrepared32(q, int32(id))})
			}
		}
		sortDistNodesAsc(sc.outBuf)
		return h.collectHits(sc.outBuf, k)
	}

	curr := h.entryID
	currDist := h.distPrepared32(q, curr)
	for lc := h.maxLevel; lc >= 1; lc-- {
		curr, currDist = h.greedyStepLocked(q, curr, currDist, lc)
	}
	if delGap := len(h.levels) - len(h.pkMap); delGap > 0 && ef < k+delGap {
		ef += min(delGap, k*2)
	}
	cands := h.searchLayerLocked(q, curr, ef, 0, sc)
	return h.collectHits(cands, k)
}

func (h *HNSWIndex) collectHits(cands []distNode, k int) []VectorHit {
	hits := make([]VectorHit, 0, min(k, len(cands)))
	for i := range cands {
		id := cands[i].id
		if h.deleted[id] {
			continue
		}
		d := float64(cands[i].dist)
		if h.metric == MetricL2 {
			d = math.Sqrt(d)
		}
		hits = append(hits, VectorHit{PK: h.nodePKs[id], Distance: d})
		if len(hits) >= k {
			break
		}
	}
	return hits
}

func (h *HNSWIndex) pruneL0Locked(node, extra int32) {
	base := int(node) * h.m0Cap
	cnt := int(h.l0Counts[node])
	var candsStack [40]distNode
	cands := candsStack[:0]
	for i := 0; i < cnt; i++ {
		nb := h.l0Neighbors[base+i]
		if nb >= 0 {
			cands = append(cands, distNode{id: nb, dist: h.distNodes32(node, nb)})
		}
	}
	cands = append(cands, distNode{id: extra, dist: h.distNodes32(node, extra)})
	sortDistNodesAsc(cands)
	var selStack [36]int32
	sel := h.selectNeighborsHeuristic(cands, h.m0, selStack[:0])
	h.l0Counts[node] = uint8(len(sel))
	for i, nb := range sel {
		h.l0Neighbors[base+i] = nb
	}
	for i := len(sel); i < h.m0Cap; i++ {
		h.l0Neighbors[base+i] = -1
	}
}

func (h *HNSWIndex) pruneUpperLocked(node int32, levelIdx int) {
	m := h.upper[node][levelIdx]
	var candsStack [32]distNode
	cands := candsStack[:0]
	for nb := range m {
		cands = append(cands, distNode{id: int32(nb), dist: h.distNodes32(node, int32(nb))})
	}
	sortDistNodesAsc(cands)
	var selStack [32]int32
	sel := h.selectNeighborsHeuristic(cands, h.m, selStack[:0])
	clear(m)
	for _, nb := range sel {
		m[int(nb)] = struct{}{}
	}
}

func (h *HNSWIndex) selectNeighborsHeuristic(sortedAsc []distNode, maxConn int, out []int32) []int32 {
	out = out[:0]
	for i := range sortedAsc {
		if len(out) >= maxConn {
			break
		}
		cand := sortedAsc[i]
		good := true
		for _, chosen := range out {
			if h.distNodes32(cand.id, chosen) < cand.dist {
				good = false
				break
			}
		}
		if good {
			out = append(out, cand.id)
		}
	}
	if len(out) < maxConn {
		for i := range sortedAsc {
			if len(out) >= maxConn {
				break
			}
			cid := sortedAsc[i].id
			dup := false
			for _, x := range out {
				if x == cid {
					dup = true
					break
				}
			}
			if !dup {
				out = append(out, cid)
			}
		}
	}
	return out
}
