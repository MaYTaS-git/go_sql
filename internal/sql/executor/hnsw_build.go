package executor

import (
	"sync"
	"sync/atomic"
	"unsafe"
)

// BuildBulk constructs the HNSW graph over many vectors concurrently using fine-grained per-node mutexes
// on normalized float32 arenas, accelerating bulk CREATE INDEX builds by up to core count.
func (h *HNSWIndex) BuildBulk(pks [][]byte, rawVecs [][]float64) {
	h.mu.Lock()
	defer h.mu.Unlock()
	h.buildBulkLocked(pks, rawVecs)
}

func (h *HNSWIndex) buildBulkLocked(pks [][]byte, rawVecs [][]float64) {
	if len(pks) == 0 || len(pks) != len(rawVecs) {
		return
	}
	dim := 0
	for _, rv := range rawVecs {
		if len(rv) > 0 {
			dim = len(rv)
			break
		}
	}
	if dim == 0 {
		return
	}

	// Collect deduplicated valid vectors (last occurrence wins if duplicate PK).
	keep := make([]int, 0, len(pks))
	seen := make(map[string]int, len(pks))
	for i := range pks {
		if len(rawVecs[i]) != dim {
			continue
		}
		k := string(pks[i])
		if pos, dup := seen[k]; dup {
			keep[pos] = i
		} else {
			seen[k] = len(keep)
			keep = append(keep, i)
		}
	}
	n := len(keep)
	if n == 0 {
		return
	}

	if len(h.levels) > 0 {
		for _, idx := range keep {
			h.upsertLocked(pks[idx], rawVecs[idx])
		}
		return
	}

	h.dim = dim
	h.isSQ8 = hnswSQ8EnabledFor(n)
	if h.isSQ8 {
		h.qVecs = make([]uint8, n*dim)
		h.qMin = make([]float32, n)
		h.qStep = make([]float32, n)
		h.qSum = make([]float32, n)
		h.qNorm = make([]float32, n)
	} else {
		h.vecs = make([]float32, n*dim)
	}
	h.levels = make([]uint8, n)
	h.l0Counts = make([]uint8, n)
	h.l0Neighbors = make([]int32, n*h.m0Cap)
	for i := range h.l0Neighbors {
		h.l0Neighbors[i] = -1
	}
	h.upper = make([][]map[int]struct{}, n)
	h.nodePKs = make([][]byte, n)
	h.deleted = make([]bool, n)
	h.pkMap = make(map[string]int32, n)
	h.nodeMu = make([]sync.Mutex, n)

	pkBytes := 0
	for _, srcIdx := range keep {
		pkBytes += len(pks[srcIdx])
	}
	pkArena := make([]byte, pkBytes)
	pkOff := 0
	for id, srcIdx := range keep {
		lvl := h.nextRandLevel()
		h.levels[id] = uint8(lvl)
		if lvl > 0 {
			up := make([]map[int]struct{}, lvl)
			for l := 0; l < lvl; l++ {
				up[l] = make(map[int]struct{}, h.m)
			}
			h.upper[id] = up
		}
		rawPK := pks[srcIdx]
		if len(rawPK) > 0 {
			pkSlice := pkArena[pkOff : pkOff+len(rawPK) : pkOff+len(rawPK)]
			copy(pkSlice, rawPK)
			pkOff += len(rawPK)
			h.nodePKs[id] = pkSlice
			h.pkMap[unsafe.String(&pkSlice[0], len(pkSlice))] = int32(id)
		} else {
			h.nodePKs[id] = []byte{}
			h.pkMap[""] = int32(id)
		}
	}

	// Parallelize float64 -> normalized float32 copy & conversion.
	workers := parallelWorkerCount(0)
	if n < 256 {
		workers = 1
	}
	var wg sync.WaitGroup
	wg.Add(workers)
	for w := 0; w < workers; w++ {
		lo := (w * n) / workers
		hi := ((w + 1) * n) / workers
		go func(sIdx, eIdx int) {
			defer wg.Done()
			var fbuf []float32
			if h.isSQ8 {
				fbuf = make([]float32, dim)
			}
			for id := sIdx; id < eIdx; id++ {
				rv := rawVecs[keep[id]]
				if h.isSQ8 {
					if h.metric == MetricCosine {
						normalizeVec32Into(fbuf, rv)
					} else {
						convertVec32Into(fbuf, rv)
					}
					h.qMin[id], h.qStep[id], h.qSum[id], h.qNorm[id] = quantizeSQ8Into(h.qVecs[id*dim:(id+1)*dim], fbuf)
				} else {
					dst := h.vecs[id*dim : (id+1)*dim]
					if h.metric == MetricCosine {
						normalizeVec32Into(dst, rv)
					} else {
						convertVec32Into(dst, rv)
					}
				}
			}
		}(lo, hi)
	}
	wg.Wait()

	h.entryID = 0
	h.maxLevel = int(h.levels[0])

	seed := min(32, n)
	sc := hnswScratchPool.Get().(*hnswScratch)
	sc.ensureNodes(n)
	for id := 1; id < seed; id++ {
		h.insertPreallocNode(int32(id), nil, sc)
	}
	hnswScratchPool.Put(sc)

	if n <= seed {
		return
	}

	var entryMu sync.Mutex
	var nextID atomic.Int32
	nextID.Store(int32(seed))

	wg.Add(workers)
	for w := 0; w < workers; w++ {
		go func() {
			defer wg.Done()
			wsc := hnswScratchPool.Get().(*hnswScratch)
			defer hnswScratchPool.Put(wsc)
			for {
				start := int(nextID.Add(16) - 16)
				if start >= n {
					return
				}
				end := start + 16
				if end > n {
					end = n
				}
				for id := start; id < end; id++ {
					h.insertPreallocNode(int32(id), &entryMu, wsc)
				}
			}
		}()
	}
	wg.Wait()
	h.repairOrphansLocked()
}

// repairOrphansLocked ensures early outliers/low-indegree nodes link bidirectionally with their true neighbors in the completed graph.
func (h *HNSWIndex) repairOrphansLocked() {
	n := len(h.levels)
	if n <= 1 || h.entryID < 0 {
		return
	}
	inDeg := make([]int32, n)
	for u := 0; u < n; u++ {
		base := u * h.m0Cap
		cnt := int(h.l0Counts[u])
		for i := 0; i < cnt; i++ {
			if nb := h.l0Neighbors[base+i]; nb >= 0 && int(nb) < n {
				inDeg[nb]++
			}
		}
	}
	sc := hnswScratchPool.Get().(*hnswScratch)
	sc.ensureNodes(n)
	defer hnswScratchPool.Put(sc)

	for id := 0; id < n; id++ {
		if int32(id) == h.entryID || inDeg[id] > 3 || h.deleted[id] {
			continue
		}
		q := h.prepareNodeScratch(int32(id), sc)
		curr := h.entryID
		currDist := h.distPreparedSc(q, sc, curr)
		for lc := h.maxLevel; lc >= 1; lc-- {
			curr, currDist = h.greedyStepScratch(q, sc, curr, currDist, lc, false)
		}
		cands := h.searchLayerScratch(q, sc, curr, h.efConst, 0, false)
		added := 0
		for _, cand := range cands {
			nb := cand.id
			if nb < 0 || nb == int32(id) {
				continue
			}
			h.addEdgeLocked(int32(id), nb, 0)
			h.addEdgeLocked(nb, int32(id), 0)
			inDeg[id]++
			added++
			if added >= 4 {
				break
			}
		}
	}
}

func (h *HNSWIndex) insertPreallocNode(id int32, entryMu *sync.Mutex, sc *hnswScratch) {
	q := h.prepareNodeScratch(id, sc)
	lvl := int(h.levels[id])

	var curr int32
	var maxLvl int
	if entryMu != nil {
		entryMu.Lock()
		curr = h.entryID
		maxLvl = h.maxLevel
		entryMu.Unlock()
	} else {
		curr = h.entryID
		maxLvl = h.maxLevel
	}

	currDist := h.distPreparedSc(q, sc, curr)
	for lc := maxLvl; lc > lvl; lc-- {
		curr, currDist = h.greedyStepScratch(q, sc, curr, currDist, lc, entryMu != nil)
	}
	topConn := min(lvl, maxLvl)
	for lc := topConn; lc >= 0; lc-- {
		cands := h.searchLayerScratch(q, sc, curr, h.efConst, lc, entryMu != nil)
		maxConn := h.m
		if lc == 0 {
			maxConn = h.m0
		}
		var selBuf [36]int32
		sel := h.selectNeighborsHeuristic(cands, maxConn, selBuf[:0])
		for _, nb := range sel {
			h.addEdgeConcurrent(id, nb, lc, entryMu != nil)
			h.addEdgeConcurrent(nb, id, lc, entryMu != nil)
		}
		if len(sel) > 0 {
			curr = sel[0]
		}
	}
	if lvl > maxLvl {
		if entryMu != nil {
			entryMu.Lock()
		}
		if lvl > h.maxLevel {
			h.maxLevel = lvl
			h.entryID = id
		}
		if entryMu != nil {
			entryMu.Unlock()
		}
	}
}
