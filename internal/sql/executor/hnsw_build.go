package executor

import (
	"bytes"
	"runtime"
	"sync"
	"sync/atomic"
)

// BuildBulk constructs the HNSW graph over many vectors concurrently using fine-grained per-node mutexes
// on normalized float32 arenas, accelerating bulk CREATE INDEX builds by up to core count.
func (h *HNSWIndex) BuildBulk(pks [][]byte, rawVecs [][]float64) {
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

	h.mu.Lock()
	defer h.mu.Unlock()

	if len(h.levels) > 0 {
		for _, idx := range keep {
			h.upsertLocked(pks[idx], rawVecs[idx])
		}
		return
	}

	h.dim = dim
	h.vecs = make([]float32, n*dim)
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
		pkClone := bytes.Clone(pks[srcIdx])
		h.nodePKs[id] = pkClone
		h.pkMap[string(pkClone)] = int32(id)
	}

	// Parallelize float64 -> normalized float32 copy & conversion.
	workers := runtime.GOMAXPROCS(0)
	if workers > 8 {
		workers = 8
	}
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
			for id := sIdx; id < eIdx; id++ {
				rv := rawVecs[keep[id]]
				dst := h.vecs[id*dim : (id+1)*dim]
				if h.metric == MetricCosine {
					normalizeVec32Into(dst, rv)
				} else {
					convertVec32Into(dst, rv)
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
}

func (h *HNSWIndex) insertPreallocNode(id int32, entryMu *sync.Mutex, sc *hnswScratch) {
	q := h.vecs[int(id)*h.dim : (int(id)+1)*h.dim]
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

	currDist := h.distPrepared32(q, curr)
	for lc := maxLvl; lc > lvl; lc-- {
		curr, currDist = h.greedyStepConcurrent(q, curr, currDist, lc, entryMu != nil)
	}
	topConn := min(lvl, maxLvl)
	for lc := topConn; lc >= 0; lc-- {
		cands := h.searchLayerConcurrent(q, curr, h.efConst, lc, sc, entryMu != nil)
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
