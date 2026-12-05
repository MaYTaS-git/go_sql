package executor

import (
	"bytes"
	"math"
	"sync"
)

// VectorMetric selects the distance function used by an HNSW index.
type VectorMetric uint8

const (
	MetricCosine VectorMetric = 0
	MetricL2     VectorMetric = 1
	MetricIP     VectorMetric = 2
)

// VectorHit represents one ANN search match ordered by ascending distance.
type VectorHit struct {
	PK       []byte
	Distance float64
}

// HNSWIndex implements an in-memory Hierarchical Navigable Small World graph over contiguous float64 arenas.
type HNSWIndex struct {
	mu          sync.RWMutex
	dim         int
	metric      VectorMetric
	m           int
	m0          int
	m0Cap       int
	efConst     int
	levelMult   float64
	maxLevel    int
	entryID     int32
	vecs        []float32
	levels      []uint8
	l0Neighbors []int32
	l0Counts    []uint8
	upper       [][]map[int]struct{}
	nodePKs     [][]byte
	pkMap       map[string]int32
	deleted     []bool
	nodeMu      []sync.Mutex
	rng         uint64
}

// NewHNSWIndex constructs an HNSW graph index for vectors of dimension dim.
func NewHNSWIndex(dim int, metric VectorMetric) *HNSWIndex {
	const m = 12
	const m0 = 24
	const m0Cap = 32
	return &HNSWIndex{
		dim:       dim,
		metric:    metric,
		m:         m,
		m0:        m0,
		m0Cap:     m0Cap,
		efConst:   40,
		levelMult: 1.0 / math.Log(float64(m)),
		maxLevel:  -1,
		entryID:   -1,
		pkMap:     make(map[string]int32),
		rng:       0x9e3779b97f4a7c15,
	}
}

// Reserve pre-allocates contiguous arenas for n expected vectors to eliminate slice growth during bulk builds.
func (h *HNSWIndex) Reserve(n, dim int) {
	if n <= 0 {
		return
	}
	h.mu.Lock()
	defer h.mu.Unlock()
	if dim > 0 && cap(h.vecs) < n*dim {
		v := make([]float32, len(h.vecs), n*dim)
		copy(v, h.vecs)
		h.vecs = v
	}
	if cap(h.levels) < n {
		lv := make([]uint8, len(h.levels), n)
		copy(lv, h.levels)
		h.levels = lv
		lc := make([]uint8, len(h.l0Counts), n)
		copy(lc, h.l0Counts)
		h.l0Counts = lc
		ln := make([]int32, len(h.l0Neighbors), n*h.m0Cap)
		copy(ln, h.l0Neighbors)
		h.l0Neighbors = ln
		up := make([][]map[int]struct{}, len(h.upper), n)
		copy(up, h.upper)
		h.upper = up
		pk := make([][]byte, len(h.nodePKs), n)
		copy(pk, h.nodePKs)
		h.nodePKs = pk
		dl := make([]bool, len(h.deleted), n)
		copy(dl, h.deleted)
		h.deleted = dl
		nm := make([]sync.Mutex, len(h.nodeMu), n)
		h.nodeMu = nm
	}
}

func (h *HNSWIndex) nextRandLevel() int {
	h.rng ^= h.rng >> 12
	h.rng ^= h.rng << 25
	h.rng ^= h.rng >> 27
	u := float64((h.rng*0x2545F4914F6CDD1D)>>11) / float64(uint64(1)<<53)
	if u < 1e-12 {
		u = 1e-12
	}
	lvl := int(-math.Log(u) * h.levelMult)
	if lvl > 16 {
		lvl = 16
	}
	return lvl
}

func (h *HNSWIndex) distPrepared32(q []float32, id int32) float32 {
	v := h.vecs[int(id)*h.dim : (int(id)+1)*h.dim]
	switch h.metric {
	case MetricCosine:
		return 1.0 - InnerProduct32(q, v)
	case MetricIP:
		return -InnerProduct32(q, v)
	default:
		return L2DistanceSquared32(q, v)
	}
}

func (h *HNSWIndex) distNodes32(aID, bID int32) float32 {
	va := h.vecs[int(aID)*h.dim : (int(aID)+1)*h.dim]
	vb := h.vecs[int(bID)*h.dim : (int(bID)+1)*h.dim]
	switch h.metric {
	case MetricCosine:
		return 1.0 - InnerProduct32(va, vb)
	case MetricIP:
		return -InnerProduct32(va, vb)
	default:
		return L2DistanceSquared32(va, vb)
	}
}

// Upsert inserts or updates a vector associated with pk.
func (h *HNSWIndex) Upsert(pk []byte, rawVec []float64) {
	if len(rawVec) == 0 {
		return
	}
	h.mu.Lock()
	h.upsertLocked(pk, rawVec)
	h.mu.Unlock()
}

func (h *HNSWIndex) upsertLocked(pk []byte, rawVec []float64) {
	if h.dim == 0 {
		h.dim = len(rawVec)
	}
	if len(rawVec) != h.dim {
		return
	}
	if oldID, exists := h.pkMap[string(pk)]; exists {
		h.deleted[oldID] = true
	}

	id := int32(len(h.levels))
	lvl := h.nextRandLevel()

	off := len(h.vecs)
	h.vecs = append(h.vecs, make([]float32, h.dim)...)
	if h.metric == MetricCosine {
		normalizeVec32Into(h.vecs[off:off+h.dim], rawVec)
	} else {
		convertVec32Into(h.vecs[off:off+h.dim], rawVec)
	}
	h.levels = append(h.levels, uint8(lvl))
	h.l0Counts = append(h.l0Counts, 0)
	base0 := len(h.l0Neighbors)
	h.l0Neighbors = append(h.l0Neighbors, make([]int32, h.m0Cap)...)
	for i := 0; i < h.m0Cap; i++ {
		h.l0Neighbors[base0+i] = -1
	}
	var up []map[int]struct{}
	if lvl > 0 {
		up = make([]map[int]struct{}, lvl)
		for l := range lvl {
			up[l] = make(map[int]struct{}, h.m)
		}
	}
	h.upper = append(h.upper, up)
	pkClone := bytes.Clone(pk)
	h.nodePKs = append(h.nodePKs, pkClone)
	h.deleted = append(h.deleted, false)
	h.nodeMu = append(h.nodeMu, sync.Mutex{})
	h.pkMap[string(pkClone)] = id

	q := h.vecs[off : off+h.dim]
	if h.entryID < 0 {
		h.entryID = id
		h.maxLevel = lvl
		return
	}

	sc := hnswScratchPool.Get().(*hnswScratch)
	sc.ensureNodes(int(id) + 1)
	defer hnswScratchPool.Put(sc)

	curr := h.entryID
	currDist := h.distPrepared32(q, curr)
	for lc := h.maxLevel; lc > lvl; lc-- {
		curr, currDist = h.greedyStepLocked(q, curr, currDist, lc)
	}
	topConn := min(lvl, h.maxLevel)
	for lc := topConn; lc >= 0; lc-- {
		cands := h.searchLayerLocked(q, curr, h.efConst, lc, sc)
		maxConn := h.m
		if lc == 0 {
			maxConn = h.m0
		}
		var selBuf [36]int32
		sel := h.selectNeighborsHeuristic(cands, maxConn, selBuf[:0])
		for _, nb := range sel {
			h.addEdgeLocked(id, nb, lc)
			h.addEdgeLocked(nb, id, lc)
		}
		if len(sel) > 0 {
			curr = sel[0]
		}
	}
	if lvl > h.maxLevel {
		h.maxLevel = lvl
		h.entryID = id
	}
}

// Delete marks pk removed from future search results while keeping routing links intact.
func (h *HNSWIndex) Delete(pk []byte) {
	h.mu.Lock()
	if id, ok := h.pkMap[string(pk)]; ok {
		h.deleted[id] = true
		delete(h.pkMap, string(pk))
	}
	h.mu.Unlock()
}

// Len returns the number of active vectors currently indexed.
func (h *HNSWIndex) Len() int {
	h.mu.RLock()
	n := len(h.pkMap)
	h.mu.RUnlock()
	return n
}

func (h *HNSWIndex) addEdgeLocked(src, dst int32, level int) {
	if level == 0 {
		cnt := int(h.l0Counts[src])
		base := int(src) * h.m0Cap
		for i := 0; i < cnt; i++ {
			if h.l0Neighbors[base+i] == dst {
				return
			}
		}
		if cnt < h.m0Cap {
			h.l0Neighbors[base+cnt] = dst
			h.l0Counts[src] = uint8(cnt + 1)
			return
		}
		h.pruneL0Locked(src, dst)
		return
	}
	idx := level - 1
	if idx < len(h.upper[src]) {
		m := h.upper[src][idx]
		m[int(dst)] = struct{}{}
		if len(m) > h.m+4 {
			h.pruneUpperLocked(src, idx)
		}
	}
}
