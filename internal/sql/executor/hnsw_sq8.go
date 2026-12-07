package executor

import (
	"bytes"
	"math"
	"sync"
	"sync/atomic"
)

var hnswSQ8Threshold atomic.Int32

func init() {
	hnswSQ8Threshold.Store(8192)
}

// SetHNSWSQ8Threshold sets the vector count above which Bulk builds enable 8-bit scalar quantization.
func SetHNSWSQ8Threshold(n int) {
	if n < 0 {
		n = 0
	}
	hnswSQ8Threshold.Store(int32(n))
}

func hnswSQ8EnabledFor(n int) bool {
	th := int(hnswSQ8Threshold.Load())
	return th > 0 && n >= th
}

func quantizeSQ8Into(dst []uint8, src []float32) (vMin, vStep, qSum, normSq float32) {
	if len(src) == 0 {
		return 0, 0, 0, 0
	}
	mn, mx := src[0], src[0]
	var nSq float32
	for _, x := range src {
		if x < mn {
			mn = x
		}
		if x > mx {
			mx = x
		}
		nSq += x * x
	}
	span := mx - mn
	var step, inv float32
	if span > 1e-12 {
		step = span / 255.0
		inv = 255.0 / span
	}
	var sumI int32
	for i, x := range src {
		q := int32(0)
		if inv > 0 {
			q = int32((x-mn)*inv + 0.5)
			if q < 0 {
				q = 0
			} else if q > 255 {
				q = 255
			}
		}
		dst[i] = uint8(q)
		sumI += q
	}
	return mn, step, float32(sumI), nSq
}

func dotUint8Unrolled(a, b []uint8) float32 {
	n := len(a)
	var s0, s1, s2, s3 int32
	i := 0
	for ; i+7 < n; i += 8 {
		s0 += int32(a[i])*int32(b[i]) + int32(a[i+1])*int32(b[i+1])
		s1 += int32(a[i+2])*int32(b[i+2]) + int32(a[i+3])*int32(b[i+3])
		s2 += int32(a[i+4])*int32(b[i+4]) + int32(a[i+5])*int32(b[i+5])
		s3 += int32(a[i+6])*int32(b[i+6]) + int32(a[i+7])*int32(b[i+7])
	}
	s := s0 + s1 + s2 + s3
	for ; i < n; i++ {
		s += int32(a[i]) * int32(b[i])
	}
	return float32(s)
}

func sq8MetricDist(metric VectorMetric, dim int, aMin, aStep, aSum, aNorm, bMin, bStep, bSum, bNorm float32, qa, qb []uint8) float32 {
	dotQ := dotUint8Unrolled(qa, qb)
	dot := float32(dim)*aMin*bMin + aMin*bStep*bSum + bMin*aStep*aSum + aStep*bStep*dotQ
	switch metric {
	case MetricCosine:
		return 1.0 - dot
	case MetricIP:
		return -dot
	default:
		d := aNorm + bNorm - 2.0*dot
		if d < 0 {
			return 0
		}
		return d
	}
}

func (h *HNSWIndex) distPreparedSQ8(sc *hnswScratch, id int32) float32 {
	off := int(id) * h.dim
	qb := h.qVecs[off : off+h.dim]
	return sq8MetricDist(h.metric, h.dim, sc.qMin, sc.qStep, sc.qSum, sc.qNorm,
		h.qMin[id], h.qStep[id], h.qSum[id], h.qNorm[id], sc.qBytes, qb)
}

func (h *HNSWIndex) distNodesSQ8(aID, bID int32) float32 {
	oa := int(aID) * h.dim
	ob := int(bID) * h.dim
	return sq8MetricDist(h.metric, h.dim, h.qMin[aID], h.qStep[aID], h.qSum[aID], h.qNorm[aID],
		h.qMin[bID], h.qStep[bID], h.qSum[bID], h.qNorm[bID], h.qVecs[oa:oa+h.dim], h.qVecs[ob:ob+h.dim])
}

func (h *HNSWIndex) prepareNodeScratch(id int32, sc *hnswScratch) []float32 {
	off := int(id) * h.dim
	if h.isSQ8 {
		sc.qBytes = h.qVecs[off : off+h.dim]
		sc.qMin = h.qMin[id]
		sc.qStep = h.qStep[id]
		sc.qSum = h.qSum[id]
		sc.qNorm = h.qNorm[id]
		return nil
	}
	return h.vecs[off : off+h.dim]
}

func (h *HNSWIndex) prepareQueryScratch(query []float64, sc *hnswScratch) []float32 {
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
	if h.isSQ8 {
		if cap(sc.qBytes) < h.dim {
			sc.qBytes = make([]uint8, h.dim)
		} else {
			sc.qBytes = sc.qBytes[:h.dim]
		}
		sc.qMin, sc.qStep, sc.qSum, sc.qNorm = quantizeSQ8Into(sc.qBytes, sc.qBuf)
	}
	return sc.qBuf
}

func (h *HNSWIndex) appendNodeLocked(pk []byte, rawVec []float64, lvl int) (int32, []float32) {
	id := int32(len(h.levels))
	var q []float32
	if h.isSQ8 {
		var tmp [256]float32
		fbuf := tmp[:0]
		if h.dim <= len(tmp) {
			fbuf = tmp[:h.dim]
		} else {
			fbuf = make([]float32, h.dim)
		}
		if h.metric == MetricCosine {
			normalizeVec32Into(fbuf, rawVec)
		} else {
			convertVec32Into(fbuf, rawVec)
		}
		off := len(h.qVecs)
		h.qVecs = append(h.qVecs, make([]uint8, h.dim)...)
		mn, st, sm, nr := quantizeSQ8Into(h.qVecs[off:off+h.dim], fbuf)
		h.qMin = append(h.qMin, mn)
		h.qStep = append(h.qStep, st)
		h.qSum = append(h.qSum, sm)
		h.qNorm = append(h.qNorm, nr)
	} else {
		off := len(h.vecs)
		h.vecs = append(h.vecs, make([]float32, h.dim)...)
		if h.metric == MetricCosine {
			normalizeVec32Into(h.vecs[off:off+h.dim], rawVec)
		} else {
			convertVec32Into(h.vecs[off:off+h.dim], rawVec)
		}
		q = h.vecs[off : off+h.dim]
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
	return id, q
}

// compactDeletedLocked reclaims dead slots & tombstones when deleted entries exceed 25%.
func (h *HNSWIndex) compactDeletedLocked() {
	if h.dim <= 0 || h.deletedCnt == 0 {
		return
	}
	live := len(h.pkMap)
	if live == 0 {
		h.vecs, h.qVecs, h.qMin, h.qStep, h.qSum, h.qNorm = nil, nil, nil, nil, nil, nil
		h.levels, h.l0Counts, h.l0Neighbors, h.upper, h.nodePKs, h.deleted, h.nodeMu = nil, nil, nil, nil, nil, nil, nil
		h.entryID, h.maxLevel, h.deletedCnt, h.isSQ8 = -1, -1, 0, false
		return
	}
	pks := make([][]byte, 0, live)
	vecs := make([][]float64, 0, live)
	for i, pk := range h.nodePKs {
		if h.deleted[i] {
			continue
		}
		pks = append(pks, bytes.Clone(pk))
		fv := make([]float64, h.dim)
		off := i * h.dim
		if h.isSQ8 {
			mn, st := h.qMin[i], h.qStep[i]
			for d := 0; d < h.dim; d++ {
				fv[d] = float64(mn + st*float32(h.qVecs[off+d]))
			}
		} else {
			for d := 0; d < h.dim; d++ {
				fv[d] = float64(h.vecs[off+d])
			}
		}
		vecs = append(vecs, fv)
	}
	h.vecs, h.qVecs, h.qMin, h.qStep, h.qSum, h.qNorm = nil, nil, nil, nil, nil, nil
	h.levels, h.l0Counts, h.l0Neighbors, h.upper, h.nodePKs, h.deleted, h.nodeMu = nil, nil, nil, nil, nil, nil, nil
	h.pkMap = make(map[string]int32, live)
	h.entryID, h.maxLevel, h.deletedCnt = -1, -1, 0
	h.buildBulkLocked(pks, vecs)
}

var _ = math.Sqrt
