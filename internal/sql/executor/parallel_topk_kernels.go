package executor

import (
	"slices"

	"gosql/internal/catalog"
)

func sortWorkerChunkOrder(chunks []cachedChunk, order []int, sortCol int, dt catalog.DataType, desc bool) {
	slices.SortFunc(order, func(a, b int) int {
		za, zb := chunks[a].Cols[sortCol].Zone, chunks[b].Cols[sortCol].Zone
		if !za.Computed || !zb.Computed || za.AllNull || zb.AllNull {
			return a - b
		}
		if isIntType(dt) {
			if desc {
				if za.MaxI != zb.MaxI {
					if za.MaxI > zb.MaxI {
						return -1
					}
					return 1
				}
			} else if za.MinI != zb.MinI {
				if za.MinI < zb.MinI {
					return -1
				}
				return 1
			}
		} else if isFloatType(dt) {
			if desc {
				if za.MaxF != zb.MaxF {
					if za.MaxF > zb.MaxF {
						return -1
					}
					return 1
				}
			} else if za.MinF != zb.MinF {
				if za.MinF < zb.MinF {
					return -1
				}
				return 1
			}
		} else if desc {
			if za.MaxS != zb.MaxS {
				if za.MaxS > zb.MaxS {
					return -1
				}
				return 1
			}
		} else if za.MinS != zb.MinS {
			if za.MinS < zb.MinS {
				return -1
			}
			return 1
		}
		return a - b
	})
}

func scanTopKFullNoNull(heap []topKHit, topK, cIdx, n int, cv cachedColVec, dt catalog.DataType, desc bool) []topKHit {
	if isIntType(dt) {
		vals := cv.Int64s[:n]
		full := len(heap) == topK && !heap[0].isNull
		thresh := int64(0)
		if full {
			thresh = heap[0].keyI
		}
		for i, v := range vals {
			if full {
				if desc {
					if v < thresh {
						continue
					}
				} else if v > thresh {
					continue
				}
			}
			cand := topKHit{chunkIdx: cIdx, rowIdx: i, seq: (uint64(cIdx) << 16) | uint64(i), keyI: v}
			heap = pushTopKHeap(heap, topK, cand, dt, desc)
			if len(heap) == topK && !heap[0].isNull {
				full = true
				thresh = heap[0].keyI
			}
		}
		return heap
	}
	if isFloatType(dt) {
		vals := cv.Float64s[:n]
		full := len(heap) == topK && !heap[0].isNull
		thresh := 0.0
		if full {
			thresh = heap[0].keyF
		}
		for i, v := range vals {
			if full {
				if desc {
					if v < thresh {
						continue
					}
				} else if v > thresh {
					continue
				}
			}
			cand := topKHit{chunkIdx: cIdx, rowIdx: i, seq: (uint64(cIdx) << 16) | uint64(i), keyF: v}
			heap = pushTopKHeap(heap, topK, cand, dt, desc)
			if len(heap) == topK && !heap[0].isNull {
				full = true
				thresh = heap[0].keyF
			}
		}
		return heap
	}
	vals := cv.Strings[:n]
	for i, v := range vals {
		if len(heap) == topK && !heap[0].isNull {
			if desc {
				if v < heap[0].keyS {
					continue
				}
			} else if v > heap[0].keyS {
				continue
			}
		}
		cand := topKHit{chunkIdx: cIdx, rowIdx: i, seq: (uint64(cIdx) << 16) | uint64(i), keyS: v}
		heap = pushTopKHeap(heap, topK, cand, dt, desc)
	}
	return heap
}

func scanTopKFullNulls(heap []topKHit, topK, cIdx, n int, cv cachedColVec, dt catalog.DataType, desc bool) []topKHit {
	for i := 0; i < n; i++ {
		cand := makeTopKHit(cIdx, i, cv, dt)
		heap = pushTopKHeap(heap, topK, cand, dt, desc)
	}
	return heap
}

func scanTopKSubset(heap []topKHit, topK, cIdx int, cv cachedColVec, dt catalog.DataType, desc bool, sel []uint16) []topKHit {
	for _, r := range sel {
		cand := makeTopKHit(cIdx, int(r), cv, dt)
		heap = pushTopKHeap(heap, topK, cand, dt, desc)
	}
	return heap
}

func makeTopKHit(cIdx, rowIdx int, cv cachedColVec, dt catalog.DataType) topKHit {
	cand := topKHit{
		chunkIdx: cIdx,
		rowIdx:   rowIdx,
		seq:      (uint64(cIdx) << 16) | uint64(rowIdx),
		isNull:   cv.Nulls[rowIdx],
	}
	if !cand.isNull {
		if isIntType(dt) {
			cand.keyI = cv.Int64s[rowIdx]
		} else if isFloatType(dt) {
			cand.keyF = cv.Float64s[rowIdx]
		} else {
			cand.keyS = cv.Strings[rowIdx]
		}
	}
	return cand
}

func pushTopKHeap(h []topKHit, k int, cand topKHit, dt catalog.DataType, desc bool) []topKHit {
	if len(h) < k {
		h = append(h, cand)
		i := len(h) - 1
		for i > 0 {
			p := (i - 1) / 2
			if !topKBetter(h[p], h[i], dt, desc) {
				break
			}
			h[p], h[i] = h[i], h[p]
			i = p
		}
		return h
	}
	if !topKBetter(cand, h[0], dt, desc) {
		return h
	}
	h[0] = cand
	i := 0
	n := len(h)
	for {
		l := 2*i + 1
		if l >= n {
			break
		}
		worst := l
		if r := l + 1; r < n && topKBetter(h[worst], h[r], dt, desc) {
			worst = r
		}
		if !topKBetter(h[i], h[worst], dt, desc) {
			break
		}
		h[i], h[worst] = h[worst], h[i]
		i = worst
	}
	return h
}

func topKBetter(a, b topKHit, dt catalog.DataType, desc bool) bool {
	if c := cmpTopKHit(a, b, dt, desc); c != 0 {
		return c < 0
	}
	return a.seq < b.seq
}

func cmpTopKHit(a, b topKHit, dt catalog.DataType, desc bool) int {
	if a.isNull != b.isNull {
		c := 1
		if a.isNull {
			c = -1
		}
		if desc {
			return -c
		}
		return c
	}
	if a.isNull {
		return 0
	}
	var c int
	if isIntType(dt) {
		if a.keyI < b.keyI {
			c = -1
		} else if a.keyI > b.keyI {
			c = 1
		}
	} else if isFloatType(dt) {
		if a.keyF < b.keyF {
			c = -1
		} else if a.keyF > b.keyF {
			c = 1
		}
	} else {
		if a.keyS < b.keyS {
			c = -1
		} else if a.keyS > b.keyS {
			c = 1
		}
	}
	if desc {
		return -c
	}
	return c
}
