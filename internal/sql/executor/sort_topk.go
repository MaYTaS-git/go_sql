package executor

import (
	"slices"

	"gosql/internal/catalog"
)

type topKIntItem struct {
	key  int64
	seq  uint64
	slot uint32
	null bool
}

type topKFloatItem struct {
	key  float64
	seq  uint64
	slot uint32
	null bool
}

type topKStrItem struct {
	key  string
	seq  uint64
	slot uint32
	null bool
}

func (s *SortExecutor) scanTopKInt(schema []catalog.Column, colIdx int, desc bool) error {
	items := make([]topKIntItem, 0, min(s.topK, 1024))
	var owned []*BatchChunk
	var seq uint64
	full, hasThresh := false, false
	var thresh int64

	better := func(a, b topKIntItem) bool {
		if a.null != b.null {
			if desc {
				return !a.null
			}
			return a.null
		}
		if !a.null && a.key != b.key {
			if desc {
				return a.key > b.key
			}
			return a.key < b.key
		}
		return a.seq < b.seq
	}

	for {
		chunk, err := s.child.Next()
		if err != nil {
			freeOwnedChunks(owned)
			return err
		}
		if chunk == nil {
			break
		}
		cv := &chunk.Columns[colIdx]
		nulls := cv.Nulls
		vals := cv.Int64s
		hasSel := chunk.HasSel
		selVec := chunk.SelVector
		n := chunk.Length
		for i := 0; i < n; i++ {
			actual := i
			if hasSel {
				actual = int(selVec[i])
			}
			isNull := nulls[actual]
			var v int64
			if !isNull {
				v = vals[actual]
				if hasThresh {
					if desc {
						if v <= thresh {
							seq++
							continue
						}
					} else if v >= thresh {
						seq++
						continue
					}
				}
			} else if full && desc {
				seq++
				continue
			}
			cand := topKIntItem{key: v, seq: seq, null: isNull}
			seq++
			if full && !better(cand, items[0]) {
				continue
			}
			if len(items) < s.topK {
				var slot uint32
				owned, slot = appendChunkRowSlot(owned, schema, chunk, i, actual)
				cand.slot = slot
				items = append(items, cand)
				for c := len(items) - 1; c > 0; {
					p := (c - 1) >> 1
					if !better(items[p], items[c]) {
						break
					}
					items[p], items[c] = items[c], items[p]
					c = p
				}
				full = len(items) == s.topK
			} else {
				slot := items[0].slot
				copyChunkRowToSlot(owned[slot>>16], int(slot&0xFFFF), chunk, i, actual)
				cand.slot = slot
				items[0] = cand
				siftDownTopK(items, better)
			}
			hasThresh = full && !items[0].null
			if hasThresh {
				thresh = items[0].key
			}
		}
	}

	slices.SortFunc(items, func(a, b topKIntItem) int {
		if better(a, b) {
			return -1
		}
		return 1
	})
	refs := make([]uint32, len(items))
	for i := range items {
		refs[i] = items[i].slot
	}
	s.ownedChunks = owned
	s.sortedRefs = refs
	return nil
}

func (s *SortExecutor) scanTopKFloat(schema []catalog.Column, colIdx int, desc bool) error {
	items := make([]topKFloatItem, 0, min(s.topK, 1024))
	var owned []*BatchChunk
	var seq uint64
	full, hasThresh := false, false
	var thresh float64

	better := func(a, b topKFloatItem) bool {
		if a.null != b.null {
			if desc {
				return !a.null
			}
			return a.null
		}
		if !a.null && a.key != b.key {
			if desc {
				return a.key > b.key
			}
			return a.key < b.key
		}
		return a.seq < b.seq
	}

	for {
		chunk, err := s.child.Next()
		if err != nil {
			freeOwnedChunks(owned)
			return err
		}
		if chunk == nil {
			break
		}
		cv := &chunk.Columns[colIdx]
		nulls := cv.Nulls
		vals := cv.Float64s
		hasSel := chunk.HasSel
		selVec := chunk.SelVector
		n := chunk.Length
		for i := 0; i < n; i++ {
			actual := i
			if hasSel {
				actual = int(selVec[i])
			}
			isNull := nulls[actual]
			var v float64
			if !isNull {
				v = vals[actual]
				if hasThresh {
					if desc {
						if v <= thresh {
							seq++
							continue
						}
					} else if v >= thresh {
						seq++
						continue
					}
				}
			} else if full && desc {
				seq++
				continue
			}
			cand := topKFloatItem{key: v, seq: seq, null: isNull}
			seq++
			if full && !better(cand, items[0]) {
				continue
			}
			if len(items) < s.topK {
				var slot uint32
				owned, slot = appendChunkRowSlot(owned, schema, chunk, i, actual)
				cand.slot = slot
				items = append(items, cand)
				for c := len(items) - 1; c > 0; {
					p := (c - 1) >> 1
					if !better(items[p], items[c]) {
						break
					}
					items[p], items[c] = items[c], items[p]
					c = p
				}
				full = len(items) == s.topK
			} else {
				slot := items[0].slot
				copyChunkRowToSlot(owned[slot>>16], int(slot&0xFFFF), chunk, i, actual)
				cand.slot = slot
				items[0] = cand
				siftDownTopK(items, better)
			}
			hasThresh = full && !items[0].null
			if hasThresh {
				thresh = items[0].key
			}
		}
	}

	slices.SortFunc(items, func(a, b topKFloatItem) int {
		if better(a, b) {
			return -1
		}
		return 1
	})
	refs := make([]uint32, len(items))
	for i := range items {
		refs[i] = items[i].slot
	}
	s.ownedChunks = owned
	s.sortedRefs = refs
	return nil
}
