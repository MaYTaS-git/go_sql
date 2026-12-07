package executor

import (
	"slices"
	"sync"
)

type distNode struct {
	id   int32
	dist float32
}

type hnswMinHeap []distNode

func (h *hnswMinHeap) push(x distNode) {
	*h = append(*h, x)
	s := *h
	i := len(s) - 1
	for i > 0 {
		p := (i - 1) >> 1
		if s[p].dist <= s[i].dist {
			break
		}
		s[p], s[i] = s[i], s[p]
		i = p
	}
}

func (h *hnswMinHeap) pop() distNode {
	s := *h
	top := s[0]
	last := s[len(s)-1]
	s = s[:len(s)-1]
	if len(s) > 0 {
		s[0] = last
		i := 0
		n := len(s)
		for {
			l := 2*i + 1
			if l >= n {
				break
			}
			best := l
			if r := l + 1; r < n && s[r].dist < s[l].dist {
				best = r
			}
			if s[i].dist <= s[best].dist {
				break
			}
			s[i], s[best] = s[best], s[i]
			i = best
		}
	}
	*h = s
	return top
}

type hnswMaxHeap []distNode

func (h *hnswMaxHeap) push(x distNode) {
	*h = append(*h, x)
	s := *h
	i := len(s) - 1
	for i > 0 {
		p := (i - 1) >> 1
		if s[p].dist >= s[i].dist {
			break
		}
		s[p], s[i] = s[i], s[p]
		i = p
	}
}

func (h *hnswMaxHeap) pop() distNode {
	s := *h
	top := s[0]
	last := s[len(s)-1]
	s = s[:len(s)-1]
	if len(s) > 0 {
		s[0] = last
		i := 0
		n := len(s)
		for {
			l := 2*i + 1
			if l >= n {
				break
			}
			best := l
			if r := l + 1; r < n && s[r].dist > s[l].dist {
				best = r
			}
			if s[i].dist >= s[best].dist {
				break
			}
			s[i], s[best] = s[best], s[i]
			i = best
		}
	}
	*h = s
	return top
}

type hnswScratch struct {
	visit    []uint32
	visitGen uint32
	candMin  hnswMinHeap
	resMax   hnswMaxHeap
	qBuf     []float32
	qBytes   []uint8
	qMin     float32
	qStep    float32
	qSum     float32
	qNorm    float32
	outBuf   []distNode
}

var hnswScratchPool = sync.Pool{
	New: func() any {
		return &hnswScratch{
			candMin: make(hnswMinHeap, 0, 128),
			resMax:  make(hnswMaxHeap, 0, 128),
			outBuf:  make([]distNode, 0, 128),
		}
	},
}

func (s *hnswScratch) ensureNodes(n int) {
	if len(s.visit) < n {
		s.visit = make([]uint32, n)
		s.visitGen = 0
	}
	s.visitGen++
	if s.visitGen == 0 {
		clear(s.visit)
		s.visitGen = 1
	}
}

func sortDistNodesAsc(s []distNode) {
	slices.SortFunc(s, func(a, b distNode) int {
		if a.dist < b.dist {
			return -1
		}
		if a.dist > b.dist {
			return 1
		}
		return 0
	})
}
