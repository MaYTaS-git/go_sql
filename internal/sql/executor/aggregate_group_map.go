package executor

import (
	"encoding/binary"
	"unsafe"
)

type fastIntEntry struct {
	key       int64
	slotPlus1 uint32
}

type fastIntMap struct {
	entries []fastIntEntry
	count   int
}

func (m *fastIntMap) init(capPow2 int) {
	m.entries = make([]fastIntEntry, capPow2)
	m.count = 0
}

func (m *fastIntMap) grow() {
	old := m.entries
	next := make([]fastIntEntry, len(old)*2)
	mask := uint32(len(next) - 1)
	for _, e := range old {
		if e.slotPlus1 == 0 {
			continue
		}
		idx := uint32(mix64Fast(uint64(e.key))) & mask
		for next[idx].slotPlus1 != 0 {
			idx = (idx + 1) & mask
		}
		next[idx] = e
	}
	m.entries = next
}

type fastStrEntry struct {
	hash      uint64
	key       string
	slotPlus1 uint32
}

type fastStrMap struct {
	entries []fastStrEntry
	count   int
}

func (m *fastStrMap) init(capPow2 int) {
	m.entries = make([]fastStrEntry, capPow2)
	m.count = 0
}

func (m *fastStrMap) grow() {
	old := m.entries
	next := make([]fastStrEntry, len(old)*2)
	mask := uint32(len(next) - 1)
	for _, e := range old {
		if e.slotPlus1 == 0 {
			continue
		}
		idx := uint32(e.hash) & mask
		for next[idx].slotPlus1 != 0 {
			idx = (idx + 1) & mask
		}
		next[idx] = e
	}
	m.entries = next
}

func mix64Fast(x uint64) uint64 {
	x *= 0x9e3779b97f4a7c15
	x ^= x >> 30
	x *= 0xbf58476d1ce4e5b9
	x ^= x >> 27
	return x
}

func hashStrFast(s string) uint64 {
	n := len(s)
	if n == 0 {
		return 0x9e3779b97f4a7c15
	}
	h := 14695981039346656037 ^ uint64(n)*0x9e3779b97f4a7c15
	b := unsafe.Slice(unsafe.StringData(s), n)
	i := 0
	for i+8 <= n {
		h = (h ^ binary.LittleEndian.Uint64(b[i:])) * 0x100000001b3
		i += 8
	}
	for i < n {
		h = (h ^ uint64(b[i])) * 0x100000001b3
		i++
	}
	return mix64Fast(h)
}

type strSlab struct {
	bufs [][]byte
	cur  []byte
}

func (s *strSlab) intern(v string) string {
	if len(v) == 0 {
		return ""
	}
	if len(s.cur)+len(v) > cap(s.cur) {
		sz := 16384
		if len(v) > sz {
			sz = len(v)
		}
		s.cur = make([]byte, 0, sz)
		s.bufs = append(s.bufs, s.cur)
	}
	off := len(s.cur)
	s.cur = append(s.cur, v...)
	return unsafe.String(&s.cur[off], len(v))
}
