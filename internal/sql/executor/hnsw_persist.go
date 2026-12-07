package executor

import (
	"bytes"
	"encoding/binary"
	"math"
	"sync"

	"gosql/internal/storage"
)

// MarshalBinary serializes the HNSW graph compactly for Pebble persistence.
func (h *HNSWIndex) MarshalBinary() []byte {
	h.mu.RLock()
	defer h.mu.RUnlock()

	n := len(h.levels)
	var b []byte
	if h.isSQ8 {
		b = binary.BigEndian.AppendUint32(b, 0x484E5334) // "HNS4" (SQ8)
	} else {
		b = binary.BigEndian.AppendUint32(b, 0x484E5333) // "HNS3" (float32)
	}
	b = binary.BigEndian.AppendUint32(b, uint32(h.dim))
	b = append(b, byte(h.metric), byte(h.m), byte(h.m0), byte(h.m0Cap), byte(h.maxLevel+1))
	b = binary.BigEndian.AppendUint32(b, uint32(h.entryID))
	b = binary.BigEndian.AppendUint32(b, uint32(n))
	if h.isSQ8 {
		for i := 0; i < n; i++ {
			b = binary.LittleEndian.AppendUint32(b, math.Float32bits(h.qMin[i]))
			b = binary.LittleEndian.AppendUint32(b, math.Float32bits(h.qStep[i]))
			b = binary.LittleEndian.AppendUint32(b, math.Float32bits(h.qSum[i]))
			b = binary.LittleEndian.AppendUint32(b, math.Float32bits(h.qNorm[i]))
		}
		b = append(b, h.qVecs...)
	} else {
		for _, f := range h.vecs {
			b = binary.LittleEndian.AppendUint32(b, math.Float32bits(f))
		}
	}
	b = append(b, h.levels...)
	b = append(b, h.l0Counts...)
	for _, nb := range h.l0Neighbors {
		b = binary.BigEndian.AppendUint32(b, uint32(nb))
	}
	for i := 0; i < n; i++ {
		if h.deleted[i] {
			b = append(b, 1)
		} else {
			b = append(b, 0)
		}
		pk := h.nodePKs[i]
		b = binary.BigEndian.AppendUint16(b, uint16(len(pk)))
		b = append(b, pk...)
		for _, m := range h.upper[i] {
			b = binary.BigEndian.AppendUint16(b, uint16(len(m)))
			for nb := range m {
				b = binary.BigEndian.AppendUint32(b, uint32(nb))
			}
		}
	}
	return b
}

func unmarshalHNSWBinary(b []byte) *HNSWIndex {
	if len(b) < 21 {
		return nil
	}
	magic := binary.BigEndian.Uint32(b[0:4])
	if magic != 0x484E5358 && magic != 0x484E5333 && magic != 0x484E5334 {
		return nil
	}
	isV3 := magic == 0x484E5333
	isSQ8 := magic == 0x484E5334
	dim := int(binary.BigEndian.Uint32(b[4:8]))
	metric := VectorMetric(b[8])
	m := int(b[9])
	m0 := int(b[10])
	m0Cap := int(b[11])
	maxLvl := int(b[12]) - 1
	entryID := int32(binary.BigEndian.Uint32(b[13:17]))
	n := int(binary.BigEndian.Uint32(b[17:21]))
	pos := 21
	var vecs []float32
	var qVecs []uint8
	var qMin, qStep, qSum, qNorm []float32
	if isSQ8 {
		if pos+n*16+n*dim+n*2+n*m0Cap*4 > len(b) {
			return nil
		}
		qMin, qStep, qSum, qNorm = make([]float32, n), make([]float32, n), make([]float32, n), make([]float32, n)
		for i := 0; i < n; i++ {
			qMin[i] = math.Float32frombits(binary.LittleEndian.Uint32(b[pos : pos+4]))
			qStep[i] = math.Float32frombits(binary.LittleEndian.Uint32(b[pos+4 : pos+8]))
			qSum[i] = math.Float32frombits(binary.LittleEndian.Uint32(b[pos+8 : pos+12]))
			qNorm[i] = math.Float32frombits(binary.LittleEndian.Uint32(b[pos+12 : pos+16]))
			pos += 16
		}
		qVecs = bytes.Clone(b[pos : pos+n*dim])
		pos += n * dim
	} else {
		elemBytes := 8
		if isV3 {
			elemBytes = 4
		}
		if pos+n*dim*elemBytes+n*2+n*m0Cap*4 > len(b) {
			return nil
		}
		vecs = make([]float32, n*dim)
		if isV3 {
			for i := range vecs {
				vecs[i] = math.Float32frombits(binary.LittleEndian.Uint32(b[pos : pos+4]))
				pos += 4
			}
		} else {
			for i := range vecs {
				vecs[i] = float32(math.Float64frombits(binary.BigEndian.Uint64(b[pos : pos+8])))
				pos += 8
			}
		}
	}
	levels := bytes.Clone(b[pos : pos+n])
	pos += n
	l0Counts := bytes.Clone(b[pos : pos+n])
	pos += n
	l0Neighbors := make([]int32, n*m0Cap)
	for i := range l0Neighbors {
		l0Neighbors[i] = int32(binary.BigEndian.Uint32(b[pos : pos+4]))
		pos += 4
	}
	deleted := make([]bool, n)
	nodePKs := make([][]byte, n)
	pkMap := make(map[string]int32, n)
	upper := make([][]map[int]struct{}, n)
	for i := 0; i < n; i++ {
		if pos+3 > len(b) {
			return nil
		}
		deleted[i] = b[pos] != 0
		pos++
		pkLen := int(binary.BigEndian.Uint16(b[pos : pos+2]))
		pos += 2
		if pos+pkLen > len(b) {
			return nil
		}
		pk := bytes.Clone(b[pos : pos+pkLen])
		pos += pkLen
		nodePKs[i] = pk
		if !deleted[i] {
			pkMap[string(pk)] = int32(i)
		}
		lvl := int(levels[i])
		if lvl > 0 {
			upper[i] = make([]map[int]struct{}, lvl)
			for l := 0; l < lvl; l++ {
				if pos+2 > len(b) {
					return nil
				}
				cnt := int(binary.BigEndian.Uint16(b[pos : pos+2]))
				pos += 2
				if pos+cnt*4 > len(b) {
					return nil
				}
				mp := make(map[int]struct{}, cnt)
				for j := 0; j < cnt; j++ {
					nb := int(binary.BigEndian.Uint32(b[pos : pos+4]))
					mp[nb] = struct{}{}
					pos += 4
				}
				upper[i][l] = mp
			}
		}
	}
	return &HNSWIndex{
		dim: dim, metric: metric, m: m, m0: m0, m0Cap: m0Cap, efConst: 40,
		levelMult: 1.0 / math.Log(float64(m)), maxLevel: maxLvl, entryID: entryID,
		isSQ8: isSQ8, vecs: vecs, qVecs: qVecs, qMin: qMin, qStep: qStep, qSum: qSum, qNorm: qNorm,
		levels: levels, l0Neighbors: l0Neighbors, l0Counts: l0Counts,
		upper: upper, nodePKs: nodePKs, pkMap: pkMap, deleted: deleted, nodeMu: make([]sync.Mutex, n), rng: 0x9e3779b97f4a7c15,
	}
}

func encodeHNSWStorageKey(tableID, indexID uint32, metric VectorMetric) []byte {
	k := make([]byte, 0, 10)
	k = append(k, 'h')
	k = binary.BigEndian.AppendUint32(k, tableID)
	k = binary.BigEndian.AppendUint32(k, indexID)
	if metric != MetricCosine {
		k = append(k, byte(metric))
	}
	return k
}

func encodeHNSWTableRange(tableID uint32) (start, end []byte) {
	start = make([]byte, 0, 5)
	start = append(start, 'h')
	start = binary.BigEndian.AppendUint32(start, tableID)
	end = make([]byte, 0, 5)
	end = append(end, 'h')
	end = binary.BigEndian.AppendUint32(end, tableID+1)
	return start, end
}

func invalidatePersistedHNSW(engine *storage.Engine, tableID uint32, entry hnswTblEntry) {
	if engine.IsInMemory() || entry.dirty == nil {
		return
	}
	if !entry.dirty.Load() && entry.dirty.CompareAndSwap(false, true) {
		_ = engine.Delete(encodeHNSWStorageKey(tableID, entry.idxID, entry.metric))
	}
}

// PersistEngineIndexes flushes any mutated in-memory HNSW indexes to Pebble during graceful shutdown.
func (r *HNSWRegistry) PersistEngineIndexes(engine *storage.Engine) {
	if r == nil || engine == nil || engine.IsInMemory() {
		return
	}
	engID := engine.ID()
	r.mu.RLock()
	type item struct {
		tblID uint32
		entry hnswTblEntry
	}
	var todo []item
	for tk, list := range r.byTable {
		if tk.engineID != engID {
			continue
		}
		for _, entry := range list {
			if entry.dirty != nil && entry.dirty.Load() {
				todo = append(todo, item{tblID: tk.tableID, entry: entry})
			}
		}
	}
	r.mu.RUnlock()
	for _, it := range todo {
		_ = engine.Set(encodeHNSWStorageKey(it.tblID, it.entry.idxID, it.entry.metric), it.entry.index.MarshalBinary())
		it.entry.dirty.Store(false)
	}
}

// InvalidateTable drops cached in-memory HNSW graphs and deletes any stale persisted HNSW binary on disk
// for tableID (or all tables if tableID == 0), ensuring mutated 2PC/replicated tables rebuild cleanly.
func (r *HNSWRegistry) InvalidateTable(engine *storage.Engine, tableID uint32) {
	if r == nil || engine == nil {
		return
	}
	engID := engine.ID()
	r.mu.Lock()
	alreadyInv := false
	if tableID != 0 {
		tk := colCacheKey{engineID: engID, tableID: tableID}
		alreadyInv = r.invalidated[tk] && len(r.byTable[tk]) == 0
		r.invalidated[tk] = true
		for _, entry := range r.byTable[tk] {
			delete(r.indexes, hnswKey{engineID: engID, tableID: tableID, indexID: entry.idxID, metric: entry.metric})
		}
		delete(r.byTable, tk)
	} else {
		for tk, list := range r.byTable {
			if tk.engineID != engID {
				continue
			}
			for _, entry := range list {
				delete(r.indexes, hnswKey{engineID: engID, tableID: tk.tableID, indexID: entry.idxID, metric: entry.metric})
			}
			delete(r.byTable, tk)
		}
	}
	r.mu.Unlock()
	if !engine.IsInMemory() && !alreadyInv {
		if tableID != 0 {
			start, end := encodeHNSWTableRange(tableID)
			_ = engine.DeleteRange(start, end)
		} else {
			_ = engine.DeleteRange([]byte{'h'}, []byte{'i'})
		}
	}
}
