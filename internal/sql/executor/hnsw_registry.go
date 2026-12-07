package executor

import (
	"bytes"
	"sync"
	"sync/atomic"

	"github.com/cockroachdb/pebble"
	"gosql/internal/catalog"
	"gosql/internal/storage"
)

type hnswKey struct {
	engineID uint64
	tableID  uint32
	indexID  uint32
	metric   VectorMetric
}

type hnswTblEntry struct {
	idxID  uint32
	col    int
	metric VectorMetric
	index  *HNSWIndex
	dirty  *atomic.Bool
}

// HNSWRegistry manages in-memory & Pebble-persisted vector HNSW indexes across engines and tables.
type HNSWRegistry struct {
	mu          sync.RWMutex
	indexes     map[hnswKey]*HNSWIndex
	byTable     map[colCacheKey][]hnswTblEntry
	invalidated map[colCacheKey]bool
}

// GlobalHNSW is the process-wide HNSW vector index manager.
var GlobalHNSW = &HNSWRegistry{
	indexes:     make(map[hnswKey]*HNSWIndex),
	byTable:     make(map[colCacheKey][]hnswTblEntry),
	invalidated: make(map[colCacheKey]bool),
}

// RegisterAndBuild builds an HNSW index from initial rows, registers it, and persists on disk engines.
func (r *HNSWRegistry) RegisterAndBuild(engine *storage.Engine, tbl *catalog.Table, idx catalog.Index, metric VectorMetric, pks [][]byte, vals [][]any) *HNSWIndex {
	colIdx := -1
	if len(idx.Columns) > 0 {
		_, colIdx, _ = tbl.GetColumn(idx.Columns[0])
	}
	h := NewHNSWIndex(0, metric)
	if colIdx >= 0 && len(pks) > 0 {
		bulkPKs := make([][]byte, 0, len(pks))
		bulkVecs := make([][]float64, 0, len(pks))
		for i := range pks {
			if colIdx < len(vals[i]) && vals[i][colIdx] != nil {
				if vec, ok := vals[i][colIdx].([]float64); ok && len(vec) > 0 {
					bulkPKs = append(bulkPKs, pks[i])
					bulkVecs = append(bulkVecs, vec)
				}
			}
		}
		h.BuildBulk(bulkPKs, bulkVecs)
	}
	r.setIndex(engine, tbl.ID, idx.ID, colIdx, metric, h, true)
	return h
}

func (r *HNSWRegistry) setIndex(engine *storage.Engine, tableID, indexID uint32, colIdx int, metric VectorMetric, h *HNSWIndex, persist bool) {
	engID := uint64(0)
	if engine != nil {
		engID = engine.ID()
	}
	k := hnswKey{engineID: engID, tableID: tableID, indexID: indexID, metric: metric}
	tk := colCacheKey{engineID: engID, tableID: tableID}

	r.mu.Lock()
	r.indexes[k] = h
	list := r.byTable[tk]
	replaced := false
	cp := make([]hnswTblEntry, len(list))
	copy(cp, list)
	for i := range cp {
		if cp[i].idxID == indexID && cp[i].metric == metric {
			cp[i].col = colIdx
			cp[i].index = h
			cp[i].dirty.Store(false)
			replaced = true
			break
		}
	}
	if !replaced {
		d := &atomic.Bool{}
		cp = append(cp, hnswTblEntry{idxID: indexID, col: colIdx, metric: metric, index: h, dirty: d})
	}
	r.byTable[tk] = cp
	if persist {
		delete(r.invalidated, tk)
	}
	r.mu.Unlock()

	if persist && engine != nil && !engine.IsInMemory() {
		_ = engine.Set(encodeHNSWStorageKey(tableID, indexID, metric), h.MarshalBinary())
	}
}

func (r *HNSWRegistry) invalidateUnloadedTable(engine *storage.Engine, tk colCacheKey, tableID uint32) {
	if engine.IsInMemory() {
		return
	}
	r.mu.RLock()
	done := r.invalidated[tk]
	r.mu.RUnlock()
	if done {
		return
	}
	r.mu.Lock()
	if !r.invalidated[tk] {
		r.invalidated[tk] = true
		r.mu.Unlock()
		start, end := encodeHNSWTableRange(tableID)
		_ = engine.DeleteRange(start, end)
		return
	}
	r.mu.Unlock()
}

// UpsertRow updates any HNSW indexes attached to tableID after row mutation.
func (r *HNSWRegistry) UpsertRow(engine *storage.Engine, tableID uint32, pk []byte, vals []any) {
	if r == nil || engine == nil || len(pk) == 0 {
		return
	}
	tk := colCacheKey{engineID: engine.ID(), tableID: tableID}
	r.mu.RLock()
	list := r.byTable[tk]
	r.mu.RUnlock()
	if len(list) == 0 {
		r.invalidateUnloadedTable(engine, tk, tableID)
		return
	}
	for _, entry := range list {
		invalidatePersistedHNSW(engine, tableID, entry)
		if entry.col >= 0 && entry.col < len(vals) && vals[entry.col] != nil {
			if vec, ok := vals[entry.col].([]float64); ok && len(vec) > 0 {
				entry.index.Upsert(pk, vec)
			}
		} else {
			entry.index.Delete(pk)
		}
	}
}

// DeletePK removes pk from all HNSW indexes attached to tableID.
func (r *HNSWRegistry) DeletePK(engine *storage.Engine, tableID uint32, pk []byte) {
	if r == nil || engine == nil || len(pk) == 0 {
		return
	}
	tk := colCacheKey{engineID: engine.ID(), tableID: tableID}
	r.mu.RLock()
	list := r.byTable[tk]
	r.mu.RUnlock()
	if len(list) == 0 {
		r.invalidateUnloadedTable(engine, tk, tableID)
		return
	}
	for _, entry := range list {
		invalidatePersistedHNSW(engine, tableID, entry)
		entry.index.Delete(pk)
	}
}

// DropIndex removes a single HNSW index from RAM and disk.
func (r *HNSWRegistry) DropIndex(engine *storage.Engine, tableID, indexID uint32) {
	if r == nil || engine == nil {
		return
	}
	engID := engine.ID()
	r.mu.Lock()
	tk := colCacheKey{engineID: engID, tableID: tableID}
	list := r.byTable[tk]
	cp := make([]hnswTblEntry, 0, len(list))
	var removedMetrics []VectorMetric
	for _, entry := range list {
		if entry.idxID == indexID {
			delete(r.indexes, hnswKey{engineID: engID, tableID: tableID, indexID: indexID, metric: entry.metric})
			removedMetrics = append(removedMetrics, entry.metric)
		} else {
			cp = append(cp, entry)
		}
	}
	if len(cp) == 0 {
		delete(r.byTable, tk)
	} else {
		r.byTable[tk] = cp
	}
	r.mu.Unlock()
	if !engine.IsInMemory() {
		for _, m := range removedMetrics {
			_ = engine.Delete(encodeHNSWStorageKey(tableID, indexID, m))
		}
		_ = engine.Delete(encodeHNSWStorageKey(tableID, indexID, MetricCosine))
	}
}

// DropTable deletes all HNSW indexes registered for tableID.
func (r *HNSWRegistry) DropTable(engine *storage.Engine, tableID uint32) {
	if r == nil || engine == nil {
		return
	}
	engID := engine.ID()
	r.mu.Lock()
	tk := colCacheKey{engineID: engID, tableID: tableID}
	list := r.byTable[tk]
	delete(r.byTable, tk)
	for _, e := range list {
		delete(r.indexes, hnswKey{engineID: engID, tableID: tableID, indexID: e.idxID, metric: e.metric})
	}
	r.mu.Unlock()
	if !engine.IsInMemory() {
		for _, e := range list {
			_ = engine.Delete(encodeHNSWStorageKey(tableID, e.idxID, e.metric))
		}
	}
}

// GetOrLoadIndex retrieves a registered HNSW index or loads/builds it from Pebble cleanly.
func (r *HNSWRegistry) GetOrLoadIndex(engine *storage.Engine, tbl *catalog.Table, idx catalog.Index, metric VectorMetric, readTS uint64) *HNSWIndex {
	if r == nil || engine == nil || tbl == nil {
		return nil
	}
	k := hnswKey{engineID: engine.ID(), tableID: tbl.ID, indexID: idx.ID, metric: metric}
	r.mu.RLock()
	h, ok := r.indexes[k]
	r.mu.RUnlock()
	if ok {
		return h
	}

	colIdx := -1
	if len(idx.Columns) > 0 {
		_, colIdx, _ = tbl.GetColumn(idx.Columns[0])
	}
	if !engine.IsInMemory() {
		if raw, cl, err := engine.Get(encodeHNSWStorageKey(tbl.ID, idx.ID, metric)); err == nil {
			if cl != nil {
				defer cl.Close()
			}
			if dec := unmarshalHNSWBinary(raw); dec != nil && dec.metric == metric {
				r.setIndex(engine, tbl.ID, idx.ID, colIdx, metric, dec, false)
				return dec
			}
		}
	}

	// Build cleanly from live MVCC rows if index exists in catalog after restart or metric changed.
	h = NewHNSWIndex(0, metric)
	if colIdx >= 0 {
		prefix := storage.EncodeTablePrefix(tbl.ID)
		upper := storage.EncodeTableUpperBound(tbl.ID)
		if iter, err := engine.NewIter(&pebble.IterOptions{LowerBound: prefix, UpperBound: upper}); err == nil {
			defer iter.Close()
			slotToOut := tbl.GetSlotToOut()
			rowVals := make([]any, len(tbl.Columns))
			var bulkPKs [][]byte
			var bulkVecs [][]float64
			var lastPK []byte
			for iter.First(); iter.Valid(); iter.Next() {
				ik := iter.Key()
				if len(ik) < 14 {
					continue
				}
				pk := ik[6 : len(ik)-8]
				if len(lastPK) > 0 && bytes.Equal(lastPK, pk) {
					continue
				}
				ts, tErr := storage.ExtractTimestampFromKey(ik)
				if tErr != nil || !storage.IsVisible(ts, ^uint64(0)) {
					continue
				}
				lastPK = append(lastPK[:0], pk...)
				val := iter.Value()
				if len(val) == 1 && val[0] == storage.TagTombstone {
					continue
				}
				if err := storage.DecodeRowSlotsInto(val, slotToOut, rowVals); err == nil {
					if vec, ok := rowVals[colIdx].([]float64); ok && len(vec) > 0 {
						bulkPKs = append(bulkPKs, bytes.Clone(pk))
						bulkVecs = append(bulkVecs, vec)
					}
				}
			}
			h.BuildBulk(bulkPKs, bulkVecs)
		}
	}
	r.setIndex(engine, tbl.ID, idx.ID, colIdx, metric, h, false)
	return h
}
