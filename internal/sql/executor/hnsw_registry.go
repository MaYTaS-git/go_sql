package executor

import (
	"bytes"
	"encoding/binary"
	"sync"

	"github.com/cockroachdb/pebble"
	"gosql/internal/catalog"
	"gosql/internal/storage"
)

type hnswKey struct {
	engineID uint64
	tableID  uint32
	indexID  uint32
}

type hnswTblEntry struct {
	idxID uint32
	col   int
	index *HNSWIndex
}

// HNSWRegistry manages in-memory & Pebble-persisted vector HNSW indexes across engines and tables.
type HNSWRegistry struct {
	mu      sync.RWMutex
	indexes map[hnswKey]*HNSWIndex
	byTable map[colCacheKey][]hnswTblEntry
}

// GlobalHNSW is the process-wide HNSW vector index manager.
var GlobalHNSW = &HNSWRegistry{
	indexes: make(map[hnswKey]*HNSWIndex),
	byTable: make(map[colCacheKey][]hnswTblEntry),
}

func encodeHNSWStorageKey(tableID, indexID uint32) []byte {
	k := make([]byte, 0, 9)
	k = append(k, 'h')
	k = binary.BigEndian.AppendUint32(k, tableID)
	return binary.BigEndian.AppendUint32(k, indexID)
}

// RegisterAndBuild builds an HNSW index from initial rows, registers it, and persists on disk engines.
func (r *HNSWRegistry) RegisterAndBuild(engine *storage.Engine, tbl *catalog.Table, idx catalog.Index, metric VectorMetric, pks [][]byte, vals [][]any) *HNSWIndex {
	colIdx := -1
	if len(idx.Columns) > 0 {
		_, colIdx, _ = tbl.GetColumn(idx.Columns[0])
	}
	h := NewHNSWIndex(0, metric)
	if colIdx >= 0 && len(pks) > 0 {
		dim := 0
		for i := range pks {
			if colIdx < len(vals[i]) && vals[i][colIdx] != nil {
				if vec, ok := vals[i][colIdx].([]float64); ok && len(vec) > 0 {
					dim = len(vec)
					break
				}
			}
		}
		h.Reserve(len(pks), dim)
		for i := range pks {
			if colIdx < len(vals[i]) && vals[i][colIdx] != nil {
				if vec, ok := vals[i][colIdx].([]float64); ok && len(vec) > 0 {
					h.Upsert(pks[i], vec)
				}
			}
		}
	}
	r.setIndex(engine, tbl.ID, idx.ID, colIdx, h, true)
	return h
}

func (r *HNSWRegistry) setIndex(engine *storage.Engine, tableID, indexID uint32, colIdx int, h *HNSWIndex, persist bool) {
	engID := uint64(0)
	if engine != nil {
		engID = engine.ID()
	}
	k := hnswKey{engineID: engID, tableID: tableID, indexID: indexID}
	tk := colCacheKey{engineID: engID, tableID: tableID}

	r.mu.Lock()
	r.indexes[k] = h
	list := r.byTable[tk]
	replaced := false
	for i := range list {
		if list[i].idxID == indexID {
			list[i].col = colIdx
			list[i].index = h
			replaced = true
			break
		}
	}
	if !replaced {
		r.byTable[tk] = append(list, hnswTblEntry{idxID: indexID, col: colIdx, index: h})
	}
	r.mu.Unlock()

	if persist && engine != nil && !engine.IsInMemory() {
		_ = engine.Set(encodeHNSWStorageKey(tableID, indexID), h.MarshalBinary())
	}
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
		return
	}
	for _, entry := range list {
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
	for _, entry := range list {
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
	delete(r.indexes, hnswKey{engineID: engID, tableID: tableID, indexID: indexID})
	tk := colCacheKey{engineID: engID, tableID: tableID}
	list := r.byTable[tk]
	for i := range list {
		if list[i].idxID == indexID {
			list = append(list[:i], list[i+1:]...)
			break
		}
	}
	if len(list) == 0 {
		delete(r.byTable, tk)
	} else {
		r.byTable[tk] = list
	}
	r.mu.Unlock()
	if !engine.IsInMemory() {
		_ = engine.Delete(encodeHNSWStorageKey(tableID, indexID))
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
		delete(r.indexes, hnswKey{engineID: engID, tableID: tableID, indexID: e.idxID})
	}
	r.mu.Unlock()
	if !engine.IsInMemory() {
		for _, e := range list {
			_ = engine.Delete(encodeHNSWStorageKey(tableID, e.idxID))
		}
	}
}

// GetOrLoadIndex retrieves a registered HNSW index or loads/builds it from Pebble cleanly.
func (r *HNSWRegistry) GetOrLoadIndex(engine *storage.Engine, tbl *catalog.Table, idx catalog.Index, metric VectorMetric, readTS uint64) *HNSWIndex {
	if r == nil || engine == nil || tbl == nil {
		return nil
	}
	k := hnswKey{engineID: engine.ID(), tableID: tbl.ID, indexID: idx.ID}
	r.mu.RLock()
	h, ok := r.indexes[k]
	r.mu.RUnlock()
	if ok && h.metric == metric {
		return h
	}

	colIdx := -1
	if len(idx.Columns) > 0 {
		_, colIdx, _ = tbl.GetColumn(idx.Columns[0])
	}
	if !engine.IsInMemory() {
		if raw, cl, err := engine.Get(encodeHNSWStorageKey(tbl.ID, idx.ID)); err == nil {
			if cl != nil {
				defer cl.Close()
			}
			if dec := unmarshalHNSWBinary(raw); dec != nil && dec.metric == metric {
				r.setIndex(engine, tbl.ID, idx.ID, colIdx, dec, false)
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
				if tErr != nil || !storage.IsVisible(ts, readTS) {
					continue
				}
				lastPK = append(lastPK[:0], pk...)
				val := iter.Value()
				if len(val) == 1 && val[0] == storage.TagTombstone {
					continue
				}
				if err := storage.DecodeRowSlotsInto(val, slotToOut, rowVals); err == nil {
					if vec, ok := rowVals[colIdx].([]float64); ok && len(vec) > 0 {
						h.Upsert(pk, vec)
					}
				}
			}
		}
	}
	r.setIndex(engine, tbl.ID, idx.ID, colIdx, h, false)
	return h
}
