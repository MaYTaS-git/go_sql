package executor

import (
	"bytes"
	"sync"

	"github.com/cockroachdb/pebble"
	"gosql/internal/catalog"
	"gosql/internal/storage"
)

func (p *ParallelScalarAggExecutor) aggParallelMorsels(meta *AggregateExecutor, prefix, upper []byte, splits [][]byte, seq, maxTS uint64) []any {
	type kr struct{ lo, hi []byte }
	morsels := make([]kr, 0, len(splits)+1)
	prev := prefix
	for _, sp := range splits {
		morsels = append(morsels, kr{lo: prev, hi: sp})
		prev = sp
	}
	morsels = append(morsels, kr{lo: prev, hi: upper})

	partials := make([][]aggItemState, len(morsels))
	cacheOK := p.txn.ReadTS >= maxTS && tableColsCacheable(p.table.Columns, p.needed)
	workerCaches := make([][]cachedChunk, len(morsels))
	workerRows := make([]int, len(morsels))
	slotToOut := p.table.GetSlotToOut()
	slotNeeded, decodeNone := buildSlotMask(p.table, p.needed)

	var wg sync.WaitGroup
	wg.Add(len(morsels))
	for mi, mr := range morsels {
		go func(id int, lo, hi []byte) {
			defer wg.Done()
			partials[id] = p.aggOneMorsel(meta, lo, hi, slotToOut, slotNeeded, decodeNone, cacheOK, &workerCaches[id], &workerRows[id])
		}(mi, mr.lo, mr.hi)
	}
	wg.Wait()

	if cacheOK && !decodeNone {
		if seqAfter, _ := p.engine.TableVersion(p.table.ID); seqAfter == seq {
			var all []cachedChunk
			tot := 0
			for i := range workerCaches {
				all = append(all, workerCaches[i]...)
				tot += workerRows[i]
			}
			if tot > 0 {
				GlobalColumnCache.PutSnapshot(p.table.ID, seq, maxTS, len(p.table.Columns), p.needed, all, tot)
			}
		}
	}
	return finalizeGroup(p.items, p.table.Columns, nil, mergeAggPartials(partials))
}

func (p *ParallelScalarAggExecutor) aggOneMorsel(
	meta *AggregateExecutor,
	lo, hi []byte,
	slotToOut []int,
	slotNeeded []bool,
	decodeNone, cacheOK bool,
	capOut *[]cachedChunk,
	capRows *int,
) []aggItemState {
	st := meta.initGroupStates(p.table.Columns)
	iter, err := p.engine.NewIter(&pebble.IterOptions{LowerBound: lo, UpperBound: hi})
	if err != nil {
		return st
	}
	defer iter.Close()
	chunk := AllocChunk(p.table.Columns)
	defer FreeChunk(chunk)
	rowBuf := make([]any, len(p.table.Columns))
	var lastPK []byte
	readTS := p.txn.ReadTS

	for iter.First(); iter.Valid(); iter.Next() {
		key := iter.Key()
		if len(key) < 14 {
			continue
		}
		pk := key[6 : len(key)-8]
		if len(lastPK) > 0 && bytes.Equal(lastPK, pk) {
			continue
		}
		ts, err := storage.ExtractTimestampFromKey(key)
		if err != nil || !storage.IsVisible(ts, readTS) {
			continue
		}
		lastPK = append(lastPK[:0], pk...)
		val := iter.Value()
		if len(val) == 1 && val[0] == storage.TagTombstone {
			continue
		}
		decodePayloadMasked(val, slotToOut, slotNeeded, decodeNone, chunk)
		if chunk.Length == chunk.Capacity {
			if cacheOK && !decodeNone {
				*capOut = append(*capOut, cloneChunkForCache(chunk, p.needed))
				*capRows += chunk.Length
			}
			if p.filter != nil {
				chunk.Length = p.filter.EvalVector(chunk, chunk.SelVector[:])
				chunk.HasSel = true
			}
			if chunk.Length > 0 {
				meta.accumulateScalarChunk(chunk, p.table.Columns, st, rowBuf)
			}
			chunk.Reset()
		}
	}
	if chunk.Length > 0 {
		if cacheOK && !decodeNone {
			*capOut = append(*capOut, cloneChunkForCache(chunk, p.needed))
			*capRows += chunk.Length
		}
		if p.filter != nil {
			chunk.Length = p.filter.EvalVector(chunk, chunk.SelVector[:])
			chunk.HasSel = true
		}
		if chunk.Length > 0 {
			meta.accumulateScalarChunk(chunk, p.table.Columns, st, rowBuf)
		}
	}
	return st
}

func buildSlotMask(table *catalog.Table, needed []bool) ([]bool, bool) {
	if needed == nil {
		return nil, false
	}
	slotNeeded := make([]bool, table.SlotCount())
	any := false
	for ci, need := range needed {
		if need {
			any = true
			if sl := table.GetSlot(ci); sl >= 0 && sl < len(slotNeeded) {
				slotNeeded[sl] = true
			}
		}
	}
	return slotNeeded, !any
}

func canFastDirectCachedAgg(states []aggItemState) bool {
	for i := range states {
		st := &states[i]
		if st.fnName == "" {
			continue
		}
		if st.distinct || st.fnName == "MIN" || st.fnName == "MAX" || st.fnName == "ARRAY_AGG" {
			return false
		}
		if st.fnName != "COUNT" && st.argCol < 0 {
			return false
		}
	}
	return true
}

func accumulateDirectFromCache(c cachedChunk, schema []catalog.Column, states []aggItemState) {
	n := c.Length
	for si := range states {
		st := &states[si]
		if st.fnName == "" {
			continue
		}
		if st.fnName == "COUNT" && (st.isStar || st.argExpr == nil) {
			st.count += int64(n)
			continue
		}
		if st.argCol >= 0 && st.argCol < len(c.Cols) {
			col := c.Cols[st.argCol]
			dt := schema[st.argCol].Type
			if dt == catalog.TypeFloat64 || dt == catalog.TypeFloat32 {
				vals, nulls := col.Float64s, col.Nulls
				for i := 0; i < n; i++ {
					if !nulls[i] {
						st.sum += vals[i]
						st.count++
						st.hasSum = true
					}
				}
			} else if dt == catalog.TypeInt64 || dt == catalog.TypeInt32 || dt == catalog.TypeInt16 {
				vals, nulls := col.Int64s, col.Nulls
				var s int64
				for i := 0; i < n; i++ {
					if !nulls[i] {
						s += vals[i]
						st.count++
						st.hasSum = true
					}
				}
				st.sum += float64(s)
			}
		}
	}
}

func mergeAggPartials(partials [][]aggItemState) []aggItemState {
	if len(partials) == 0 {
		return nil
	}
	merged := partials[0]
	for p := 1; p < len(partials); p++ {
		for i := range merged {
			dst := &merged[i]
			src := &partials[p][i]
			dst.count += src.count
			if src.hasSum {
				dst.sum += src.sum
				dst.hasSum = true
			}
			if src.minVal != nil && (dst.minVal == nil || compareValues(src.minVal, dst.minVal) < 0) {
				dst.minVal = src.minVal
			}
			if src.maxVal != nil && (dst.maxVal == nil || compareValues(src.maxVal, dst.maxVal) > 0) {
				dst.maxVal = src.maxVal
			}
		}
	}
	return merged
}
