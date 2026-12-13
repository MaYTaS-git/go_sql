package executor

import (
	"bytes"
	"sync"

	"github.com/cockroachdb/pebble"
	"gosql/internal/catalog"
	"gosql/internal/sql/parser"
	"gosql/internal/storage"
)

// ParallelGroupAggExecutor executes single-column typed GROUP BY aggregations across multiple workers.
type ParallelGroupAggExecutor struct {
	table   *catalog.Table
	txn     *storage.Txn
	engine  *storage.Engine
	groupBy []parser.Expression
	items   []parser.SelectItem
	having  parser.Expression
	filter  VectorPredicate
	needed  []bool
	schema  []catalog.Column
	spec    *fastGroupSpec
	rows    [][]any
	pos     int
	fastTbl *fastGroupTable
	fastPos int
	chunk   *BatchChunk
}

// NewParallelGroupAggExecutor constructs a multi-core grouped hash aggregator if eligible.
func NewParallelGroupAggExecutor(
	table *catalog.Table,
	txn *storage.Txn,
	engine *storage.Engine,
	groupBy []parser.Expression,
	items []parser.SelectItem,
	having parser.Expression,
	filter VectorPredicate,
	needed []bool,
) (*ParallelGroupAggExecutor, bool) {
	dummyBase := &ScanExecutor{table: table, schema: table.Columns}
	meta := NewAggregateExecutorWithHaving(dummyBase, groupBy, items, having)
	rwHaving := rewriteHavingExpr(having, items, meta.Schema())
	if having != nil && exprHasAggCall(rwHaving) {
		return nil, false
	}
	spec, ok := compileFastGroupSpec(groupBy, items, table.Columns, meta.Schema())
	if !ok {
		return nil, false
	}
	return &ParallelGroupAggExecutor{
		table:   table,
		txn:     txn,
		engine:  engine,
		groupBy: groupBy,
		items:   items,
		having:  rwHaving,
		filter:  filter,
		needed:  needed,
		schema:  meta.Schema(),
		spec:    spec,
	}, true
}

func (p *ParallelGroupAggExecutor) Init() error {
	p.rows, p.pos, p.fastTbl, p.fastPos = nil, 0, nil, 0
	workers := parallelWorkerCount(0)

	seq, maxTS := p.engine.TableVersion(p.table.ID)
	if chunks, ok := GlobalColumnCache.GetChunksOrLoad(p.engine, p.table, seq, maxTS, p.txn.ReadTS, p.needed); ok && len(chunks) > 0 {
		p.finishFastTable(p.aggCachedGroups(chunks, workers))
		return nil
	}

	prefix := storage.EncodeTablePrefix(p.table.ID)
	upper := storage.EncodeTableUpperBound(p.table.ID)
	splits := p.engine.FindTableSplitKeys(prefix, upper, workers)
	if len(splits) > 0 && p.txn != nil && !p.txn.HasPendingWrites() {
		p.finishFastTable(p.aggMorselGroups(prefix, upper, splits, seq, maxTS))
		return nil
	}

	var base Executor = NewScanExecutor(p.table, p.txn, p.engine)
	if p.needed != nil {
		base.(*ScanExecutor).SetNeededCols(p.needed)
	}
	if p.filter != nil {
		base = NewFilterExecutor(base, nil)
		base.(*FilterExecutor).vectorKernel = p.filter
	}
	if err := base.Init(); err != nil {
		return err
	}
	defer base.Close()

	tbl := newFastGroupTable(p.spec)
	for {
		ch, err := base.Next()
		if err != nil {
			return err
		}
		if ch == nil {
			break
		}
		tbl.accumulateChunk(ch)
	}
	p.finishFastTable(tbl)
	return nil
}

func (p *ParallelGroupAggExecutor) finishFastTable(tbl *fastGroupTable) {
	if p.having != nil {
		p.rows = tbl.materialize(p.having)
		return
	}
	p.fastTbl = tbl
}

func (p *ParallelGroupAggExecutor) aggCachedGroups(chunks []cachedChunk, workers int) *fastGroupTable {
	workers = effectiveChunkWorkers(len(chunks), workers)
	partials := make([]*fastGroupTable, workers)
	var wg sync.WaitGroup
	wg.Add(workers)
	for w := 0; w < workers; w++ {
		lo := (w * len(chunks)) / workers
		hi := ((w + 1) * len(chunks)) / workers
		go func(wid, sIdx, eIdx int) {
			defer wg.Done()
			tbl := newFastGroupTable(p.spec)
			chunk := allocBorrowChunk(p.table.Columns)
			for idx := sIdx; idx < eIdx; idx++ {
				borrowCachedChunkInto(chunks[idx], p.needed, chunk)
				if p.filter != nil {
					n := p.filter.EvalVector(chunk, chunk.SelVector[:])
					if n == 0 {
						continue
					}
					chunk.Length = n
					chunk.HasSel = true
				}
				tbl.accumulateChunk(chunk)
			}
			freeBorrowChunk(chunk)
			partials[wid] = tbl
		}(w, lo, hi)
	}
	wg.Wait()

	if len(partials) == 0 {
		return newFastGroupTable(p.spec)
	}
	merged := partials[0]
	for i := 1; i < len(partials); i++ {
		merged.mergeFrom(partials[i])
	}
	return merged
}

func (p *ParallelGroupAggExecutor) aggMorselGroups(prefix, upper []byte, splits [][]byte, seq, maxTS uint64) *fastGroupTable {
	type kr struct{ lo, hi []byte }
	morsels := make([]kr, 0, len(splits)+1)
	prev := prefix
	for _, sp := range splits {
		morsels = append(morsels, kr{lo: prev, hi: sp})
		prev = sp
	}
	morsels = append(morsels, kr{lo: prev, hi: upper})

	partials := make([]*fastGroupTable, len(morsels))
	slotToOut := p.table.GetSlotToOut()
	slotNeeded, decodeNone := buildSlotMask(p.table, p.needed)
	cacheOK := p.txn.ReadTS >= maxTS && tableColsCacheable(p.table.Columns, p.needed)
	workerCaches := make([][]cachedChunk, len(morsels))
	workerRows := make([]int, len(morsels))

	skipTS := maxTS > 0 && p.txn.ReadTS >= maxTS
	var wg sync.WaitGroup
	wg.Add(len(morsels))
	for mi, mr := range morsels {
		go func(id int, lo, hi []byte) {
			defer wg.Done()
			partials[id] = p.aggOneGroupMorsel(lo, hi, slotToOut, slotNeeded, decodeNone, cacheOK, skipTS, &workerCaches[id], &workerRows[id])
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
				GlobalColumnCache.PutSnapshot(p.engine.ID(), p.table.ID, seq, maxTS, len(p.table.Columns), p.needed, all, tot)
				GlobalColumnCache.PersistAsync(p.engine, p.table.ID, seq)
			}
		}
	}
	if len(partials) == 0 {
		return newFastGroupTable(p.spec)
	}
	merged := partials[0]
	for i := 1; i < len(partials); i++ {
		merged.mergeFrom(partials[i])
	}
	return merged
}
func (p *ParallelGroupAggExecutor) aggOneGroupMorsel(
	lo, hi []byte,
	slotToOut []int,
	slotNeeded []bool,
	decodeNone, cacheOK, skipTS bool,
	capOut *[]cachedChunk,
	capRows *int,
) *fastGroupTable {
	tbl := newFastGroupTable(p.spec)
	iter, err := p.engine.NewIter(&pebble.IterOptions{LowerBound: lo, UpperBound: hi})
	if err != nil {
		return tbl
	}
	defer iter.Close()

	chunk := AllocChunk(p.table.Columns)
	defer FreeChunk(chunk)
	var lastPK []byte
	readTS := p.txn.ReadTS
	flushChunk := func() {
		if cacheOK && !decodeNone {
			*capOut = append(*capOut, cloneChunkForCache(chunk, p.needed))
			*capRows += chunk.Length
		}
		if p.filter != nil {
			chunk.Length = p.filter.EvalVector(chunk, chunk.SelVector[:])
			chunk.HasSel = true
		}
		if chunk.Length > 0 {
			tbl.accumulateChunk(chunk)
		}
		chunk.Reset()
	}

	for iter.First(); iter.Valid(); iter.Next() {
		key := iter.Key()
		if len(key) < 14 {
			continue
		}
		pk := key[6 : len(key)-8]
		if len(lastPK) > 0 && bytes.Equal(lastPK, pk) {
			continue
		}
		if !skipTS {
			ts, err := storage.ExtractTimestampFromKey(key)
			if err != nil || !storage.IsVisible(ts, readTS) {
				continue
			}
		}
		lastPK = append(lastPK[:0], pk...)
		val := iter.Value()
		if len(val) == 1 && val[0] == storage.TagTombstone {
			continue
		}
		decodePayloadMasked(val, slotToOut, slotNeeded, decodeNone, chunk)
		if chunk.Length == chunk.Capacity {
			flushChunk()
		}
	}
	if chunk.Length > 0 {
		flushChunk()
	}
	return tbl
}

func (p *ParallelGroupAggExecutor) Schema() []catalog.Column { return p.schema }

func (p *ParallelGroupAggExecutor) Next() (*BatchChunk, error) {
	if p.fastTbl != nil {
		return nextFastGroupChunk(p.fastTbl, &p.fastPos, &p.chunk, p.schema)
	}
	return nextRowsChunk(p.rows, &p.pos, &p.chunk, p.schema)
}

func (p *ParallelGroupAggExecutor) Close() error {
	p.fastTbl = nil
	if p.chunk != nil {
		FreeChunk(p.chunk)
		p.chunk = nil
	}
	return nil
}
