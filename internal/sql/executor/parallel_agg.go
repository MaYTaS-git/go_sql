package executor

import (
	"runtime"
	"sync"

	"gosql/internal/catalog"
	"gosql/internal/sql/parser"
	"gosql/internal/storage"
)

// ParallelScalarAggExecutor evaluates ungrouped scalar aggregations (COUNT, SUM, AVG, MIN, MAX)
// across multiple CPU workers over either GlobalColumnCache chunks or Pebble morsel ranges.
type ParallelScalarAggExecutor struct {
	table    *catalog.Table
	txn      *storage.Txn
	engine   *storage.Engine
	items    []parser.SelectItem
	filter   VectorPredicate
	needed   []bool
	schema   []catalog.Column
	outRow   []any
	emitted  bool
	chunk    *BatchChunk
}

// NewParallelScalarAggExecutor constructs a multi-core scalar aggregate operator.
func NewParallelScalarAggExecutor(table *catalog.Table, txn *storage.Txn, engine *storage.Engine, items []parser.SelectItem, filter VectorPredicate, needed []bool) *ParallelScalarAggExecutor {
	dummyBase := &ScanExecutor{table: table, schema: table.Columns}
	aggMeta := NewAggregateExecutor(dummyBase, nil, items)
	return &ParallelScalarAggExecutor{
		table:  table,
		txn:    txn,
		engine: engine,
		items:  items,
		filter: filter,
		needed: needed,
		schema: aggMeta.Schema(),
	}
}

func (p *ParallelScalarAggExecutor) Init() error {
	p.emitted = false
	dummyBase := &ScanExecutor{table: p.table, schema: p.table.Columns}
	meta := NewAggregateExecutor(dummyBase, nil, p.items)
	workers := runtime.GOMAXPROCS(0)
	if workers > 8 {
		workers = 8
	}

	seq, maxTS := p.engine.TableVersion(p.table.ID)
	if chunks, ok := GlobalColumnCache.GetChunksOrLoad(p.engine, p.table, seq, maxTS, p.txn.ReadTS, p.needed); ok && len(chunks) > 0 {
		p.outRow = p.aggFromCachedChunks(meta, chunks, workers)
		return nil
	}

	prefix := storage.EncodeTablePrefix(p.table.ID)
	upper := storage.EncodeTableUpperBound(p.table.ID)
	splits := p.engine.FindTableSplitKeys(prefix, upper, workers)
	if len(splits) > 0 && p.txn != nil && !p.txn.HasPendingWrites() {
		p.outRow = p.aggParallelMorsels(meta, prefix, upper, splits, seq, maxTS)
		return nil
	}

	scan := NewParallelScanExecutor(p.table, p.txn, p.engine)
	if p.needed != nil {
		scan.SetNeededCols(p.needed)
	}
	if p.filter != nil {
		scan.PushFilter(p.filter)
	}
	defer scan.Close()
	if err := scan.Init(); err != nil {
		return err
	}
	states := meta.initGroupStates(p.table.Columns)
	rowBuf := make([]any, len(p.table.Columns))
	for {
		ch, err := scan.Next()
		if err != nil {
			return err
		}
		if ch == nil {
			break
		}
		meta.accumulateScalarChunk(ch, p.table.Columns, states, rowBuf)
	}
	p.outRow = finalizeGroup(p.items, p.table.Columns, nil, states)
	return nil
}

func (p *ParallelScalarAggExecutor) aggFromCachedChunks(meta *AggregateExecutor, chunks []cachedChunk, workers int) []any {
	if len(chunks) < workers*2 {
		workers = 1
	}
	partials := make([][]aggItemState, workers)
	var wg sync.WaitGroup
	wg.Add(workers)
	for w := 0; w < workers; w++ {
		lo := (w * len(chunks)) / workers
		hi := ((w + 1) * len(chunks)) / workers
		go func(wid, sIdx, eIdx int) {
			defer wg.Done()
			st := meta.initGroupStates(p.table.Columns)
			directOK := canFastDirectCachedAgg(st)
			var chunk *BatchChunk
			var rowBuf []any
			if p.filter != nil || !directOK {
				chunk = &BatchChunk{
					Capacity:  DefaultBatchSize,
					Columns:   make([]ColumnVector, len(p.table.Columns)),
					SelVector: make([]uint16, DefaultBatchSize),
				}
				for i, col := range p.table.Columns {
					chunk.Columns[i].Type = col.Type
				}
				if !directOK {
					rowBuf = make([]any, len(p.table.Columns))
				}
			}
			for idx := sIdx; idx < eIdx; idx++ {
				ch := chunks[idx]
				zm := ZoneMatchAll
				if p.filter != nil {
					zm = evalChunkZoneMap(p.filter, ch)
					if zm == ZoneSkipAll {
						continue
					}
					if zm == ZoneMixed && directOK && tryFusedFilterAggCache(ch, p.filter, p.table.Columns, st) {
						continue
					}
				}
				if directOK && (p.filter == nil || zm == ZoneMatchAll) {
					accumulateDirectFromCacheOpt(ch, p.table.Columns, st)
					continue
				}
				borrowCachedChunkInto(ch, p.needed, chunk)
				if p.filter != nil && zm != ZoneMatchAll {
					n := p.filter.EvalVector(chunk, chunk.SelVector[:])
					if n == 0 {
						continue
					}
					if directOK {
						accumulateDirectFromCache(ch, p.table.Columns, st, chunk.SelVector[:n], n)
						continue
					}
					chunk.Length = n
					chunk.HasSel = true
				}
				meta.accumulateScalarChunk(chunk, p.table.Columns, st, rowBuf)
			}
			partials[wid] = st
		}(w, lo, hi)
	}
	wg.Wait()
	return finalizeGroup(p.items, p.table.Columns, nil, mergeAggPartials(partials))
}

func (p *ParallelScalarAggExecutor) Schema() []catalog.Column { return p.schema }

func (p *ParallelScalarAggExecutor) Next() (*BatchChunk, error) {
	if p.emitted {
		return nil, nil
	}
	p.emitted = true
	if p.chunk == nil {
		p.chunk = AllocChunk(p.schema)
	} else {
		p.chunk.Reset()
	}
	p.chunk.AppendRow(p.outRow)
	return p.chunk, nil
}

func (p *ParallelScalarAggExecutor) Close() error {
	if p.chunk != nil {
		FreeChunk(p.chunk)
		p.chunk = nil
	}
	return nil
}
