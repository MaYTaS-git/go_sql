package executor

import (
	"slices"
	"sync"

	"gosql/internal/catalog"
	"gosql/internal/sql/parser"
	"gosql/internal/storage"
)

type topKHit struct {
	chunkIdx int
	rowIdx   int
	seq      uint64
	isNull   bool
	keyI     int64
	keyF     float64
	keyS     string
}

// ParallelTopKSortExecutor evaluates single-column ORDER BY ... LIMIT K across ColumnCache chunks
// with zone-map bound pruning and late materialization of only the winning K rows.
type ParallelTopKSortExecutor struct {
	table      *catalog.Table
	txn        *storage.Txn
	engine     *storage.Engine
	items      []parser.SelectItem
	filter     VectorPredicate
	whereExpr  parser.Expression
	needed     []bool
	orderBy    []parser.OrderByItem
	sortCol    int
	sortType   catalog.DataType
	desc       bool
	topK       int
	projCols   []int
	outSchema  []catalog.Column
	outChunks  []*BatchChunk
	outPos     int
	fallback   Executor
}

// NewParallelTopKSortExecutor constructs a parallel late-materialized Top-K sort operator.
func NewParallelTopKSortExecutor(
	table *catalog.Table,
	txn *storage.Txn,
	engine *storage.Engine,
	items []parser.SelectItem,
	whereExpr parser.Expression,
	filter VectorPredicate,
	needed []bool,
	orderBy []parser.OrderByItem,
	sortCol int,
	topK int,
	projCols []int,
	outSchema []catalog.Column,
) *ParallelTopKSortExecutor {
	return &ParallelTopKSortExecutor{
		table:     table,
		txn:       txn,
		engine:    engine,
		items:     items,
		whereExpr: whereExpr,
		filter:    filter,
		needed:    needed,
		orderBy:   orderBy,
		sortCol:   sortCol,
		sortType:  table.Columns[sortCol].Type,
		desc:      orderBy[0].Desc,
		topK:      topK,
		projCols:  projCols,
		outSchema: outSchema,
	}
}

func (p *ParallelTopKSortExecutor) Schema() []catalog.Column { return p.outSchema }

func (p *ParallelTopKSortExecutor) Init() error {
	p.outChunks = nil
	p.outPos = 0
	p.fallback = nil
	if p.topK <= 0 {
		return nil
	}

	seq, maxTS := p.engine.TableVersion(p.table.ID)
	chunks, ok := GlobalColumnCache.GetChunksOrLoad(p.engine, p.table, seq, maxTS, p.txn.ReadTS, p.needed)
	if !ok || len(chunks) == 0 {
		return p.initFallback()
	}
	if p.sortCol < 0 || p.sortCol >= len(chunks[0].Cols) {
		return p.initFallback()
	}

	workers := effectiveChunkWorkers(len(chunks), parallelWorkerCount(0))

	perWorker := make([][]topKHit, workers)
	var wg sync.WaitGroup
	wg.Add(workers)
	for w := 0; w < workers; w++ {
		lo := (w * len(chunks)) / workers
		hi := ((w + 1) * len(chunks)) / workers
		go func(wid, sIdx, eIdx int) {
			defer wg.Done()
			perWorker[wid] = p.scanWorkerChunks(chunks, sIdx, eIdx)
		}(w, lo, hi)
	}
	wg.Wait()

	merged := make([]topKHit, 0, workers*min(p.topK, 64))
	for _, wh := range perWorker {
		merged = append(merged, wh...)
	}
	if len(merged) == 0 {
		return nil
	}
	slices.SortFunc(merged, func(a, b topKHit) int {
		if c := cmpTopKHit(a, b, p.sortType, p.desc); c != 0 {
			return c
		}
		if a.seq < b.seq {
			return -1
		}
		return 1
	})
	if len(merged) > p.topK {
		merged = merged[:p.topK]
	}

	p.materializeHits(chunks, merged)
	return nil
}

func (p *ParallelTopKSortExecutor) initFallback() error {
	scan := NewParallelScanExecutor(p.table, p.txn, p.engine)
	if p.needed != nil {
		scan.SetNeededCols(p.needed)
	}
	var cur Executor = scan
	if p.filter != nil {
		scan.PushFilter(p.filter)
	} else if p.whereExpr != nil {
		cur = NewFilterExecutor(scan, p.whereExpr)
	}
	sorted := NewTopKSortExecutor(cur, p.orderBy, p.topK)
	p.fallback = NewProjectionExecutor(sorted, p.items)
	return p.fallback.Init()
}

func (p *ParallelTopKSortExecutor) scanWorkerChunks(chunks []cachedChunk, sIdx, eIdx int) []topKHit {
	heap := make([]topKHit, 0, min(p.topK, 1024))
	var chunk *BatchChunk
	if p.filter != nil {
		chunk = allocBorrowChunk(p.table.Columns)
		defer freeBorrowChunk(chunk)
	}
	order := make([]int, eIdx-sIdx)
	for i := range order {
		order[i] = sIdx + i
	}
	if len(order) > 1 {
		sortWorkerChunkOrder(chunks, order, p.sortCol, p.sortType, p.desc)
	}
	for _, cIdx := range order {
		ch := chunks[cIdx]
		n := ch.Length
		if n <= 0 {
			continue
		}
		zm := ZoneMatchAll
		if p.filter != nil {
			zm = evalChunkZoneMap(p.filter, ch)
			if zm == ZoneSkipAll {
				continue
			}
		}
		cv := ch.Cols[p.sortCol]
		if len(heap) == p.topK && canPruneTopKZone(cv.Zone, heap[0], p.sortType, p.desc) {
			continue
		}
		if p.filter != nil && zm != ZoneMatchAll {
			borrowCachedChunkInto(ch, p.needed, chunk)
			selN := p.filter.EvalVector(chunk, chunk.SelVector[:])
			if selN == 0 {
				continue
			}
			heap = scanTopKSubset(heap, p.topK, cIdx, cv, p.sortType, p.desc, chunk.SelVector[:selN])
			continue
		}
		if cv.Zone.Computed && !cv.Zone.AnyNull {
			heap = scanTopKFullNoNull(heap, p.topK, cIdx, n, cv, p.sortType, p.desc)
		} else {
			heap = scanTopKFullNulls(heap, p.topK, cIdx, n, cv, p.sortType, p.desc)
		}
	}
	return heap
}

func canPruneTopKZone(z colZoneStats, worst topKHit, dt catalog.DataType, desc bool) bool {
	if !z.Computed || z.AllNull || z.AnyNull || worst.isNull {
		return false
	}
	if isIntType(dt) {
		if desc {
			return z.MaxI < worst.keyI
		}
		return z.MinI > worst.keyI
	}
	if isFloatType(dt) {
		if desc {
			return z.MaxF < worst.keyF
		}
		return z.MinF > worst.keyF
	}
	if desc {
		return z.MaxS < worst.keyS
	}
	return z.MinS > worst.keyS
}

func copyTopKHitsCol[T bool | int64 | float64](dst []T, nulls []bool, chunks []cachedChunk, ci int, batch []topKHit, get func(*cachedColVec) []T) {
	for dstRow, h := range batch {
		cv := &chunks[h.chunkIdx].Cols[ci]
		r := h.rowIdx
		if nulls[dstRow] = cv.Nulls[r]; !cv.Nulls[r] {
			dst[dstRow] = get(cv)[r]
		}
	}
}

func (p *ParallelTopKSortExecutor) materializeHits(chunks []cachedChunk, hits []topKHit) {
	for off := 0; off < len(hits); off += DefaultBatchSize {
		end := min(off+DefaultBatchSize, len(hits))
		out := AllocChunk(p.outSchema)
		cnt := end - off
		batch := hits[off:end]
		for oi, ci := range p.projCols {
			d := &out.Columns[oi]
			switch p.outSchema[oi].Type {
			case catalog.TypeBool:
				copyTopKHitsCol(d.Bools, d.Nulls, chunks, ci, batch, func(cv *cachedColVec) []bool { return cv.Bools })
			case catalog.TypeInt16, catalog.TypeInt32, catalog.TypeInt64, catalog.TypeTimestamp:
				copyTopKHitsCol(d.Int64s, d.Nulls, chunks, ci, batch, func(cv *cachedColVec) []int64 { return cv.Int64s })
			case catalog.TypeFloat32, catalog.TypeFloat64:
				copyTopKHitsCol(d.Float64s, d.Nulls, chunks, ci, batch, func(cv *cachedColVec) []float64 { return cv.Float64s })
			case catalog.TypeString, catalog.TypeJSON, catalog.TypeUUID, catalog.TypeNumeric:
				for dstRow, h := range batch {
					cv := &chunks[h.chunkIdx].Cols[ci]
					r := h.rowIdx
					if d.Nulls[dstRow] = cv.Nulls[r]; !cv.Nulls[r] {
						copyArenaStringCell(d, dstRow, cv.Strings[r])
					}
				}
			default:
				for dstRow := range cnt {
					d.Nulls[dstRow] = true
				}
			}
		}
		out.Length, out.RawLen = cnt, cnt
		p.outChunks = append(p.outChunks, out)
	}
}

func (p *ParallelTopKSortExecutor) Next() (*BatchChunk, error) {
	if p.fallback != nil {
		return p.fallback.Next()
	}
	if p.outPos >= len(p.outChunks) {
		return nil, nil
	}
	c := p.outChunks[p.outPos]
	p.outPos++
	return c, nil
}

func (p *ParallelTopKSortExecutor) Close() error {
	for _, c := range p.outChunks {
		FreeChunk(c)
	}
	p.outChunks = nil
	if p.fallback != nil {
		return p.fallback.Close()
	}
	return nil
}
