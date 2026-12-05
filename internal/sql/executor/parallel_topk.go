package executor

import (
	"runtime"
	"slices"
	"strings"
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

	workers := runtime.GOMAXPROCS(0)
	if workers > 8 {
		workers = 8
	}
	if len(chunks) < workers*2 {
		workers = 1
	}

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
	proj := NewProjectionExecutor(cur, p.items)
	p.fallback = NewTopKSortExecutor(proj, p.orderBy, p.topK)
	return p.fallback.Init()
}

func (p *ParallelTopKSortExecutor) scanWorkerChunks(chunks []cachedChunk, sIdx, eIdx int) []topKHit {
	heap := make([]topKHit, 0, min(p.topK, 1024))
	var chunk *BatchChunk
	if p.filter != nil {
		chunk = &BatchChunk{
			Capacity:  DefaultBatchSize,
			Columns:   make([]ColumnVector, len(p.table.Columns)),
			SelVector: make([]uint16, DefaultBatchSize),
		}
		for i, col := range p.table.Columns {
			chunk.Columns[i].Type = col.Type
		}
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

func (p *ParallelTopKSortExecutor) materializeHits(chunks []cachedChunk, hits []topKHit) {
	row := make([]any, len(p.projCols))
	for off := 0; off < len(hits); off += DefaultBatchSize {
		end := off + DefaultBatchSize
		if end > len(hits) {
			end = len(hits)
		}
		out := AllocChunk(p.outSchema)
		for _, h := range hits[off:end] {
			src := chunks[h.chunkIdx]
			r := h.rowIdx
			for oi, ci := range p.projCols {
				cv := src.Cols[ci]
				if cv.Nulls[r] {
					row[oi] = nil
					continue
				}
				switch p.outSchema[oi].Type {
				case catalog.TypeBool:
					row[oi] = cv.Bools[r]
				case catalog.TypeInt16, catalog.TypeInt32, catalog.TypeInt64, catalog.TypeTimestamp:
					row[oi] = cv.Int64s[r]
				case catalog.TypeFloat32, catalog.TypeFloat64:
					row[oi] = cv.Float64s[r]
				case catalog.TypeString, catalog.TypeJSON, catalog.TypeUUID, catalog.TypeNumeric:
					row[oi] = strings.Clone(cv.Strings[r])
				default:
					row[oi] = nil
				}
			}
			out.AppendRow(row)
		}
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
