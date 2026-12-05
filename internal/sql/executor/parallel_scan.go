package executor

import (
	"runtime"
	"sync"
	"sync/atomic"

	"gosql/internal/catalog"
	"gosql/internal/storage"
)

// ParallelScanExecutor executes morsel-driven multi-worker table scans with optional pushed vector filters
// and automatic integration with the MVCC-validated GlobalColumnCache.
type ParallelScanExecutor struct {
	table       *catalog.Table
	txn         *storage.Txn
	engine      *storage.Engine
	slotToOut   []int
	slotNeeded  []bool
	neededCols  []bool
	decodeNone  bool
	filter      VectorPredicate
	fallback    Executor
	cached      []cachedChunk
	cachedPos   int
	cacheChunk  *BatchChunk
	outCh       chan *BatchChunk
	stopCh      chan struct{}
	stopped     atomic.Bool
	lastOut     *BatchChunk
	wg          sync.WaitGroup
	useChannel  bool
	useCache    bool
	closed      bool
	cacheSeq    uint64
	cacheMaxTS  uint64
	cacheRecord []cachedChunk
	cacheRows   int
}

// NewParallelScanExecutor creates a parallel morsel scanner over a base table.
func NewParallelScanExecutor(table *catalog.Table, txn *storage.Txn, engine *storage.Engine) *ParallelScanExecutor {
	return &ParallelScanExecutor{
		table:     table,
		txn:       txn,
		engine:    engine,
		slotToOut: table.GetSlotToOut(),
	}
}

// SetNeededCols configures projection pushdown for both cache lookups and Pebble payload decoding.
func (p *ParallelScanExecutor) SetNeededCols(needed []bool) {
	if len(needed) != len(p.table.Columns) {
		return
	}
	p.neededCols = needed
	mask := make([]bool, p.table.SlotCount())
	anyNeeded := false
	for ci, need := range needed {
		if need {
			anyNeeded = true
			sl := p.table.GetSlot(ci)
			if sl >= 0 && sl < len(mask) {
				mask[sl] = true
			}
		}
	}
	p.slotNeeded = mask
	p.decodeNone = !anyNeeded
}

// PushFilter binds a compiled vector predicate to run inside parallel scan workers before yielding chunks.
func (p *ParallelScanExecutor) PushFilter(pred VectorPredicate) {
	p.filter = pred
}

func (p *ParallelScanExecutor) Init() error {
	p.cleanupState()
	p.stopCh = make(chan struct{})
	p.stopped.Store(false)
	p.useChannel = false
	p.useCache = false
	p.cachedPos = 0

	if p.txn == nil || p.txn.HasPendingWrites() || p.decodeNone {
		return p.initSingleFallback()
	}

	seq, maxTS := p.engine.TableVersion(p.table.ID)
	if chunks, ok := GlobalColumnCache.GetChunksOrLoad(p.engine, p.table, seq, maxTS, p.txn.ReadTS, p.neededCols); ok {
		p.cached = chunks
		p.useCache = true
		return nil
	}

	workers := runtime.GOMAXPROCS(0)
	if workers > 8 {
		workers = 8
	}
	prefix := storage.EncodeTablePrefix(p.table.ID)
	upper := storage.EncodeTableUpperBound(p.table.ID)
	splits := p.engine.FindTableSplitKeys(prefix, upper, workers)
	if len(splits) == 0 {
		return p.initSingleFallback()
	}

	type keyRange struct{ lo, hi []byte }
	morsels := make([]keyRange, 0, len(splits)+1)
	prev := prefix
	for _, sp := range splits {
		morsels = append(morsels, keyRange{lo: prev, hi: sp})
		prev = sp
	}
	morsels = append(morsels, keyRange{lo: prev, hi: upper})

	p.useChannel = true
	p.outCh = make(chan *BatchChunk, len(morsels)*2)
	cacheOK := p.txn.ReadTS >= maxTS && tableColsCacheable(p.table.Columns, p.neededCols)
	workerCaches := make([][]cachedChunk, len(morsels))
	workerRows := make([]int, len(morsels))
	aborted := false
	var abortMu sync.Mutex

	skipTS := maxTS > 0 && p.txn.ReadTS >= maxTS
	p.wg.Add(len(morsels))
	for mi, mr := range morsels {
		go func(id int, lo, hi []byte) {
			defer p.wg.Done()
			if err := p.runMorselWorker(id, lo, hi, cacheOK, skipTS, &workerCaches[id], &workerRows[id]); err != nil {
				abortMu.Lock()
				aborted = true
				abortMu.Unlock()
			}
		}(mi, mr.lo, mr.hi)
	}

	go func() {
		p.wg.Wait()
		close(p.outCh)
		if !cacheOK {
			return
		}
		select {
		case <-p.stopCh:
			return
		default:
		}
		abortMu.Lock()
		bad := aborted
		abortMu.Unlock()
		if bad {
			return
		}
		seqAfter, _ := p.engine.TableVersion(p.table.ID)
		if seqAfter != seq {
			return
		}
		var all []cachedChunk
		total := 0
		for i := range workerCaches {
			all = append(all, workerCaches[i]...)
			total += workerRows[i]
		}
		if total > 0 {
			GlobalColumnCache.PutSnapshot(p.engine.ID(), p.table.ID, seq, maxTS, len(p.table.Columns), p.neededCols, all, total)
			GlobalColumnCache.PersistAsync(p.engine, p.table.ID, seq)
		}
	}()
	return nil
}

func (p *ParallelScanExecutor) initSingleFallback() error {
	scan := NewScanExecutor(p.table, p.txn, p.engine)
	if p.neededCols != nil {
		scan.SetNeededCols(p.neededCols)
	}
	p.cacheSeq, p.cacheMaxTS = p.engine.TableVersion(p.table.ID)
	p.cacheRecord = nil
	p.cacheRows = 0
	p.fallback = scan
	return p.fallback.Init()
}

func (p *ParallelScanExecutor) Schema() []catalog.Column {
	return p.table.Columns
}

func (p *ParallelScanExecutor) Next() (*BatchChunk, error) {
	if p.lastOut != nil {
		FreeChunk(p.lastOut)
		p.lastOut = nil
	}
	if p.useCache {
		if p.cacheChunk == nil {
			cols := p.table.Columns
			c := &BatchChunk{
				Capacity:  DefaultBatchSize,
				Columns:   make([]ColumnVector, len(cols)),
				SelVector: make([]uint16, DefaultBatchSize),
			}
			for i, col := range cols {
				c.Columns[i].Type = col.Type
			}
			p.cacheChunk = c
		}
		for p.cachedPos < len(p.cached) {
			src := p.cached[p.cachedPos]
			p.cachedPos++
			zm := ZoneMatchAll
			if p.filter != nil {
				zm = evalChunkZoneMap(p.filter, src)
				if zm == ZoneSkipAll {
					continue
				}
			}
			borrowCachedChunkInto(src, p.neededCols, p.cacheChunk)
			if p.filter != nil && zm != ZoneMatchAll {
				n := p.filter.EvalVector(p.cacheChunk, p.cacheChunk.SelVector[:])
				if n == 0 {
					continue
				}
				p.cacheChunk.Length = n
				p.cacheChunk.HasSel = true
			}
			return p.cacheChunk, nil
		}
		return nil, nil
	}
	if p.useChannel {
		ch, ok := <-p.outCh
		if !ok {
			return nil, nil
		}
		p.lastOut = ch
		return ch, nil
	}
	for {
		chunk, err := p.fallback.Next()
		if err != nil || chunk == nil {
			if err == nil && chunk == nil && len(p.cacheRecord) > 0 {
				seqAfter, _ := p.engine.TableVersion(p.table.ID)
				if seqAfter == p.cacheSeq {
					GlobalColumnCache.PutSnapshot(p.engine.ID(), p.table.ID, p.cacheSeq, p.cacheMaxTS, len(p.table.Columns), p.neededCols, p.cacheRecord, p.cacheRows)
					GlobalColumnCache.PersistAsync(p.engine, p.table.ID, p.cacheSeq)
				}
				p.cacheRecord = nil
			}
			return nil, err
		}
		if p.txn != nil && !p.txn.HasPendingWrites() && !p.decodeNone && p.txn.ReadTS >= p.cacheMaxTS && tableColsCacheable(p.table.Columns, p.neededCols) {
			p.cacheRecord = append(p.cacheRecord, cloneChunkForCache(chunk, p.neededCols))
			p.cacheRows += chunk.Length
		}
		if p.filter != nil {
			n := p.filter.EvalVector(chunk, chunk.SelVector[:])
			if n == 0 {
				continue
			}
			chunk.Length = n
			chunk.HasSel = true
		}
		return chunk, nil
	}
}

func (p *ParallelScanExecutor) cleanupState() {
	p.stopped.Store(true)
	if p.stopCh != nil {
		select {
		case <-p.stopCh:
		default:
			close(p.stopCh)
		}
	}
	p.wg.Wait()
	if p.outCh != nil {
		for ch := range p.outCh {
			FreeChunk(ch)
		}
		p.outCh = nil
	}
	if p.lastOut != nil {
		FreeChunk(p.lastOut)
		p.lastOut = nil
	}
	if p.fallback != nil {
		_ = p.fallback.Close()
		p.fallback = nil
	}
}

func (p *ParallelScanExecutor) Close() error {
	if p.closed {
		return nil
	}
	p.closed = true
	p.cleanupState()
	p.cacheChunk = nil
	return nil
}
