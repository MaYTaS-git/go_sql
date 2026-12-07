package executor

import (
	"fmt"
	"slices"

	"gosql/internal/catalog"
	"gosql/internal/sql/parser"
	"gosql/internal/storage"
)

// VectorIndexScanExecutor uses an HNSW index for sub-millisecond Top-K vector retrieval,
// transparently falling back to an exact child plan when transactional writes or filters require it.
type VectorIndexScanExecutor struct {
	table      *catalog.Table
	index      catalog.Index
	metric     VectorMetric
	query      []float64
	limit      int
	offset     int
	where      parser.Expression
	items      []parser.SelectItem
	txn        *storage.Txn
	engine     *storage.Engine
	fallbackFn func() (Executor, error)

	schema   []catalog.Column
	rows     [][]any
	pos      int
	chunk    *BatchChunk
	fallback Executor
}

// NewVectorIndexScanExecutor builds an HNSW ANN scan+projection operator.
func NewVectorIndexScanExecutor(
	tbl *catalog.Table,
	idx catalog.Index,
	metric VectorMetric,
	query []float64,
	limit, offset int,
	where parser.Expression,
	items []parser.SelectItem,
	txn *storage.Txn,
	engine *storage.Engine,
	fallbackFn func() (Executor, error),
) *VectorIndexScanExecutor {
	return &VectorIndexScanExecutor{
		table:      tbl,
		index:      idx,
		metric:     metric,
		query:      query,
		limit:      limit,
		offset:     offset,
		where:      where,
		items:      items,
		txn:        txn,
		engine:     engine,
		fallbackFn: fallbackFn,
		schema:     NewProjectionExecutor(&ValuesExecutor{schema: tbl.Columns}, items).Schema(),
	}
}

func (v *VectorIndexScanExecutor) Schema() []catalog.Column { return v.schema }

func (v *VectorIndexScanExecutor) Init() error {
	v.rows = nil
	v.pos = 0
	v.fallback = nil

	if v.limit == 0 {
		return nil
	}
	need := v.limit + v.offset
	if v.txn != nil && v.txn.HasPendingWrites() {
		return v.initFallback()
	}

	readTS := uint64(0)
	if v.txn != nil {
		readTS = v.txn.ReadTS
	}
	h := GlobalHNSW.GetOrLoadIndex(v.engine, v.table, v.index, v.metric, readTS)
	if h == nil || h.Len() == 0 {
		return v.initFallback()
	}

	searchK := min(h.Len(), need+8)
	if h.isSQ8 {
		searchK = min(h.Len(), max(need*4, 32))
	}
	ef := max(64, searchK*4)
	if v.where != nil {
		searchK = min(h.Len(), max(need*8, 128))
		ef = max(ef, searchK*2)
	}
	hits := h.Search(v.query, searchK, ef)

	slotToOut := v.table.GetSlotToOut()
	_, vecColIdx, _ := v.table.GetColumn(v.index.Columns[0])
	var rawBuf [256]byte
	rowVals := make([]any, len(v.table.Columns))
	type candRow struct {
		dist float64
		proj []any
	}
	cands := make([]candRow, 0, len(hits))

	for _, hit := range hits {
		raw, found, err := v.engine.GetRawRowInto(v.table.ID, hit.PK, readTS, rawBuf[:0])
		if err != nil {
			return err
		}
		if !found {
			continue
		}
		if err := storage.DecodeRowSlotsInto(raw, slotToOut, rowVals); err != nil {
			return err
		}
		if v.where != nil {
			cond, err := EvalRow(v.where, v.table.Columns, rowVals)
			if err != nil {
				return err
			}
			b, ok := cond.(bool)
			if !ok || !b {
				continue
			}
		}
		exactDist := hit.Distance
		if h.isSQ8 && vecColIdx >= 0 {
			if vec, ok := rowVals[vecColIdx].([]float64); ok {
				switch v.metric {
				case MetricL2:
					exactDist = L2Distance(vec, v.query)
				case MetricIP:
					exactDist = -InnerProduct(vec, v.query)
				default:
					exactDist = CosineDistance(vec, v.query)
				}
			}
		}
		proj := make([]any, len(v.schema))
		for oi, it := range v.items {
			if it.IsAll {
				copy(proj, rowVals)
				break
			}
			if cr, ok := it.Expr.(*parser.ColumnRefExpr); ok && cr.Name == "*" {
				copy(proj, rowVals)
				break
			}
			val, err := EvalRow(it.Expr, v.table.Columns, rowVals)
			if err != nil {
				return err
			}
			proj[oi] = val
		}
		CloneRowStrings(proj)
		cands = append(cands, candRow{dist: exactDist, proj: proj})
		if !h.isSQ8 && len(cands) >= need {
			break
		}
	}

	if h.isSQ8 && len(cands) > 1 {
		slices.SortFunc(cands, func(a, b candRow) int {
			if a.dist < b.dist {
				return -1
			}
			if a.dist > b.dist {
				return 1
			}
			return 0
		})
	}
	if len(cands) > need {
		cands = cands[:need]
	}
	matched := make([][]any, len(cands))
	for i := range cands {
		matched[i] = cands[i].proj
	}

	// If deleted/invisible/filtered candidates left fewer rows than requested while live rows remain, fallback safely.
	if len(matched) < need && len(hits) < h.Len() {
		return v.initFallback()
	}

	if v.offset >= len(matched) {
		v.rows = nil
	} else {
		v.rows = matched[v.offset:]
	}
	return nil
}

func (v *VectorIndexScanExecutor) initFallback() error {
	if v.fallbackFn == nil {
		return fmt.Errorf("missing vector fallback plan")
	}
	fb, err := v.fallbackFn()
	if err != nil {
		return err
	}
	v.fallback = fb
	return v.fallback.Init()
}

func (v *VectorIndexScanExecutor) Next() (*BatchChunk, error) {
	if v.fallback != nil {
		return v.fallback.Next()
	}
	if v.pos >= len(v.rows) {
		return nil, nil
	}
	if v.chunk == nil {
		v.chunk = AllocChunk(v.schema)
	} else {
		v.chunk.Reset()
	}
	for v.pos < len(v.rows) && v.chunk.Length < v.chunk.Capacity {
		v.chunk.AppendRow(v.rows[v.pos])
		v.pos++
	}
	if v.chunk.Length == 0 {
		return nil, nil
	}
	return v.chunk, nil
}

func (v *VectorIndexScanExecutor) Close() error {
	if v.chunk != nil {
		FreeChunk(v.chunk)
		v.chunk = nil
	}
	if v.fallback != nil {
		return v.fallback.Close()
	}
	return nil
}
