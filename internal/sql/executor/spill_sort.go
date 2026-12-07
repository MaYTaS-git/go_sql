package executor

import (
	"fmt"
	"io"
	"os"
	"path/filepath"
	"slices"

	"gosql/internal/catalog"
	"gosql/internal/sql/parser"
)

type sortRunNode struct {
	runIdx int
	item   sortItem
}

type externalSortStream struct {
	dir     string
	numCols int
	schema  []catalog.Column
	orderBy []parser.OrderByItem
	typed   bool
	colIdx  int
	dt      catalog.DataType
	desc    bool
	readers []*spillRowReader
	heap    []sortRunNode
	seq     uint64
}

func newExternalSortStream(schema []catalog.Column, orderBy []parser.OrderByItem) (*externalSortStream, error) {
	dir, err := os.MkdirTemp("", "gosql_sort_*")
	if err != nil {
		return nil, err
	}
	es := &externalSortStream{
		dir:     dir,
		numCols: len(schema),
		schema:  schema,
		orderBy: orderBy,
		colIdx:  -1,
	}
	if len(orderBy) == 1 {
		if cr, ok := orderBy[0].Expr.(*parser.ColumnRefExpr); ok {
			if ci := resolveColumnIndex(schema, cr.Table, cr.Name); ci >= 0 {
				dt := schema[ci].Type
				if isIntType(dt) || isFloatType(dt) || isStrCol(dt) {
					es.typed = true
					es.colIdx = ci
					es.dt = dt
					es.desc = orderBy[0].Desc
				}
			}
		}
	}
	return es, nil
}

func (es *externalSortStream) writeRun(items []sortItem) error {
	path := filepath.Join(es.dir, fmt.Sprintf("run_%d.bin", len(es.readers)))
	w, err := newSpillRowWriter(path)
	if err != nil {
		return err
	}
	for i := range items {
		if err := w.writeRow(items[i].row); err != nil {
			_ = w.close()
			return err
		}
	}
	if err := w.close(); err != nil {
		return err
	}
	r, err := newSpillRowReader(path)
	if err != nil {
		return err
	}
	es.readers = append(es.readers, r)
	return nil
}

func (es *externalSortStream) finishInit() error {
	es.heap = make([]sortRunNode, 0, len(es.readers))
	for i, r := range es.readers {
		row, err := r.readRow(es.numCols)
		if err == io.EOF {
			continue
		}
		if err != nil {
			return err
		}
		es.heap = append(es.heap, sortRunNode{runIdx: i, item: es.makeItem(row)})
		es.siftUp(len(es.heap) - 1)
	}
	return nil
}

func (es *externalSortStream) makeItem(row []any) sortItem {
	it := sortItem{row: row, seq: es.seq}
	es.seq++
	if es.typed {
		v := row[es.colIdx]
		it.isNull = v == nil
		if !it.isNull {
			switch {
			case isIntType(es.dt):
				it.keyI, _ = v.(int64)
			case isFloatType(es.dt):
				it.keyF, _ = toFloat64(v)
			default:
				it.keyS, _ = v.(string)
			}
		}
		return it
	}
	keys := make([]any, len(es.orderBy))
	for oi, ord := range es.orderBy {
		keys[oi], _ = EvalRow(ord.Expr, es.schema, row)
	}
	it.keys = keys
	return it
}

func (es *externalSortStream) less(a, b sortRunNode) bool {
	if es.typed {
		if c := cmpTypedSortItem(a.item, b.item, es.dt, es.desc); c != 0 {
			return c < 0
		}
		return a.runIdx < b.runIdx
	}
	for oi, ord := range es.orderBy {
		cmp := compareValues(a.item.keys[oi], b.item.keys[oi])
		if cmp != 0 {
			if ord.Desc {
				return cmp > 0
			}
			return cmp < 0
		}
	}
	return a.runIdx < b.runIdx
}

func (es *externalSortStream) siftUp(i int) {
	for i > 0 {
		p := (i - 1) / 2
		if !es.less(es.heap[i], es.heap[p]) {
			break
		}
		es.heap[p], es.heap[i] = es.heap[i], es.heap[p]
		i = p
	}
}

func (es *externalSortStream) siftDown(i int) {
	n := len(es.heap)
	for {
		l := 2*i + 1
		if l >= n {
			break
		}
		best := l
		if r := l + 1; r < n && es.less(es.heap[r], es.heap[best]) {
			best = r
		}
		if !es.less(es.heap[best], es.heap[i]) {
			break
		}
		es.heap[i], es.heap[best] = es.heap[best], es.heap[i]
		i = best
	}
}

func (es *externalSortStream) nextChunk(out *BatchChunk) (*BatchChunk, error) {
	if len(es.heap) == 0 {
		return nil, nil
	}
	out.Reset()
	for len(es.heap) > 0 && out.Length < out.Capacity {
		top := es.heap[0]
		out.AppendRow(top.item.row)
		row, err := es.readers[top.runIdx].readRow(es.numCols)
		if err == io.EOF {
			last := es.heap[len(es.heap)-1]
			es.heap = es.heap[:len(es.heap)-1]
			if len(es.heap) > 0 {
				es.heap[0] = last
				es.siftDown(0)
			}
			continue
		}
		if err != nil {
			return nil, err
		}
		es.heap[0] = sortRunNode{runIdx: top.runIdx, item: es.makeItem(row)}
		es.siftDown(0)
	}
	if out.Length == 0 {
		return nil, nil
	}
	return out, nil
}

func (es *externalSortStream) close() {
	if es == nil {
		return
	}
	for _, r := range es.readers {
		_ = r.close()
	}
	es.readers = nil
	if es.dir != "" {
		_ = os.RemoveAll(es.dir)
	}
}

func sortTypedItems(items []sortItem, dt catalog.DataType, desc bool) {
	slices.SortFunc(items, func(a, b sortItem) int {
		if c := cmpTypedSortItem(a, b, dt, desc); c != 0 {
			return c
		}
		if a.seq < b.seq {
			return -1
		}
		return 1
	})
}

func sortGenericItems(items []sortItem, orderBy []parser.OrderByItem) {
	slices.SortFunc(items, func(a, b sortItem) int {
		for oi, ord := range orderBy {
			cmp := compareValues(a.keys[oi], b.keys[oi])
			if cmp != 0 {
				if ord.Desc {
					return -cmp
				}
				return cmp
			}
		}
		if a.seq < b.seq {
			return -1
		}
		return 1
	})
}
