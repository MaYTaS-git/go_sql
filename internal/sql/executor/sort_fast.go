package executor

import (
	"slices"

	"gosql/internal/catalog"
	"gosql/internal/sql/parser"
)

type sortItem struct {
	row    []any
	keys   []any
	keyI   int64
	keyF   float64
	keyS   string
	isNull bool
	seq    uint64
}

func (s *SortExecutor) initTypedOrTopK(schema []catalog.Column) (bool, error) {
	if s.topK == 0 {
		s.allRows = nil
		return true, nil
	}
	if len(s.orderBy) != 1 {
		if s.topK > 0 {
			return true, s.initGenericTopK(schema)
		}
		return false, nil
	}
	cr, ok := s.orderBy[0].Expr.(*parser.ColumnRefExpr)
	if !ok {
		if s.topK > 0 {
			if handled, err := s.initVectorTopK(schema); handled || err != nil {
				return true, err
			}
			return true, s.initGenericTopK(schema)
		}
		return false, nil
	}
	colIdx := resolveColumnIndex(schema, cr.Table, cr.Name)
	if colIdx < 0 {
		return false, nil
	}
	dt := schema[colIdx].Type
	if !(isIntType(dt) || isFloatType(dt) || isStrCol(dt)) {
		if s.topK > 0 {
			return true, s.initGenericTopK(schema)
		}
		return false, nil
	}

	desc := s.orderBy[0].Desc
	better := func(a, b sortItem) bool { return typedBetter(a, b, dt, desc) }
	var items []sortItem
	if s.topK > 0 {
		items = make([]sortItem, 0, min(s.topK, 1024))
	}
	var seq uint64
	budget := QuerySpillBudget()
	var usedBytes int64
	var ext *externalSortStream

	for {
		chunk, err := s.child.Next()
		if err != nil {
			if ext != nil {
				ext.close()
			}
			return true, err
		}
		if chunk == nil {
			break
		}
		cv := &chunk.Columns[colIdx]
		for i := 0; i < chunk.Length; i++ {
			actual := i
			if chunk.HasSel {
				actual = int(chunk.SelVector[i])
			}
			cand := sortItem{seq: seq, isNull: cv.Nulls[actual]}
			seq++
			if !cand.isNull {
				if isIntType(dt) {
					cand.keyI = cv.Int64s[actual]
				} else if isFloatType(dt) {
					cand.keyF = cv.Float64s[actual]
				} else {
					cand.keyS = cv.Strings[actual]
				}
			}
			if s.topK > 0 && len(items) == s.topK && !better(cand, items[0]) {
				continue
			}
			row := make([]any, len(schema))
			chunk.GetRow(i, row)
			CloneRowStrings(row)
			cand.row = row
			if isStrCol(dt) && !cand.isNull {
				cand.keyS, _ = row[colIdx].(string)
			}
			if s.topK > 0 {
				if len(items) < s.topK {
					items = append(items, cand)
					siftUpHeap(items, len(items)-1, better)
				} else {
					items[0] = cand
					siftDownHeap(items, 0, better)
				}
			} else {
				items = append(items, cand)
				usedBytes += estimateRowMemBytes(row) + 48
				if usedBytes > budget {
					if ext == nil {
						if ext, err = newExternalSortStream(schema, s.orderBy); err != nil {
							return true, err
						}
					}
					sortTypedItems(items, dt, desc)
					if err := ext.writeRun(items); err != nil {
						ext.close()
						return true, err
					}
					items, usedBytes = items[:0], 0
				}
			}
		}
	}

	if ext != nil {
		if len(items) > 0 {
			sortTypedItems(items, dt, desc)
			if err := ext.writeRun(items); err != nil {
				ext.close()
				return true, err
			}
		}
		if err := ext.finishInit(); err != nil {
			ext.close()
			return true, err
		}
		s.extSort = ext
		return true, nil
	}

	slices.SortFunc(items, func(a, b sortItem) int {
		if c := cmpTypedSortItem(a, b, dt, desc); c != 0 {
			return c
		}
		if a.seq < b.seq {
			return -1
		}
		return 1
	})
	s.allRows = make([][]any, len(items))
	for i := range items {
		s.allRows[i] = items[i].row
	}
	return true, nil
}

func (s *SortExecutor) initGenericTopK(schema []catalog.Column) error {
	items := make([]sortItem, 0, min(s.topK, 1024))
	better := func(a, b sortItem) bool { return genericBetter(a, b, s.orderBy) }
	rowBuf := make([]any, len(schema))
	var seq uint64
	for {
		chunk, err := s.child.Next()
		if err != nil {
			return err
		}
		if chunk == nil {
			break
		}
		for i := 0; i < chunk.Length; i++ {
			chunk.GetRow(i, rowBuf)
			keys := make([]any, len(s.orderBy))
			for oi, ord := range s.orderBy {
				keys[oi], _ = EvalRow(ord.Expr, schema, rowBuf)
			}
			cand := sortItem{keys: keys, seq: seq}
			seq++
			if len(items) == s.topK && !better(cand, items[0]) {
				continue
			}
			row := make([]any, len(schema))
			copy(row, rowBuf)
			CloneRowStrings(row)
			cand.row = row
			if len(items) < s.topK {
				items = append(items, cand)
				siftUpHeap(items, len(items)-1, better)
			} else {
				items[0] = cand
				siftDownHeap(items, 0, better)
			}
		}
	}
	slices.SortFunc(items, func(a, b sortItem) int {
		if better(a, b) {
			return -1
		}
		return 1
	})
	s.allRows = make([][]any, len(items))
	for i := range items {
		s.allRows[i] = items[i].row
	}
	return nil
}

func cmpTypedSortItem(a, b sortItem, dt catalog.DataType, desc bool) int {
	if a.isNull != b.isNull {
		c := 1
		if a.isNull {
			c = -1
		}
		if desc {
			return -c
		}
		return c
	}
	if a.isNull {
		return 0
	}
	var c int
	if isIntType(dt) {
		if a.keyI < b.keyI {
			c = -1
		} else if a.keyI > b.keyI {
			c = 1
		}
	} else if isFloatType(dt) {
		if a.keyF < b.keyF {
			c = -1
		} else if a.keyF > b.keyF {
			c = 1
		}
	} else {
		if a.keyS < b.keyS {
			c = -1
		} else if a.keyS > b.keyS {
			c = 1
		}
	}
	if desc {
		return -c
	}
	return c
}

func typedBetter(a, b sortItem, dt catalog.DataType, desc bool) bool {
	if c := cmpTypedSortItem(a, b, dt, desc); c != 0 {
		return c < 0
	}
	return a.seq < b.seq
}

func genericBetter(a, b sortItem, orderBy []parser.OrderByItem) bool {
	for oi, ord := range orderBy {
		cmp := compareValues(a.keys[oi], b.keys[oi])
		if cmp != 0 {
			if ord.Desc {
				return cmp > 0
			}
			return cmp < 0
		}
	}
	return a.seq < b.seq
}

func siftUpHeap(h []sortItem, i int, better func(a, b sortItem) bool) {
	for i > 0 {
		p := (i - 1) / 2
		if !better(h[p], h[i]) {
			break
		}
		h[p], h[i] = h[i], h[p]
		i = p
	}
}

func siftDownHeap(h []sortItem, i int, better func(a, b sortItem) bool) {
	n := len(h)
	for {
		l := 2*i + 1
		if l >= n {
			break
		}
		worst := l
		if r := l + 1; r < n && better(h[worst], h[r]) {
			worst = r
		}
		if !better(h[i], h[worst]) {
			break
		}
		h[i], h[worst] = h[worst], h[i]
		i = worst
	}
}
