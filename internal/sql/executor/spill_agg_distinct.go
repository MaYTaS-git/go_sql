package executor

import (
	"fmt"
	"io"
	"os"
	"path/filepath"

	"gosql/internal/catalog"
)

type groupAggSpillState struct {
	dir         string
	numCols     int
	writers     []*spillRowWriter
	childSchema []catalog.Column
	partIdx     int
}

func newGroupAggSpill(numCols int) (*groupAggSpillState, error) {
	dir, err := os.MkdirTemp("", "gosql_gagg_*")
	if err != nil {
		return nil, err
	}
	gs := &groupAggSpillState{
		dir:     dir,
		numCols: numCols,
		writers: make([]*spillRowWriter, hashSpillParts),
	}
	for p := 0; p < hashSpillParts; p++ {
		w, err := newSpillRowWriter(filepath.Join(dir, fmt.Sprintf("g_%d.bin", p)))
		if err != nil {
			gs.close()
			return nil, err
		}
		gs.writers[p] = w
	}
	return gs, nil
}

func (gs *groupAggSpillState) writeRawRow(key string, row []any) error {
	p := hashKeyBucket([]byte(key))
	rec := make([]any, 0, len(row)+1)
	rec = append(rec, key)
	rec = append(rec, row...)
	return gs.writers[p].writeRow(rec)
}

func (gs *groupAggSpillState) closeWriters() {
	for i, w := range gs.writers {
		if w != nil {
			_ = w.close()
			gs.writers[i] = nil
		}
	}
}

func (gs *groupAggSpillState) nextPartitionRows(a *AggregateExecutor) ([][]any, bool, error) {
	if gs.partIdx >= hashSpillParts {
		return nil, false, nil
	}
	childSchema := gs.childSchema
	for gs.partIdx < hashSpillParts {
		p := gs.partIdx
		gs.partIdx++
		r, err := newSpillRowReader(filepath.Join(gs.dir, fmt.Sprintf("g_%d.bin", p)))
		if err != nil {
			return nil, false, err
		}
		groups := make(map[string]*aggGroup)
		var groupOrder []string
		for {
			rec, err := r.readRow(-1)
			if err == io.EOF {
				break
			}
			if err != nil {
				_ = r.close()
				return nil, false, err
			}
			isSaved, key, row, saved := decodeGroupAggRecord(rec, gs.numCols)
			if row == nil {
				continue
			}
			grp, ok := groups[key]
			if !ok {
				grp = &aggGroup{firstRow: row, states: a.initGroupStates(childSchema)}
				groups[key] = grp
				groupOrder = append(groupOrder, key)
			}
			if isSaved {
				for si := 0; si < len(grp.states) && si < len(saved); si++ {
					mergeSavedAggState(&grp.states[si], &saved[si])
				}
				continue
			}
			for si := range grp.states {
				st := &grp.states[si]
				if st.fnName == "" {
					continue
				}
				if st.fnName == "COUNT" && (st.isStar || st.argExpr == nil) {
					st.count++
					continue
				}
				if v, err := EvalRow(st.argExpr, childSchema, row); err == nil {
					accumulateValue(st, v)
				}
			}
		}
		_ = r.close()
		if len(groupOrder) == 0 {
			continue
		}
		var out [][]any
		for _, key := range groupOrder {
			grp := groups[key]
			outRow, evalSchema, evalRow := finalizeGroupCompoundRow(a.items, a.compound, childSchema, grp.firstRow, grp.states)
			if a.having != nil {
				hExpr, hSchema, hRow := a.having, a.schema, outRow
				if a.compound != nil && a.compound.evalHaving != nil {
					hExpr, hSchema, hRow = a.compound.evalHaving, evalSchema, evalRow
				}
				res, err := EvalRow(hExpr, hSchema, hRow)
				if err != nil {
					continue
				}
				if b, ok := toBool(res); !ok || !b {
					continue
				}
			}
			out = append(out, outRow)
		}
		if len(out) > 0 {
			return out, true, nil
		}
	}
	return nil, false, nil
}

func (gs *groupAggSpillState) close() {
	if gs == nil {
		return
	}
	gs.closeWriters()
	if gs.dir != "" {
		_ = os.RemoveAll(gs.dir)
	}
}

func decodeGroupAggRecord(rec []any, childCols int) (isSaved bool, key string, firstRow []any, savedStates []aggItemState) {
	if len(rec) >= 4 {
		if tag, ok := rec[0].(string); ok && tag == "__GSTATE__" {
			key, _ = rec[1].(string)
			fLen64, _ := rec[2].(int64)
			fLen := int(fLen64)
			pos := 3 + fLen
			if pos >= len(rec) {
				return true, key, nil, nil
			}
			firstRow = rec[3:pos]
			sCnt64, _ := rec[pos].(int64)
			pos++
			sCnt := int(sCnt64)
			savedStates = make([]aggItemState, sCnt)
			for i := 0; i < sCnt && pos+6 < len(rec); i++ {
				fn, _ := rec[pos].(string)
				cnt, _ := rec[pos+1].(int64)
				sm, _ := rec[pos+2].(float64)
				hs, _ := rec[pos+3].(bool)
				mn := rec[pos+4]
				mx := rec[pos+5]
				aLen64, _ := rec[pos+6].(int64)
				pos += 7
				aLen := int(aLen64)
				var arr []any
				if aLen > 0 && pos+aLen <= len(rec) {
					arr = make([]any, aLen)
					copy(arr, rec[pos:pos+aLen])
					pos += aLen
				}
				savedStates[i] = aggItemState{fnName: fn, count: cnt, sum: sm, hasSum: hs, minVal: mn, maxVal: mx, arrVals: arr}
			}
			return true, key, firstRow, savedStates
		}
	}
	if len(rec) >= 1+childCols {
		key, _ = rec[0].(string)
		return false, key, rec[1 : 1+childCols], nil
	}
	return false, "", nil, nil
}

func mergeSavedAggState(dst, src *aggItemState) {
	if dst.fnName == "" {
		return
	}
	switch dst.fnName {
	case "COUNT":
		dst.count += src.count
	case "SUM", "AVG":
		dst.sum += src.sum
		dst.count += src.count
		if src.hasSum {
			dst.hasSum = true
		}
	case "MIN":
		if src.minVal != nil && (dst.minVal == nil || compareValues(src.minVal, dst.minVal) < 0) {
			dst.minVal = src.minVal
		}
	case "MAX":
		if src.maxVal != nil && (dst.maxVal == nil || compareValues(src.maxVal, dst.maxVal) > 0) {
			dst.maxVal = src.maxVal
		}
	case "ARRAY_AGG":
		dst.arrVals = append(dst.arrVals, src.arrVals...)
	}
}
