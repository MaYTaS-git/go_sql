package cluster

import (
	"fmt"
	"strings"

	"gosql/internal/catalog"
	"gosql/internal/sql/executor"
	"gosql/internal/sql/parser"
)

func (c *Coordinator) syncSerialIfNeeded(db string, tbl *catalog.Table) {
	hasSerial := false
	for _, col := range tbl.Columns {
		if col.IsSerial {
			hasSerial = true
			break
		}
	}
	if !hasSerial {
		return
	}
	c.serialMu.Lock()
	done := c.serialSynced[tbl.ID]
	c.serialMu.Unlock()
	if done {
		return
	}
	for _, col := range tbl.Columns {
		if !col.IsSerial {
			continue
		}
		res, err := c.execSQLAllShards(db, fmt.Sprintf("SELECT MAX(%s) FROM %s", col.Name, tbl.Name), c.clock.Now())
		if err == nil {
			var mx int64
			for _, r := range res {
				if len(r.Rows) > 0 && len(r.Rows[0]) > 0 && r.Rows[0][0] != nil {
					if v := asInt64Val(r.Rows[0][0]); v > mx {
						mx = v
					}
				}
			}
			if mx > 0 {
				tbl.EnsureAutoIDAtLeast(mx)
			}
		}
	}
	c.serialMu.Lock()
	c.serialSynced[tbl.ID] = true
	c.serialMu.Unlock()
}

func (c *Coordinator) materializeSerialInsert(db, rawSQL string, tbl *catalog.Table, s *parser.InsertStmt) (*parser.InsertStmt, string) {
	c.syncSerialIfNeeded(db, tbl)
	var serialColIndices []int
	for i := range tbl.Columns {
		if tbl.Columns[i].IsSerial {
			serialColIndices = append(serialColIndices, i)
		}
	}
	if len(serialColIndices) == 0 {
		return s, rawSQL
	}

	specifiedCol := make([]bool, len(tbl.Columns))
	colPos := make([]int, len(tbl.Columns))
	for i := range tbl.Columns {
		colPos[i] = i
		specifiedCol[i] = true
	}
	if len(s.Columns) > 0 {
		specifiedCol = make([]bool, len(tbl.Columns))
		colPos = make([]int, len(s.Columns))
		for i, cname := range s.Columns {
			_, idx, ok := tbl.GetColumn(cname)
			if !ok {
				return s, rawSQL
			}
			colPos[i] = idx
			specifiedCol[idx] = true
		}
	}

	needInject := false
	for _, si := range serialColIndices {
		if !specifiedCol[si] {
			needInject = true
			break
		}
	}

	isRaw := len(s.RawTuples) > 0
	numRows := len(s.Values)
	if isRaw {
		numRows = len(s.RawTuples)
	}
	if !needInject {
		// Still advance Coordinator's auto-ID sequence when explicit SERIAL values are provided.
		for rowIdx := 0; rowIdx < numRows; rowIdx++ {
			for ci, pos := range colPos {
				if !tbl.Columns[pos].IsSerial {
					continue
				}
				var v any
				if isRaw {
					if ci < len(s.RawTuples[rowIdx]) {
						v = s.RawTuples[rowIdx][ci]
					}
				} else if ci < len(s.Values[rowIdx]) {
					v, _ = executor.EvalRow(s.Values[rowIdx][ci], nil, nil)
				}
				if id := asInt64Val(v); id > 0 {
					tbl.EnsureAutoIDAtLeast(id)
				}
			}
		}
		return s, rawSQL
	}

	newCols := append([]string(nil), s.Columns...)
	if len(newCols) == 0 {
		for _, col := range tbl.Columns {
			newCols = append(newCols, col.Name)
		}
	}
	var injected []int
	for _, si := range serialColIndices {
		if !specifiedCol[si] {
			newCols = append(newCols, tbl.Columns[si].Name)
			injected = append(injected, si)
		}
	}

	newVals := make([][]parser.Expression, numRows)
	for rowIdx := 0; rowIdx < numRows; rowIdx++ {
		var row []parser.Expression
		if isRaw {
			for _, rv := range s.RawTuples[rowIdx] {
				row = append(row, &parser.LiteralExpr{Value: rv})
			}
		} else {
			row = append(row, s.Values[rowIdx]...)
		}
		for _, si := range injected {
			_ = si
			row = append(row, &parser.LiteralExpr{Value: tbl.NextAutoID()})
		}
		newVals[rowIdx] = row
	}
	cp := *s
	cp.Columns = newCols
	cp.Values = newVals
	cp.RawTuples = nil
	indices := make([]int, len(newVals))
	for i := range indices {
		indices[i] = i
	}
	_ = strings.ToLower
	return &cp, formatInsertSubsetSQL(&cp, indices)
}
