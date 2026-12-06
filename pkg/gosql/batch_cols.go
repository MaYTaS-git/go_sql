package gosql

import (
	"context"
	"encoding/binary"
	"math"

	"gosql/internal/catalog"
	"gosql/internal/sql/executor"
	"gosql/internal/sql/parser"
	"gosql/internal/sql/planner"
	"gosql/internal/storage"
)

// ExecColumns bulk-inserts typed columnar slices ([]int64, []float64, []string, []bool)
// directly without boxing individual row cells into [][]any.
func (s *Stmt) ExecColumns(ctx context.Context, numRows int, cols ...any) (int64, error) {
	if numRows <= 0 {
		return 0, nil
	}
	tbl, _, _, _, fastIns := s.ensureFresh()
	s.mu.RLock()
	canDirect := fastIns && s.fastCompile && !s.hasHNSW && len(cols) == s.insPosLen && len(cols) == len(tbl.Columns)
	if !canDirect {
		s.mu.RUnlock()
		return s.execColumnsFallback(ctx, numRows, cols)
	}
	defer s.mu.RUnlock()

	var intCols [32][]int64
	var floatCols [32][]float64
	var strCols [32][]string
	var boolCols [32][]bool
	var colArgMap [32]int
	var slotKind [32]uint8 // 1=int64, 2=float64, 3=string, 4=bool
	var slotArg [32]int

	var seenParam uint32
	allTyped := true
	strTotal := 0
	for i := 0; i < s.insPosLen; i++ {
		p := s.argParam[i]
		if p < 0 || p >= len(cols) || (seenParam&(1<<uint(p))) != 0 {
			allTyped = false
			break
		}
		seenParam |= 1 << uint(p)
		colIdx := s.insPos[i]
		colArgMap[colIdx] = p
		sl := tbl.GetSlot(colIdx)
		dt := tbl.Columns[colIdx].Type
		switch dt {
		case catalog.TypeInt16, catalog.TypeInt32, catalog.TypeInt64, catalog.TypeTimestamp:
			slc, ok := cols[p].([]int64)
			if !ok || len(slc) < numRows {
				allTyped = false
				break
			}
			intCols[p] = slc
			if tbl.Columns[colIdx].IsSerial && numRows > 0 {
				maxV := slc[0]
				for r := 1; r < numRows; r++ {
					if slc[r] > maxV {
						maxV = slc[r]
					}
				}
				tbl.EnsureAutoIDAtLeast(maxV)
			}
			slotKind[sl] = 1
			slotArg[sl] = p
		case catalog.TypeFloat32, catalog.TypeFloat64:
			slc, ok := cols[p].([]float64)
			if !ok || len(slc) < numRows {
				allTyped = false
				break
			}
			floatCols[p] = slc
			slotKind[sl] = 2
			slotArg[sl] = p
		case catalog.TypeString, catalog.TypeJSON, catalog.TypeUUID, catalog.TypeNumeric:
			slc, ok := cols[p].([]string)
			if !ok || len(slc) < numRows {
				allTyped = false
				break
			}
			strCols[p] = slc
			slotKind[sl] = 3
			slotArg[sl] = p
			for r := 0; r < numRows; r++ {
				strTotal += len(slc[r])
			}
		case catalog.TypeBool:
			slc, ok := cols[p].([]bool)
			if !ok || len(slc) < numRows {
				allTyped = false
				break
			}
			boolCols[p] = slc
			slotKind[sl] = 4
			slotArg[sl] = p
		default:
			allTyped = false
		}
		if !allTyped {
			break
		}
	}
	if !allTyped || (slotKind[s.pkSlot] != 1 && slotKind[s.pkSlot] != 3) {
		return s.execColumnsFallbackLocked(ctx, tbl, numRows, cols)
	}

	sc := batchScratchPool.Get().(*batchScratch)
	sc.pkSlab = sc.pkSlab[:0]
	sc.plSlab = sc.plSlab[:0]
	sc.spans = sc.spans[:0]
	sc.rows = sc.rows[:0]
	defer func() {
		clear(sc.rows)
		batchScratchPool.Put(sc)
	}()

	needPK := numRows * 16
	if slotKind[s.pkSlot] == 1 {
		needPK = numRows * 9
	}
	if cap(sc.pkSlab) < needPK {
		sc.pkSlab = make([]byte, 0, needPK)
	}
	perRowFixed := 2 + s.slotCount*9
	needPL := numRows*perRowFixed + strTotal
	if cap(sc.plSlab) < needPL {
		sc.plSlab = make([]byte, 0, needPL)
	}
	if cap(sc.spans) < numRows {
		sc.spans = make([]batchSpan, 0, numRows)
	}
	if cap(sc.rows) < numRows {
		sc.rows = make([]storage.BatchRow, 0, numRows)
	}

	pkIsInt := slotKind[s.pkSlot] == 1
	pkParam := slotArg[s.pkSlot]
	for r := 0; r < numRows; r++ {
		pkStart := len(sc.pkSlab)
		if pkIsInt {
			sc.pkSlab = storage.EncodeInt64(sc.pkSlab, intCols[pkParam][r])
		} else {
			sc.pkSlab = storage.EncodeString(sc.pkSlab, strCols[pkParam][r])
		}
		pkLen := len(sc.pkSlab) - pkStart

		plStart := len(sc.plSlab)
		sc.plSlab = binary.BigEndian.AppendUint16(sc.plSlab, uint16(s.slotCount))
		for sl := 0; sl < s.slotCount; sl++ {
			a := slotArg[sl]
			switch slotKind[sl] {
			case 1:
				sc.plSlab = append(sc.plSlab, storage.TagInt64)
				sc.plSlab = binary.BigEndian.AppendUint64(sc.plSlab, uint64(intCols[a][r]))
			case 2:
				sc.plSlab = append(sc.plSlab, storage.TagFloat64)
				sc.plSlab = binary.BigEndian.AppendUint64(sc.plSlab, math.Float64bits(floatCols[a][r]))
			case 3:
				sv := strCols[a][r]
				sc.plSlab = append(sc.plSlab, storage.TagString)
				sc.plSlab = binary.BigEndian.AppendUint32(sc.plSlab, uint32(len(sv)))
				sc.plSlab = append(sc.plSlab, sv...)
			case 4:
				if boolCols[a][r] {
					sc.plSlab = append(sc.plSlab, storage.TagBoolTrue)
				} else {
					sc.plSlab = append(sc.plSlab, storage.TagBoolFalse)
				}
			default:
				sc.plSlab = append(sc.plSlab, storage.TagNull)
			}
		}
		plLen := len(sc.plSlab) - plStart
		sc.spans = append(sc.spans, batchSpan{pkOff: pkStart, pkLen: pkLen, plOff: plStart, plLen: plLen})
	}

	for i := range sc.spans {
		sp := sc.spans[i]
		sc.rows = append(sc.rows, storage.BatchRow{
			PKBytes: sc.pkSlab[sp.pkOff : sp.pkOff+sp.pkLen],
			Payload: sc.plSlab[sp.plOff : sp.plOff+sp.plLen],
		})
	}
	prevSeq, newSeq, commitTS, err := s.db.engine.CommitDirectBatch(tbl.ID, sc.rows, true, s.db.clock)
	if err != nil {
		return 0, err
	}
	in := executor.ColumnarBatchInput{
		NumRows: numRows,
		ColArg:  colArgMap[:len(tbl.Columns)],
		Ints:    intCols[:len(cols)],
		Floats:  floatCols[:len(cols)],
		Strings: strCols[:len(cols)],
		Bools:   boolCols[:len(cols)],
	}
	if !executor.GlobalColumnCache.AppendTypedColumns(s.db.engine.ID(), tbl, prevSeq, newSeq, commitTS, in) {
		executor.GlobalColumnCache.AppendRawBatch(s.db.engine.ID(), tbl, prevSeq, newSeq, commitTS, sc.rows)
	}
	planner.GlobalStats.AdjustRowDelta(tbl.ID, int64(numRows))
	return int64(numRows), nil
}

func (s *Stmt) execColumnsFallbackLocked(ctx context.Context, tbl *catalog.Table, numRows int, cols []any) (int64, error) {
	ins := s.ast.(*parser.InsertStmt)
	batch, err := extractColumnBatchRows(numRows, cols)
	if err != nil {
		return 0, err
	}
	_ = ctx
	return s.execFastInsertBatchLocked(tbl, ins, batch)
}

func (s *Stmt) execColumnsFallback(ctx context.Context, numRows int, cols []any) (int64, error) {
	batch, err := extractColumnBatchRows(numRows, cols)
	if err != nil {
		return 0, err
	}
	return s.ExecBatch(ctx, batch)
}

func extractColumnBatchRows(numRows int, cols []any) ([][]any, error) {
	batch := make([][]any, numRows)
	for r := 0; r < numRows; r++ {
		row := make([]any, len(cols))
		for c, slc := range cols {
			switch s := slc.(type) {
			case []int64:
				row[c] = s[r]
			case []int:
				row[c] = int64(s[r])
			case []float64:
				row[c] = s[r]
			case []string:
				row[c] = s[r]
			case []bool:
				row[c] = s[r]
			case []any:
				row[c] = s[r]
			}
		}
		batch[r] = row
	}
	return batch, nil
}
