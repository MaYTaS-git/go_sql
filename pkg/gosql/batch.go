package gosql

import (
	"context"
	"encoding/binary"
	"fmt"
	"sync"

	"gosql/internal/catalog"
	"gosql/internal/sql/executor"
	"gosql/internal/sql/parser"
	"gosql/internal/sql/planner"
	"gosql/internal/storage"
)

type batchSpan struct {
	pkOff, pkLen int
	plOff, plLen int
}

type batchScratch struct {
	pkSlab []byte
	plSlab []byte
	spans  []batchSpan
	rows   []storage.BatchRow
}

var batchScratchPool = sync.Pool{
	New: func() any {
		return &batchScratch{
			pkSlab: make([]byte, 0, 16384),
			plSlab: make([]byte, 0, 65536),
			spans:  make([]batchSpan, 0, 1024),
			rows:   make([]storage.BatchRow, 0, 1024),
		}
	},
}

// ExecBatch executes a prepared INSERT statement across many parameter rows inside a single atomic transaction.
func (s *Stmt) ExecBatch(ctx context.Context, batchArgs [][]any) (int64, error) {
	if len(batchArgs) == 0 {
		return 0, nil
	}
	tbl, _, _, _, fastIns := s.ensureFresh()
	if !fastIns {
		var total int64
		for _, args := range batchArgs {
			n, err := s.Exec(ctx, args...)
			if err != nil {
				return total, err
			}
			total += n
		}
		return total, nil
	}

	ins := s.ast.(*parser.InsertStmt)
	s.mu.RLock()
	defer s.mu.RUnlock()
	return s.execFastInsertBatchLocked(tbl, ins, batchArgs)
}

func (s *Stmt) execFastInsertBatchLocked(tbl *catalog.Table, ins *parser.InsertStmt, batchArgs [][]any) (int64, error) {
	sc := batchScratchPool.Get().(*batchScratch)
	sc.pkSlab = sc.pkSlab[:0]
	sc.plSlab = sc.plSlab[:0]
	sc.spans = sc.spans[:0]
	sc.rows = sc.rows[:0]
	defer func() {
		clear(sc.rows)
		batchScratchPool.Put(sc)
	}()

	if s.fastCompile && !s.hasHNSW {
		return s.execFastCompiledBatchLocked(tbl, batchArgs, sc)
	}

	var vals [32]any
	var slotVals [32]any
	row := vals[:len(tbl.Columns)]
	nCols := len(tbl.Columns)
	var hnswRows [][]any
	if s.hasHNSW {
		hnswRows = make([][]any, 0, len(batchArgs))
	}

	for _, args := range batchArgs {
		clear(row)
		for i, ex := range ins.Values[0] {
			switch e := ex.(type) {
			case *parser.LiteralExpr:
				row[s.insPos[i]] = e.Value
			case *parser.ParamExpr:
				if e.Index < 1 || e.Index > len(args) {
					return 0, fmt.Errorf("missing parameter $%d", e.Index)
				}
				row[s.insPos[i]] = args[e.Index-1]
			default:
				return 0, fmt.Errorf("unsupported expression in ExecBatch")
			}
		}
		for i := range nCols {
			c := &tbl.Columns[i]
			if !c.Nullable && row[i] == nil && !c.IsSerial {
				return 0, fmt.Errorf("null value violates not-null constraint on %s", c.Name)
			}
			if c.IsSerial {
				if row[i] == nil {
					row[i] = tbl.NextAutoID()
				} else if iv, ok := asInt64Val(row[i]); ok {
					tbl.EnsureAutoIDAtLeast(iv)
				}
			}
		}
		pkStart := len(sc.pkSlab)
		sc.pkSlab = encodeKeyTypedInto(sc.pkSlab, s.pkColType, row[s.pkColIdx])
		pkLen := len(sc.pkSlab) - pkStart
		if pkLen == 0 {
			return 0, fmt.Errorf("failed to encode primary key")
		}
		clear(slotVals[:s.slotCount])
		for i, v := range row {
			sl := tbl.GetSlot(i)
			if sl >= 0 && sl < s.slotCount {
				slotVals[sl] = v
			}
		}
		plStart := len(sc.plSlab)
		sc.plSlab = storage.EncodeRowPayloadInto(sc.plSlab, slotVals[:s.slotCount])
		plLen := len(sc.plSlab) - plStart
		sc.spans = append(sc.spans, batchSpan{pkOff: pkStart, pkLen: pkLen, plOff: plStart, plLen: plLen})
		if s.hasHNSW {
			cp := make([]any, nCols)
			copy(cp, row)
			hnswRows = append(hnswRows, cp)
		}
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
	executor.GlobalColumnCache.AppendRawBatch(s.db.engine.ID(), tbl, prevSeq, newSeq, commitTS, sc.rows)
	if s.hasHNSW {
		for i := range sc.rows {
			executor.GlobalHNSW.UpsertRow(s.db.engine, tbl.ID, sc.rows[i].PKBytes, hnswRows[i])
		}
	}
	affected := int64(len(sc.rows))
	planner.GlobalStats.AdjustRowDelta(tbl.ID, affected)
	return affected, nil
}

func (s *Stmt) execFastCompiledBatchLocked(tbl *catalog.Table, batchArgs [][]any, sc *batchScratch) (int64, error) {
	if cap(sc.pkSlab) < len(batchArgs)*12 {
		sc.pkSlab = make([]byte, 0, len(batchArgs)*12)
	}
	if cap(sc.plSlab) < len(batchArgs)*(2+s.slotCount*10) {
		sc.plSlab = make([]byte, 0, len(batchArgs)*(2+s.slotCount*10))
	}
	for _, args := range batchArgs {
		var pkVal any
		switch s.slotMode[s.pkSlot] {
		case 1:
			pkVal = s.slotLit[s.pkSlot]
			if s.slotSerial[s.pkSlot] {
				if iv, ok := asInt64Val(pkVal); ok {
					tbl.EnsureAutoIDAtLeast(iv)
				}
			}
		case 2:
			p := s.slotParam[s.pkSlot]
			if p >= len(args) {
				return 0, fmt.Errorf("missing parameter $%d", p+1)
			}
			pkVal = args[p]
			if pkVal == nil && s.slotSerial[s.pkSlot] {
				pkVal = tbl.NextAutoID()
			} else if s.slotSerial[s.pkSlot] {
				if iv, ok := asInt64Val(pkVal); ok {
					tbl.EnsureAutoIDAtLeast(iv)
				}
			}
		case 3:
			pkVal = tbl.NextAutoID()
		}
		if pkVal == nil && !s.slotNullable[s.pkSlot] {
			return 0, fmt.Errorf("null value violates primary key constraint")
		}
		pkStart := len(sc.pkSlab)
		sc.pkSlab = encodeKeyTypedInto(sc.pkSlab, s.pkColType, pkVal)
		pkLen := len(sc.pkSlab) - pkStart
		if pkLen == 0 {
			return 0, fmt.Errorf("failed to encode primary key")
		}

		plStart := len(sc.plSlab)
		sc.plSlab = binary.BigEndian.AppendUint16(sc.plSlab, uint16(s.slotCount))
		for sl := 0; sl < s.slotCount; sl++ {
			if sl == s.pkSlot {
				sc.plSlab = storage.AppendEncodedValue(sc.plSlab, pkVal)
				continue
			}
			switch s.slotMode[sl] {
			case 0:
				sc.plSlab = append(sc.plSlab, storage.TagNull)
			case 1:
				sc.plSlab = storage.AppendEncodedValue(sc.plSlab, s.slotLit[sl])
			case 2:
				p := s.slotParam[sl]
				if p >= len(args) {
					return 0, fmt.Errorf("missing parameter $%d", p+1)
				}
				v := args[p]
				if v == nil && !s.slotNullable[sl] {
					if s.slotSerial[sl] {
						v = tbl.NextAutoID()
					} else {
						return 0, fmt.Errorf("null value violates not-null constraint")
					}
				}
				sc.plSlab = storage.AppendEncodedValue(sc.plSlab, v)
			case 3:
				sc.plSlab = storage.AppendEncodedValue(sc.plSlab, tbl.NextAutoID())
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
	executor.GlobalColumnCache.AppendRawBatch(s.db.engine.ID(), tbl, prevSeq, newSeq, commitTS, sc.rows)
	affected := int64(len(sc.rows))
	planner.GlobalStats.AdjustRowDelta(tbl.ID, affected)
	return affected, nil
}

func hasNonHNSWIndexes(tbl *catalog.Table) bool {
	for i := range tbl.Indexes {
		if tbl.Indexes[i].Method != "hnsw" {
			return true
		}
	}
	return false
}

func hasOnlyHNSWIndex(tbl *catalog.Table) bool {
	return len(tbl.Indexes) > 0 && !hasNonHNSWIndexes(tbl)
}

func asInt64Val(v any) (int64, bool) {
	switch x := v.(type) {
	case int64:
		return x, true
	case int:
		return int64(x), true
	case int32:
		return int64(x), true
	default:
		return 0, false
	}
}

func encodeKeyTypedInto(dst []byte, dt catalog.DataType, val any) []byte {
	switch dt {
	case catalog.TypeInt64, catalog.TypeInt32, catalog.TypeInt16, catalog.TypeTimestamp:
		switch v := val.(type) {
		case int64:
			return storage.EncodeInt64(dst, v)
		case int:
			return storage.EncodeInt64(dst, int64(v))
		}
	case catalog.TypeString, catalog.TypeJSON, catalog.TypeUUID:
		if s, ok := val.(string); ok {
			return storage.EncodeString(dst, s)
		}
	}
	return storage.EncodeKeyValue(dst, val)
}
