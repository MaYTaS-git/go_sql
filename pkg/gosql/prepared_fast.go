package gosql

import (
	"encoding/binary"
	"strings"

	"gosql/internal/catalog"
	"gosql/internal/sql/executor"
	"gosql/internal/sql/parser"
	"gosql/internal/sql/planner"
	"gosql/internal/storage"
)

func (s *Stmt) compilePKWhere(tbl *catalog.Table, where parser.Expression) bool {
	if tbl == nil || where == nil || len(tbl.PrimaryKey) != 1 {
		return false
	}
	pkIdx := tbl.PKColIndex()
	if pkIdx < 0 {
		return false
	}
	binOp, ok := where.(*parser.BinaryOpExpr)
	if !ok || (binOp.Op != "=" && binOp.Op != "==") {
		return false
	}
	var cr *parser.ColumnRefExpr
	var valEx parser.Expression
	if c, ok := binOp.Left.(*parser.ColumnRefExpr); ok {
		cr, valEx = c, binOp.Right
	} else if c, ok := binOp.Right.(*parser.ColumnRefExpr); ok {
		cr, valEx = c, binOp.Left
	} else {
		return false
	}
	pkCol := &tbl.Columns[pkIdx]
	if !strings.EqualFold(cr.Name, pkCol.Name) {
		return false
	}
	s.pkColIdx = pkIdx
	s.pkColType = pkCol.Type
	switch e := valEx.(type) {
	case *parser.ParamExpr:
		if e.Index >= 1 {
			s.pointPKParam = e.Index - 1
			s.pointCompiled = true
			return true
		}
	case *parser.LiteralExpr:
		if b := encodeKeyTypedInto(nil, pkCol.Type, e.Value); len(b) > 0 {
			s.pointPKLit = b
			s.pointPKParam = -1
			s.pointCompiled = true
			return true
		}
	}
	return false
}

func (s *Stmt) resolveCompiledPK(dst []byte, args []any) []byte {
	if s.pointPKParam >= 0 {
		if s.pointPKParam >= len(args) {
			return nil
		}
		return encodeKeyTypedInto(dst, s.pkColType, args[s.pointPKParam])
	}
	return s.pointPKLit
}

func (s *Stmt) compileFastInsert(tbl *catalog.Table, ins *parser.InsertStmt, posLen int) {
	s.fastCompile = false
	clear(s.slotMode[:])
	clear(s.slotLit[:])
	for i := range s.argParam {
		s.argParam[i] = -1
	}
	if s.pkSlot < 0 || s.pkSlot >= s.slotCount || s.slotCount > 32 {
		return
	}
	for i := range tbl.Columns {
		sl := tbl.GetSlot(i)
		if sl >= 0 && sl < s.slotCount {
			s.slotNullable[sl] = tbl.Columns[i].Nullable
			s.slotSerial[sl] = tbl.Columns[i].IsSerial
		}
	}
	for i := 0; i < posLen; i++ {
		sl := tbl.GetSlot(s.insPos[i])
		if sl < 0 || sl >= s.slotCount {
			return
		}
		switch e := ins.Values[0][i].(type) {
		case *parser.LiteralExpr:
			s.slotMode[sl] = 1
			s.slotLit[sl] = e.Value
		case *parser.ParamExpr:
			if e.Index < 1 || e.Index > 32 {
				return
			}
			s.slotMode[sl] = 2
			s.slotParam[sl] = e.Index - 1
			s.argParam[i] = e.Index - 1
		default:
			return
		}
	}
	for i := range tbl.Columns {
		sl := tbl.GetSlot(i)
		if sl >= 0 && sl < s.slotCount && s.slotMode[sl] == 0 {
			c := &tbl.Columns[i]
			if c.IsSerial {
				s.slotMode[sl] = 3
			} else if !c.Nullable {
				return
			}
		}
	}
	s.fastCompile = true
}

func (s *Stmt) execFastInsertLocked(tbl *catalog.Table, args []any) (int64, bool, error) {
	if s.fastCompile && !s.hasHNSW {
		return s.execFastCompiledSingleLocked(tbl, args)
	}
	ins := s.ast.(*parser.InsertStmt)
	var vals [32]any
	row := vals[:len(tbl.Columns)]
	for i, ex := range ins.Values[0] {
		switch e := ex.(type) {
		case *parser.LiteralExpr:
			row[s.insPos[i]] = e.Value
		case *parser.ParamExpr:
			if e.Index < 1 || e.Index > len(args) {
				return 0, false, nil
			}
			row[s.insPos[i]] = args[e.Index-1]
		default:
			return 0, false, nil
		}
	}
	for i := range tbl.Columns {
		c := &tbl.Columns[i]
		if !c.Nullable && row[i] == nil && !c.IsSerial {
			return 0, false, nil
		}
		if c.IsSerial {
			if row[i] == nil {
				row[i] = tbl.NextAutoID()
			} else if iv, ok := asInt64Val(row[i]); ok {
				tbl.EnsureAutoIDAtLeast(iv)
			}
		}
	}
	var pkBuf [64]byte
	pk := encodeKeyTypedInto(pkBuf[:0], s.pkColType, row[s.pkColIdx])
	if pk == nil {
		return 0, false, nil
	}
	var slotVals [32]any
	for i, v := range row {
		sl := tbl.GetSlot(i)
		if sl >= 0 && sl < s.slotCount {
			slotVals[sl] = v
		}
	}
	var plBuf [256]byte
	payload := storage.EncodeRowPayloadInto(plBuf[:0], slotVals[:s.slotCount])
	prevSeq, newSeq, commitTS, err := s.db.engine.PutCommittedRowIfAbsentVer(tbl.ID, pk, payload, s.db.clock)
	if err != nil {
		return 0, true, err
	}
	executor.GlobalColumnCache.AppendRawRow(s.db.engine.ID(), tbl, prevSeq, newSeq, commitTS, payload)
	if s.hasHNSW {
		executor.GlobalHNSW.UpsertRow(s.db.engine, tbl.ID, pk, row)
	}
	planner.GlobalStats.AdjustRowDelta(tbl.ID, 1)
	return 1, true, nil
}

func (s *Stmt) execFastCompiledSingleLocked(tbl *catalog.Table, args []any) (int64, bool, error) {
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
			return 0, false, nil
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
	default:
		return 0, false, nil
	}
	if pkVal == nil && !s.slotNullable[s.pkSlot] {
		return 0, false, nil
	}
	var pkBuf [64]byte
	pk := encodeKeyTypedInto(pkBuf[:0], s.pkColType, pkVal)
	if pk == nil {
		return 0, false, nil
	}
	var plBuf [256]byte
	pl := binary.BigEndian.AppendUint16(plBuf[:0], uint16(s.slotCount))
	for sl := 0; sl < s.slotCount; sl++ {
		if sl == s.pkSlot {
			pl = storage.AppendEncodedValue(pl, pkVal)
			continue
		}
		switch s.slotMode[sl] {
		case 0:
			pl = append(pl, storage.TagNull)
		case 1:
			pl = storage.AppendEncodedValue(pl, s.slotLit[sl])
		case 2:
			p := s.slotParam[sl]
			if p >= len(args) {
				return 0, false, nil
			}
			v := args[p]
			if v == nil && !s.slotNullable[sl] {
				if s.slotSerial[sl] {
					v = tbl.NextAutoID()
				} else {
					return 0, false, nil
				}
			}
			pl = storage.AppendEncodedValue(pl, v)
		case 3:
			pl = storage.AppendEncodedValue(pl, tbl.NextAutoID())
		}
	}
	prevSeq, newSeq, commitTS, err := s.db.engine.PutCommittedRowIfAbsentVer(tbl.ID, pk, pl, s.db.clock)
	if err != nil {
		return 0, true, err
	}
	executor.GlobalColumnCache.AppendRawRow(s.db.engine.ID(), tbl, prevSeq, newSeq, commitTS, pl)
	planner.GlobalStats.AdjustRowDelta(tbl.ID, 1)
	return 1, true, nil
}
