package gosql

import (
	"gosql/internal/catalog"
	"gosql/internal/sql/parser"
)

func (s *Stmt) refreshMetadata() {
	curEpoch := s.db.cat.Epoch()
	if s.tbl != nil && s.epoch == curEpoch {
		return
	}
	s.epoch = curEpoch
	s.tbl = nil
	s.isPointSel = false
	s.isFastIns = false
	s.isPointDel = false
	s.pointCompiled = false
	s.pointPKLit = nil
	s.pointPKParam = -1

	switch st := s.ast.(type) {
	case *parser.SelectStmt:
		if st.From == "" || st.FromSubquery != nil || len(st.CTEs) > 0 || len(st.Joins) > 0 ||
			len(st.GroupBy) > 0 || st.Having != nil || len(st.OrderBy) > 0 || st.Union != nil ||
			sHasSelectDisqualifiers(st) || st.Where == nil {
			return
		}
		tbl, err := s.db.cat.GetTable("postgres", st.From)
		if err != nil || len(tbl.Columns) > 32 {
			return
		}
		outCols, colIdx, ok := resolveProjInto(tbl, st.Items, nil, nil)
		if !ok {
			return
		}
		s.tbl = tbl
		s.outCols = outCols
		s.colIdx = colIdx
		s.compilePKWhere(tbl, st.Where)
		s.isPointSel = true
	case *parser.DeleteStmt:
		if len(st.Returning) > 0 || st.Where == nil {
			return
		}
		tbl, err := s.db.cat.GetTable("postgres", st.TableName)
		if err != nil || len(tbl.Indexes) > 0 || len(tbl.PrimaryKey) != 1 {
			return
		}
		if s.compilePKWhere(tbl, st.Where) {
			s.tbl = tbl
			s.isPointDel = true
		}
	case *parser.InsertStmt:
		if st.OnConflict != nil || len(st.Returning) > 0 || len(st.Values) != 1 {
			return
		}
		tbl, err := s.db.cat.GetTable("postgres", st.TableName)
		if err != nil || hasNonHNSWIndexes(tbl) || len(tbl.Columns) > 32 || len(tbl.PrimaryKey) != 1 {
			return
		}
		pkIdx := tbl.PKColIndex()
		if pkIdx < 0 {
			return
		}
		posLen := 0
		if len(st.Columns) > 0 {
			if len(st.Columns) != len(st.Values[0]) {
				return
			}
			for _, cname := range st.Columns {
				_, idx, found := tbl.GetColumn(cname)
				if !found {
					return
				}
				s.insPos[posLen] = idx
				posLen++
			}
		} else {
			posLen = len(tbl.Columns)
			if len(st.Values[0]) != posLen {
				return
			}
			for i := 0; i < posLen; i++ {
				s.insPos[i] = i
			}
		}
		s.tbl = tbl
		s.insPosLen = posLen
		s.hasPKCol = true
		s.hasHNSW = hasOnlyHNSWIndex(tbl)
		s.pkColIdx = pkIdx
		s.pkSlot = tbl.GetSlot(pkIdx)
		s.pkColType = tbl.Columns[pkIdx].Type
		s.slotCount = tbl.SlotCount()
		s.compileFastInsert(tbl, st, posLen)
		s.isFastIns = true
	}
}

func (s *Stmt) ensureFresh() (*catalog.Table, []catalog.Column, []int, bool, bool) {
	cur := s.db.cat.Epoch()
	s.mu.RLock()
	if s.tbl != nil && s.epoch == cur {
		tbl, cols, idx, pt, fi := s.tbl, s.outCols, s.colIdx, s.isPointSel, s.isFastIns
		s.mu.RUnlock()
		return tbl, cols, idx, pt, fi
	}
	s.mu.RUnlock()

	s.mu.Lock()
	if s.tbl == nil || s.epoch != cur {
		s.refreshMetadata()
	}
	tbl, cols, idx, pt, fi := s.tbl, s.outCols, s.colIdx, s.isPointSel, s.isFastIns
	s.mu.Unlock()
	return tbl, cols, idx, pt, fi
}

func (s *Stmt) ensureFreshSelect(pkDst []byte, args []any) (*catalog.Table, []catalog.Column, []int, bool, []byte) {
	cur := s.db.cat.Epoch()
	s.mu.RLock()
	if s.tbl != nil && s.epoch == cur {
		tbl, cols, idx, pt := s.tbl, s.outCols, s.colIdx, s.isPointSel
		var pk []byte
		if pt && s.pointCompiled {
			pk = s.resolveCompiledPK(pkDst, args)
		}
		s.mu.RUnlock()
		return tbl, cols, idx, pt, pk
	}
	s.mu.RUnlock()

	s.mu.Lock()
	if s.tbl == nil || s.epoch != cur {
		s.refreshMetadata()
	}
	tbl, cols, idx, pt := s.tbl, s.outCols, s.colIdx, s.isPointSel
	var pk []byte
	if pt && s.pointCompiled {
		pk = s.resolveCompiledPK(pkDst, args)
	}
	s.mu.Unlock()
	return tbl, cols, idx, pt, pk
}

func (s *Stmt) ensureFreshDeletePK(pkDst []byte, args []any) (*catalog.Table, []byte) {
	cur := s.db.cat.Epoch()
	s.mu.RLock()
	if s.tbl != nil && s.epoch == cur {
		var tbl *catalog.Table
		var pk []byte
		if s.isPointDel && s.pointCompiled {
			tbl = s.tbl
			pk = s.resolveCompiledPK(pkDst, args)
		}
		s.mu.RUnlock()
		return tbl, pk
	}
	s.mu.RUnlock()

	s.mu.Lock()
	if s.tbl == nil || s.epoch != cur {
		s.refreshMetadata()
	}
	var tbl *catalog.Table
	var pk []byte
	if s.isPointDel && s.pointCompiled {
		tbl = s.tbl
		pk = s.resolveCompiledPK(pkDst, args)
	}
	s.mu.Unlock()
	return tbl, pk
}
