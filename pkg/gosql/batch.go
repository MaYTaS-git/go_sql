package gosql

import (
	"context"
	"fmt"

	"gosql/internal/catalog"
	"gosql/internal/sql/parser"
	"gosql/internal/sql/planner"
	"gosql/internal/storage"
)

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
	txn := storage.NewTxn(s.db.engine, s.db.clock, false)
	isIntPK := s.pkColType == catalog.TypeInt64 || s.pkColType == catalog.TypeInt32 || s.pkColType == catalog.TypeInt16
	var seenInt map[int64]struct{}
	var seenStr map[string]struct{}
	if isIntPK {
		seenInt = make(map[int64]struct{}, len(batchArgs))
	} else {
		seenStr = make(map[string]struct{}, len(batchArgs))
	}

	var vals [32]any
	var slotVals [32]any
	var pkBuf [64]byte
	var plBuf [256]byte
	row := vals[:len(tbl.Columns)]
	var affected int64

	for _, args := range batchArgs {
		clear(row)
		for i, ex := range ins.Values[0] {
			switch e := ex.(type) {
			case *parser.LiteralExpr:
				row[s.insPos[i]] = e.Value
			case *parser.ParamExpr:
				if e.Index < 1 || e.Index > len(args) {
					_ = txn.Rollback()
					return 0, fmt.Errorf("missing parameter $%d", e.Index)
				}
				row[s.insPos[i]] = args[e.Index-1]
			default:
				_ = txn.Rollback()
				return 0, fmt.Errorf("unsupported expression in ExecBatch")
			}
		}
		for i := range tbl.Columns {
			c := &tbl.Columns[i]
			if !c.Nullable && row[i] == nil && !c.IsSerial {
				_ = txn.Rollback()
				return 0, fmt.Errorf("null value violates not-null constraint on %s", c.Name)
			}
			if c.IsSerial && row[i] == nil {
				row[i] = tbl.NextAutoID()
			}
		}
		pk := encodeKeyTypedInto(pkBuf[:0], s.pkColType, row[s.pkColIdx])
		if pk == nil {
			_ = txn.Rollback()
			return 0, fmt.Errorf("failed to encode primary key")
		}
		if isIntPK {
			idVal, ok := asInt64Val(row[s.pkColIdx])
			if !ok {
				_ = txn.Rollback()
				return 0, fmt.Errorf("invalid integer primary key in batch")
			}
			if _, dup := seenInt[idVal]; dup {
				_ = txn.Rollback()
				return 0, fmt.Errorf("%w: relation %q", storage.ErrDuplicateKey, tbl.Name)
			}
			if exists, err := s.db.engine.ExistsRow(tbl.ID, pk, txn.ReadTS); err != nil {
				_ = txn.Rollback()
				return 0, err
			} else if exists {
				_ = txn.Rollback()
				return 0, fmt.Errorf("%w: relation %q", storage.ErrDuplicateKey, tbl.Name)
			}
			seenInt[idVal] = struct{}{}
		} else {
			if _, dup := seenStr[string(pk)]; dup {
				_ = txn.Rollback()
				return 0, fmt.Errorf("%w: relation %q", storage.ErrDuplicateKey, tbl.Name)
			}
			if exists, err := s.db.engine.ExistsRow(tbl.ID, pk, txn.ReadTS); err != nil {
				_ = txn.Rollback()
				return 0, err
			} else if exists {
				_ = txn.Rollback()
				return 0, fmt.Errorf("%w: relation %q", storage.ErrDuplicateKey, tbl.Name)
			}
			seenStr[string(pk)] = struct{}{}
		}
		clear(slotVals[:s.slotCount])
		for i, v := range row {
			sl := tbl.GetSlot(i)
			if sl >= 0 && sl < s.slotCount {
				slotVals[sl] = v
			}
		}
		payload := storage.EncodeRowPayloadInto(plBuf[:0], slotVals[:s.slotCount])
		if err := txn.PutRawRow(tbl.ID, pk, payload); err != nil {
			_ = txn.Rollback()
			return 0, err
		}
		affected++
	}

	if err := txn.Commit(); err != nil {
		return 0, err
	}
	planner.GlobalStats.AdjustRowDelta(tbl.ID, affected)
	return affected, nil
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
