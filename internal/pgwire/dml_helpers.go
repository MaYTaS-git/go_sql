package pgwire

import (
	"bytes"
	"fmt"
	"strconv"
	"strings"
	"time"

	"github.com/cockroachdb/pebble"
	"gosql/internal/catalog"
	"gosql/internal/sql/executor"
	"gosql/internal/storage"
)

type scannedRow struct {
	pkBytes []byte
	vals    []any
}

func scanLiveTableRows(tbl *catalog.Table, tx *storage.Txn, engine *storage.Engine) ([]scannedRow, error) {
	prefix := storage.EncodeTablePrefix(tbl.ID)
	upper := storage.EncodeTableUpperBound(tbl.ID)
	iter, err := engine.NewIter(&pebble.IterOptions{LowerBound: prefix, UpperBound: upper})
	if err != nil {
		return nil, err
	}
	defer iter.Close()

	pending := tx.PendingTableRows(tbl.ID)
	seen := make(map[string]struct{}, len(pending))
	slotToOut := tbl.GetSlotToOut()
	readTS := tx.ReadTS

	var rows []scannedRow
	var lastPK []byte

	for iter.First(); iter.Valid(); iter.Next() {
		key := iter.Key()
		if len(key) < 14 {
			continue
		}
		pkBytes := key[6 : len(key)-8]
		if len(lastPK) > 0 && bytes.Equal(pkBytes, lastPK) {
			continue
		}
		ts, err := storage.ExtractTimestampFromKey(key)
		if err != nil || !storage.IsVisible(ts, readTS) {
			continue
		}
		lastPK = append(lastPK[:0], pkBytes...)

		if pend, ok := pending[string(pkBytes)]; ok {
			seen[string(pkBytes)] = struct{}{}
			if pend.IsDelete {
				continue
			}
			vals := make([]any, len(tbl.Columns))
			if err := storage.DecodeRowSlotsInto(pend.Payload, slotToOut, vals); err == nil {
				rows = append(rows, scannedRow{pkBytes: bytes.Clone(pkBytes), vals: vals})
			}
			continue
		}

		val := iter.Value()
		if len(val) == 1 && val[0] == storage.TagTombstone {
			continue
		}
		vals := make([]any, len(tbl.Columns))
		if err := storage.DecodeRowSlotsInto(val, slotToOut, vals); err == nil {
			rows = append(rows, scannedRow{pkBytes: bytes.Clone(pkBytes), vals: vals})
		}
	}

	for pkStr, pend := range pending {
		if _, ok := seen[pkStr]; ok || pend.IsDelete {
			continue
		}
		vals := make([]any, len(tbl.Columns))
		if err := storage.DecodeRowSlotsInto(pend.Payload, slotToOut, vals); err == nil {
			rows = append(rows, scannedRow{pkBytes: bytes.Clone(pend.PKBytes), vals: vals})
		}
	}
	return rows, nil
}

func encodeRowBySlots(tbl *catalog.Table, vals []any) []byte {
	return encodeRowBySlotsInto(make([]byte, 0, tbl.SlotCount()*10+2), tbl, vals)
}

func encodeRowBySlotsInto(dst []byte, tbl *catalog.Table, vals []any) []byte {
	slots := tbl.SlotCount()
	var stack [32]any
	var slotVals []any
	if slots <= len(stack) {
		slotVals = stack[:slots]
	} else {
		slotVals = make([]any, slots)
	}
	for i, v := range vals {
		sl := tbl.GetSlot(i)
		if sl >= 0 && sl < len(slotVals) {
			slotVals[sl] = v
		}
	}
	return storage.EncodeRowPayloadInto(dst[:0], slotVals)
}

func encodePKForRow(tbl *catalog.Table, vals []any) []byte {
	return encodePKForRowInto(nil, tbl, vals)
}

func encodePKForRowInto(dst []byte, tbl *catalog.Table, vals []any) []byte {
	if len(tbl.PrimaryKey) == 0 {
		return storage.EncodeInt64(dst[:0], tbl.NextAutoID())
	}
	buf := dst[:0]
	for _, pkID := range tbl.PrimaryKey {
		for i, c := range tbl.Columns {
			if c.ID == pkID {
				buf = storage.EncodeKeyValue(buf, vals[i])
				break
			}
		}
	}
	return buf
}

func encodeIndexBytes(tbl *catalog.Table, idx catalog.Index, vals []any) ([]byte, bool) {
	if idx.Method == "hnsw" {
		return nil, false
	}
	var buf []byte
	for _, colID := range idx.ColumnIDs {
		found := false
		for i, c := range tbl.Columns {
			if c.ID == colID {
				if vals[i] == nil {
					return nil, false
				}
				buf = storage.EncodeKeyValue(buf, vals[i])
				found = true
				break
			}
		}
		if !found {
			return nil, false
		}
	}
	return buf, true
}

func checkUniqueIndexConflict(tbl *catalog.Table, idx catalog.Index, idxBytes, myPK []byte, tx *storage.Txn, engine *storage.Engine) (bool, []byte, error) {
	if !idx.IsUnique || len(idxBytes) == 0 {
		return false, nil, nil
	}
	if pendRows := tx.PendingTableRows(tbl.ID); len(pendRows) > 0 {
		slotToOut := tbl.GetSlotToOut()
		vals := make([]any, len(tbl.Columns))
		for _, pend := range pendRows {
			if pend.IsDelete || bytes.Equal(pend.PKBytes, myPK) {
				continue
			}
			if err := storage.DecodeRowSlotsInto(pend.Payload, slotToOut, vals); err == nil {
				if candB, ok := encodeIndexBytes(tbl, idx, vals); ok && bytes.Equal(candB, idxBytes) {
					return true, bytes.Clone(pend.PKBytes), nil
				}
			}
		}
	}
	prefix := storage.EncodeIndexPrefix(tbl.ID, idx.ID, idxBytes)
	upper := storage.PrefixUpperBound(prefix)
	iter, err := engine.NewIter(&pebble.IterOptions{LowerBound: prefix, UpperBound: upper})
	if err != nil {
		return false, nil, err
	}
	defer iter.Close()

	seenPK := make(map[string]struct{})
	for iter.First(); iter.Valid(); iter.Next() {
		key := iter.Key()
		pk, err := storage.ExtractPKFromIndexKey(key)
		if err != nil {
			continue
		}
		if _, dup := seenPK[string(pk)]; dup {
			continue
		}
		ts, err := storage.ExtractTimestampFromKey(key)
		if err != nil || !storage.IsVisible(ts, tx.ReadTS) {
			continue
		}
		seenPK[string(pk)] = struct{}{}
		if bytes.Equal(pk, myPK) {
			continue
		}
		val := iter.Value()
		if len(val) == 1 && val[0] == storage.TagTombstone {
			continue
		}
		if _, alive, _ := tx.GetRawRow(tbl.ID, pk); alive {
			return true, bytes.Clone(pk), nil
		}
	}
	return false, nil, nil
}

func coerceValueForColumn(val any, dt catalog.DataType) any {
	if val == nil {
		return nil
	}
	switch dt {
	case catalog.TypeInt16, catalog.TypeInt32, catalog.TypeInt64:
		switch v := val.(type) {
		case int64:
			return v
		case int:
			return int64(v)
		case int32:
			return int64(v)
		case float64:
			return int64(v)
		case string:
			if n, err := strconv.ParseInt(v, 10, 64); err == nil {
				return n
			}
		}
	case catalog.TypeFloat32, catalog.TypeFloat64:
		switch v := val.(type) {
		case float64:
			return v
		case float32:
			return float64(v)
		case int64:
			return float64(v)
		case int:
			return float64(v)
		case string:
			if f, err := strconv.ParseFloat(v, 64); err == nil {
				return f
			}
		}
	case catalog.TypeBool:
		if s, ok := val.(string); ok {
			low := strings.ToLower(s)
			return low == "t" || low == "true" || low == "1"
		}
	case catalog.TypeString, catalog.TypeJSON, catalog.TypeUUID, catalog.TypeNumeric, catalog.TypeTimestamp:
		switch v := val.(type) {
		case string:
			return v
		case []byte:
			return string(v)
		default:
			return fmt.Sprintf("%v", v)
		}
	case catalog.TypeVector:
		if vec, err := executor.ToVector(val); err == nil {
			return vec
		}
	}
	return val
}

func resolveInsertColVal(tbl *catalog.Table, col *catalog.Column, specified bool, val any) any {
	if (!specified || val == nil) && col.IsSerial {
		if val == nil {
			val = tbl.NextAutoID()
		}
	} else if !specified && col.DefaultValue != nil {
		val = resolveDefaultRuntime(col.DefaultValue)
	}
	coerced := coerceValueForColumn(val, col.Type)
	if col.IsSerial && specified && val != nil {
		if iv, ok := coerced.(int64); ok {
			tbl.EnsureAutoIDAtLeast(iv)
		}
	}
	return coerced
}

func resolveDefaultRuntime(def any) any {
	if s, ok := def.(string); ok && s == "__FUNC_NOW__" {
		return time.Now().UTC().Format(time.RFC3339Nano)
	}
	return def
}
