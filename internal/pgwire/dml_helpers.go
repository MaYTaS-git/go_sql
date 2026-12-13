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
	var deletedPKs map[string]struct{}
	if tx != nil {
		var pendConflict []byte
		pendConflict, deletedPKs = tx.LookupPendingIndex(tbl.ID, idx.ID, idxBytes, myPK)
		if pendConflict != nil {
			return true, pendConflict, nil
		}
	}
	var pfxStack [96]byte
	var upStack [96]byte
	prefix := storage.EncodeIndexPrefixInto(pfxStack[:0], tbl.ID, idx.ID, idxBytes)
	upper := storage.PrefixUpperBoundInto(upStack[:0], prefix)
	iter, err := engine.NewIter(&pebble.IterOptions{LowerBound: prefix, UpperBound: upper})
	if err != nil {
		return false, nil, err
	}
	defer iter.Close()

	var seenPK map[string]struct{}
	var lastPK []byte
	for iter.First(); iter.Valid(); iter.Next() {
		key := iter.Key()
		pk, err := storage.ExtractPKFromIndexKey(key)
		if err != nil {
			continue
		}
		if len(lastPK) > 0 && bytes.Equal(lastPK, pk) {
			continue
		}
		if seenPK != nil {
			if _, dup := seenPK[string(pk)]; dup {
				continue
			}
		}
		ts, err := storage.ExtractTimestampFromKey(key)
		if err != nil || !storage.IsVisible(ts, tx.ReadTS) {
			continue
		}
		if len(lastPK) > 0 {
			if seenPK == nil {
				seenPK = make(map[string]struct{}, 4)
				seenPK[string(lastPK)] = struct{}{}
			}
			seenPK[string(pk)] = struct{}{}
		}
		lastPK = append(lastPK[:0], pk...)
		if bytes.Equal(pk, myPK) {
			continue
		}
		if len(deletedPKs) > 0 {
			if _, isDel := deletedPKs[string(pk)]; isDel {
				continue
			}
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
