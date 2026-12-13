package pgwire

import (
	"bytes"

	"github.com/cockroachdb/pebble"
	"gosql/internal/catalog"
	"gosql/internal/sql/executor"
	"gosql/internal/sql/parser"
	"gosql/internal/storage"
)

func scanLiveTableRows(tbl *catalog.Table, tx *storage.Txn, engine *storage.Engine) ([]scannedRow, error) {
	return scanMatchingTableRows(tbl, nil, tx, engine)
}

func scanMatchingTableRows(tbl *catalog.Table, where parser.Expression, tx *storage.Txn, engine *storage.Engine) ([]scannedRow, error) {
	prefix := storage.EncodeTablePrefix(tbl.ID)
	upper := storage.EncodeTableUpperBound(tbl.ID)
	iter, err := engine.NewIter(&pebble.IterOptions{LowerBound: prefix, UpperBound: upper})
	if err != nil {
		return nil, err
	}
	defer iter.Close()

	pending := tx.PendingTableRows(tbl.ID)
	var seen map[string]struct{}
	if len(pending) > 0 {
		seen = make(map[string]struct{}, len(pending))
	}
	slotToOut := tbl.GetSlotToOut()
	readTS := tx.ReadTS
	valsBuf := make([]any, len(tbl.Columns))

	var rows []scannedRow
	var lastPK []byte

	appendIfMatch := func(pk, payload []byte) error {
		if err := storage.DecodeRowSlotsInto(payload, slotToOut, valsBuf); err != nil {
			return nil
		}
		if where != nil {
			match, mErr := executor.EvalRow(where, tbl.Columns, valsBuf)
			if mErr != nil {
				return mErr
			}
			b, ok := match.(bool)
			if !ok || !b {
				return nil
			}
		}
		vals := make([]any, len(tbl.Columns))
		copy(vals, valsBuf)
		rows = append(rows, scannedRow{pkBytes: bytes.Clone(pk), vals: vals})
		return nil
	}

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
			if err := appendIfMatch(pkBytes, pend.Payload); err != nil {
				return nil, err
			}
			continue
		}

		val := iter.Value()
		if len(val) == 1 && val[0] == storage.TagTombstone {
			continue
		}
		if err := appendIfMatch(pkBytes, val); err != nil {
			return nil, err
		}
	}

	for pkStr, pend := range pending {
		if _, ok := seen[pkStr]; ok || pend.IsDelete {
			continue
		}
		if err := appendIfMatch(pend.PKBytes, pend.Payload); err != nil {
			return nil, err
		}
	}
	return rows, nil
}
