package executor

import (
	"bytes"

	"github.com/cockroachdb/pebble"
	"gosql/internal/catalog"
	"gosql/internal/storage"
)

// IndexScanExecutor performs an index lookup using a secondary index prefix.
type IndexScanExecutor struct {
	table     *catalog.Table
	index     catalog.Index
	txn       *storage.Txn
	engine    *storage.Engine
	keyBytes  []byte
	slotToOut []int
	iter      *pebble.Iterator
	chunk     *BatchChunk
	exhausted bool
	seenPK    map[string]struct{}
}

// NewIndexScanExecutor creates a secondary index lookup operator for an equality predicate.
func NewIndexScanExecutor(table *catalog.Table, idx catalog.Index, txn *storage.Txn, engine *storage.Engine, valBytes []byte) *IndexScanExecutor {
	slots := table.SlotCount()
	slotToOut := make([]int, slots)
	for i := range slotToOut {
		slotToOut[i] = -1
	}
	for outIdx := range table.Columns {
		sl := table.GetSlot(outIdx)
		if sl >= 0 && sl < len(slotToOut) {
			slotToOut[sl] = outIdx
		}
	}
	return &IndexScanExecutor{
		table:     table,
		index:     idx,
		txn:       txn,
		engine:    engine,
		keyBytes:  valBytes,
		slotToOut: slotToOut,
	}
}

func (ix *IndexScanExecutor) Init() error {
	prefix := storage.EncodeIndexPrefix(ix.table.ID, ix.index.ID, ix.keyBytes)
	iter, err := ix.engine.NewIter(&pebble.IterOptions{
		LowerBound: prefix,
		UpperBound: storage.PrefixUpperBound(prefix),
	})
	if err != nil {
		return err
	}
	ix.iter = iter
	ix.iter.First()
	ix.exhausted = false
	ix.seenPK = make(map[string]struct{})
	return nil
}

func (ix *IndexScanExecutor) Schema() []catalog.Column {
	return ix.table.Columns
}

func (ix *IndexScanExecutor) Next() (*BatchChunk, error) {
	if ix.exhausted || ix.iter == nil || !ix.iter.Valid() {
		return nil, nil
	}
	if ix.chunk == nil {
		ix.chunk = AllocChunk(ix.table.Columns)
	} else {
		ix.chunk.Reset()
	}

	for ix.iter.Valid() && ix.chunk.Length < ix.chunk.Capacity {
		key := ix.iter.Key()
		pkBytes, err := storage.ExtractPKFromIndexKey(key)
		if err != nil {
			ix.iter.Next()
			continue
		}
		if _, dup := ix.seenPK[string(pkBytes)]; dup {
			ix.iter.Next()
			continue
		}
		ts, err := storage.ExtractTimestampFromKey(key)
		if err != nil || !storage.IsVisible(ts, ix.txn.ReadTS) {
			ix.iter.Next()
			continue
		}
		ix.seenPK[string(pkBytes)] = struct{}{}
		val := ix.iter.Value()
		if len(val) == 1 && val[0] == storage.TagTombstone {
			ix.iter.Next()
			continue
		}

		// Verify live row still exists at ReadTS and read full row payload
		raw, found, err := ix.txn.GetRawRow(ix.table.ID, pkBytes)
		if err == nil && found {
			decodePayloadDirect(raw, ix.slotToOut, ix.chunk)
		}
		ix.iter.Next()
	}

	if ix.chunk.Length == 0 {
		ix.exhausted = true
		return nil, nil
	}
	_ = bytes.Equal
	return ix.chunk, nil
}

func (ix *IndexScanExecutor) Close() error {
	var err error
	if ix.iter != nil {
		err = ix.iter.Close()
		ix.iter = nil
	}
	if ix.chunk != nil {
		FreeChunk(ix.chunk)
		ix.chunk = nil
	}
	return err
}
