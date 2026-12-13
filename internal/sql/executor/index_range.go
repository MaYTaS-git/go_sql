package executor

import (
	"github.com/cockroachdb/pebble"
	"gosql/internal/catalog"
	"gosql/internal/storage"
)

// IndexKeyRange defines a [Lower, Upper) byte seek span in secondary index keyspace.
type IndexKeyRange struct {
	Lower []byte
	Upper []byte
}

// IndexRangeScanExecutor performs equality, prefix, range, BETWEEN, IN, and covering index-only scans.
type IndexRangeScanExecutor struct {
	table      *catalog.Table
	index      catalog.Index
	txn        *storage.Txn
	engine     *storage.Engine
	ranges     []IndexKeyRange
	rangePos   int
	slotToOut  []int
	needed     []bool
	indexOnly  bool
	iter       *pebble.Iterator
	chunk      *BatchChunk
	exhausted  bool
	seenEntries map[string]struct{}
	idxColPos  []int
	idxKinds   []int
	pkColPos   []int
	pkKinds    []int
}

// NewIndexRangeScanExecutor creates a secondary index range/prefix/IN scan operator.
func NewIndexRangeScanExecutor(table *catalog.Table, idx catalog.Index, txn *storage.Txn, engine *storage.Engine, ranges []IndexKeyRange) *IndexRangeScanExecutor {
	return &IndexRangeScanExecutor{
		table:     table,
		index:     idx,
		txn:       txn,
		engine:    engine,
		ranges:    ranges,
		slotToOut: table.GetSlotToOut(),
	}
}

// SetNeededCols configures projection pushdown and enables covering index-only scans when possible.
func (ix *IndexRangeScanExecutor) SetNeededCols(needed []bool) {
	if len(needed) != len(ix.table.Columns) {
		return
	}
	ix.needed = needed
	if ix.txn != nil && ix.txn.HasPendingWrites() {
		return
	}

	idxColPos := make([]int, 0, len(ix.index.ColumnIDs))
	idxKinds := make([]int, 0, len(ix.index.ColumnIDs))
	inIdx := make([]bool, len(ix.table.Columns))
	for _, cid := range ix.index.ColumnIDs {
		pos, kind, ok := findKeySegmentCol(ix.table, cid)
		if !ok {
			return
		}
		idxColPos = append(idxColPos, pos)
		idxKinds = append(idxKinds, kind)
		inIdx[pos] = true
	}

	pkColPos := make([]int, 0, len(ix.table.PrimaryKey))
	pkKinds := make([]int, 0, len(ix.table.PrimaryKey))
	inPK := make([]bool, len(ix.table.Columns))
	for _, pid := range ix.table.PrimaryKey {
		pos, kind, ok := findKeySegmentCol(ix.table, pid)
		if !ok {
			return
		}
		pkColPos = append(pkColPos, pos)
		pkKinds = append(pkKinds, kind)
		inPK[pos] = true
	}

	if len(ix.table.PrimaryKey) == 0 {
		return
	}
	for ci, need := range needed {
		if need && !inIdx[ci] && !inPK[ci] {
			return
		}
	}
	ix.idxColPos = idxColPos
	ix.idxKinds = idxKinds
	ix.pkColPos = pkColPos
	ix.pkKinds = pkKinds
	ix.indexOnly = true
}

func (ix *IndexRangeScanExecutor) Init() error {
	ix.rangePos = 0
	ix.exhausted = len(ix.ranges) == 0
	ix.seenEntries = make(map[string]struct{}, 64)
	if !ix.exhausted {
		return ix.openCurrentRange()
	}
	return nil
}

func (ix *IndexRangeScanExecutor) openCurrentRange() error {
	if ix.iter != nil {
		_ = ix.iter.Close()
		ix.iter = nil
	}
	for ix.rangePos < len(ix.ranges) {
		r := ix.ranges[ix.rangePos]
		iter, err := ix.engine.NewIter(&pebble.IterOptions{
			LowerBound: r.Lower,
			UpperBound: r.Upper,
		})
		if err != nil {
			return err
		}
		iter.First()
		if iter.Valid() {
			ix.iter = iter
			return nil
		}
		_ = iter.Close()
		ix.rangePos++
	}
	ix.exhausted = true
	return nil
}

func (ix *IndexRangeScanExecutor) Index() catalog.Index    { return ix.index }
func (ix *IndexRangeScanExecutor) Ranges() []IndexKeyRange { return ix.ranges }

func (ix *IndexRangeScanExecutor) Schema() []catalog.Column {
	return ix.table.Columns
}

func (ix *IndexRangeScanExecutor) Next() (*BatchChunk, error) {
	if ix.exhausted {
		return nil, nil
	}
	if ix.chunk == nil {
		ix.chunk = AllocChunk(ix.table.Columns)
	} else {
		ix.chunk.Reset()
	}

	readTS := ix.txn.ReadTS
	for !ix.exhausted && ix.chunk.Length < ix.chunk.Capacity {
		if ix.iter == nil || !ix.iter.Valid() {
			ix.rangePos++
			if err := ix.openCurrentRange(); err != nil {
				return nil, err
			}
			continue
		}
		key := ix.iter.Key()
		if len(key) < 19 {
			ix.iter.Next()
			continue
		}
		entryKey := string(key[:len(key)-8])
		if _, dup := ix.seenEntries[entryKey]; dup {
			ix.iter.Next()
			continue
		}
		ts, err := storage.ExtractTimestampFromKey(key)
		if err != nil || !storage.IsVisible(ts, readTS) {
			ix.iter.Next()
			continue
		}
		ix.seenEntries[entryKey] = struct{}{}
		val := ix.iter.Value()
		if len(val) == 1 && val[0] == storage.TagTombstone {
			ix.iter.Next()
			continue
		}

		pkBytes, err := storage.ExtractPKFromIndexKey(key)
		if err != nil {
			ix.iter.Next()
			continue
		}

		if ix.indexOnly {
			if ok := ix.decodeCoveringKey(key, pkBytes); ok {
				ix.iter.Next()
				continue
			}
		}

		raw, found, err := ix.txn.GetRawRow(ix.table.ID, pkBytes)
		if err == nil && found {
			decodePayloadDirect(raw, ix.slotToOut, ix.chunk)
		}
		ix.iter.Next()
	}

	if ix.chunk.Length == 0 {
		return nil, nil
	}
	return ix.chunk, nil
}

func (ix *IndexRangeScanExecutor) Close() error {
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
