package executor

import (
	"bytes"

	"github.com/cockroachdb/pebble"
	"gosql/internal/catalog"
	"gosql/internal/storage"
)

// ScanExecutor performs a vectorized sequential scan over a table.
type ScanExecutor struct {
	table     *catalog.Table
	txn       *storage.Txn
	engine    *storage.Engine
	iter      *pebble.Iterator
	schema    []catalog.Column
	chunk     *BatchChunk
	exhausted bool
	lastPK    []byte
	rowBuf    []any
}

// NewScanExecutor creates a new vectorized table scanner.
func NewScanExecutor(table *catalog.Table, txn *storage.Txn, engine *storage.Engine) *ScanExecutor {
	return &ScanExecutor{
		table:  table,
		txn:    txn,
		engine: engine,
		schema: table.Columns,
		rowBuf: make([]any, len(table.Columns)),
	}
}

func (s *ScanExecutor) Init() error {
	prefix := storage.EncodeTablePrefix(s.table.ID)
	upper := append(bytes.Clone(prefix), 0xFF)

	opts := &pebble.IterOptions{
		LowerBound: prefix,
		UpperBound: upper,
	}

	iter, err := s.engine.NewIter(opts)
	if err != nil {
		return err
	}
	s.iter = iter
	s.iter.First()
	s.exhausted = false
	s.lastPK = nil
	return nil
}

func (s *ScanExecutor) Schema() []catalog.Column {
	return s.schema
}

func (s *ScanExecutor) Next() (*BatchChunk, error) {
	if s.exhausted || s.iter == nil || !s.iter.Valid() {
		return nil, nil
	}

	if s.chunk == nil {
		s.chunk = AllocChunk(s.schema)
	} else {
		s.chunk.Reset()
	}

	for s.iter.Valid() && s.chunk.Length < s.chunk.Capacity {
		key := s.iter.Key()
		if len(key) < 6+8 { // 't' + tableID(4) + 0(1) + pk + ts(8)
			s.iter.Next()
			continue
		}

		pk := key[6 : len(key)-8]
		// Skip older versions of the same PK already processed
		if s.lastPK != nil && bytes.Equal(s.lastPK, pk) {
			s.iter.Next()
			continue
		}

		ts, err := storage.ExtractTimestampFromKey(key)
		if err != nil {
			s.iter.Next()
			continue
		}

		if storage.IsVisible(ts, s.txn.ReadTS) {
			val := s.iter.Value()
			s.lastPK = bytes.Clone(pk)

			if !(len(val) == 1 && val[0] == storage.TagTombstone) {
				if err := storage.DecodeRowPayloadInto(val, s.rowBuf); err == nil {
					s.chunk.AppendRow(s.rowBuf)
				}
			}
		}

		s.iter.Next()
	}

	if s.chunk.Length == 0 {
		s.exhausted = true
		return nil, nil
	}

	return s.chunk, nil
}

func (s *ScanExecutor) Close() error {
	if s.iter != nil {
		err := s.iter.Close()
		s.iter = nil
		return err
	}
	if s.chunk != nil {
		FreeChunk(s.chunk)
		s.chunk = nil
	}
	return nil
}
