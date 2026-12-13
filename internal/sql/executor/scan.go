package executor

import (
	"bytes"

	"github.com/cockroachdb/pebble"
	"gosql/internal/catalog"
	"gosql/internal/storage"
)

// ScanExecutor performs a vectorized sequential scan over a table with direct columnar decoding.
type ScanExecutor struct {
	table       *catalog.Table
	txn         *storage.Txn
	engine      *storage.Engine
	iter        *pebble.Iterator
	ranges      []IndexKeyRange
	rangePos    int
	reverse     bool
	schema      []catalog.Column
	slotToOut   []int
	slotNeeded  []bool
	decodeNone  bool
	chunk       *BatchChunk
	exhausted   bool
	lastPK      []byte
	revPK       []byte
	revVal      []byte
	revHasVis   bool
	revTomb     bool
	pending     map[string]storage.PendingRow
	pendingIns  []storage.PendingRow
	pendingPos  int
	seenPending map[string]struct{}
}

// NewScanExecutor creates a new vectorized table scanner.
func NewScanExecutor(table *catalog.Table, txn *storage.Txn, engine *storage.Engine) *ScanExecutor {
	return &ScanExecutor{
		table:     table,
		txn:       txn,
		engine:    engine,
		schema:    table.Columns,
		slotToOut: table.GetSlotToOut(),
	}
}

// SetNeededCols configures projection pushdown so unreferenced column slots are skipped during decode.
func (s *ScanExecutor) SetNeededCols(needed []bool) {
	if len(needed) != len(s.table.Columns) {
		return
	}
	slotMask := make([]bool, s.table.SlotCount())
	anyNeeded := false
	for colIdx, need := range needed {
		if need {
			anyNeeded = true
			sl := s.table.GetSlot(colIdx)
			if sl >= 0 && sl < len(slotMask) {
				slotMask[sl] = true
			}
		}
	}
	s.slotNeeded = slotMask
	s.decodeNone = !anyNeeded
}

func (s *ScanExecutor) Init() error {
	if s.iter != nil {
		_ = s.iter.Close()
		s.iter = nil
	}
	s.exhausted = false
	s.lastPK = s.lastPK[:0]
	s.revPK = s.revPK[:0]
	s.revVal = s.revVal[:0]
	s.revHasVis, s.revTomb = false, false
	s.pending = nil
	s.pendingIns = nil
	s.pendingPos = 0
	s.seenPending = nil

	if s.txn != nil && s.txn.HasPendingWrites() {
		s.pending = s.txn.PendingTableRows(s.table.ID)
		if len(s.pending) > 0 {
			s.seenPending = make(map[string]struct{}, len(s.pending))
		}
	}

	if len(s.ranges) > 0 {
		if s.reverse {
			s.rangePos = len(s.ranges) - 1
		} else {
			s.rangePos = 0
		}
		return s.openNextRange()
	}

	prefix := storage.EncodeTablePrefix(s.table.ID)
	upper := storage.EncodeTableUpperBound(s.table.ID)
	iter, err := s.engine.NewIter(&pebble.IterOptions{
		LowerBound: prefix,
		UpperBound: upper,
	})
	if err != nil {
		return err
	}
	s.iter = iter
	if s.reverse {
		s.iter.Last()
	} else {
		s.iter.First()
	}
	return nil
}

func (s *ScanExecutor) Schema() []catalog.Column {
	return s.schema
}

func (s *ScanExecutor) Next() (*BatchChunk, error) {
	if s.exhausted {
		return nil, nil
	}
	if s.chunk == nil {
		s.chunk = AllocChunk(s.schema)
	} else {
		s.chunk.Reset()
	}

	readTS := s.txn.ReadTS
	if s.reverse {
		if err := s.nextReverse(readTS); err != nil {
			return nil, err
		}
		if s.chunk.Length == 0 {
			s.exhausted = true
			return nil, nil
		}
		return s.chunk, nil
	}

	for s.chunk.Length < s.chunk.Capacity {
		if s.iter == nil || !s.iter.Valid() {
			if len(s.ranges) > 0 && s.rangePos+1 < len(s.ranges) {
				s.rangePos++
				if err := s.openNextRange(); err != nil {
					return nil, err
				}
				if s.iter != nil && s.iter.Valid() {
					continue
				}
			}
			break
		}
		key := s.iter.Key()
		if len(key) < 14 {
			s.iter.Next()
			continue
		}
		pk := key[6 : len(key)-8]
		if len(s.lastPK) > 0 && bytes.Equal(s.lastPK, pk) {
			s.iter.Next()
			continue
		}

		if s.pending != nil {
			if pend, ok := s.pending[string(pk)]; ok {
				s.lastPK = append(s.lastPK[:0], pk...)
				s.seenPending[string(pk)] = struct{}{}
				if !pend.IsDelete {
					decodePayloadMasked(pend.Payload, s.slotToOut, s.slotNeeded, s.decodeNone, s.chunk)
				}
				s.iter.Next()
				continue
			}
		}

		ts, err := storage.ExtractTimestampFromKey(key)
		if err != nil {
			s.iter.Next()
			continue
		}
		if storage.IsVisible(ts, readTS) {
			val := s.iter.Value()
			s.lastPK = append(s.lastPK[:0], pk...)
			if !(len(val) == 1 && val[0] == storage.TagTombstone) {
				decodePayloadMasked(val, s.slotToOut, s.slotNeeded, s.decodeNone, s.chunk)
			}
		}
		s.iter.Next()
	}

	// Emit uncommitted inserts from active transaction not yet present in Pebble
	if s.iter == nil || !s.iter.Valid() {
		s.collectPendingInserts()
		for s.pendingPos < len(s.pendingIns) && s.chunk.Length < s.chunk.Capacity {
			decodePayloadMasked(s.pendingIns[s.pendingPos].Payload, s.slotToOut, s.slotNeeded, s.decodeNone, s.chunk)
			s.pendingPos++
		}
	}

	if s.chunk.Length == 0 {
		s.exhausted = true
		return nil, nil
	}
	return s.chunk, nil
}

func (s *ScanExecutor) Close() error {
	var err error
	if s.iter != nil {
		err = s.iter.Close()
		s.iter = nil
	}
	if s.chunk != nil {
		FreeChunk(s.chunk)
		s.chunk = nil
	}
	return err
}
