package executor

import (
	"bytes"
	"encoding/binary"
	"math"
	"sort"

	"github.com/cockroachdb/pebble"
	"gosql/internal/catalog"
	"gosql/internal/storage"
)

// ScanExecutor performs a vectorized sequential scan over a table with direct columnar decoding.
type ScanExecutor struct {
	table      *catalog.Table
	txn        *storage.Txn
	engine     *storage.Engine
	iter       *pebble.Iterator
	schema     []catalog.Column
	slotToOut  []int
	chunk      *BatchChunk
	exhausted  bool
	lastPK     []byte
	pending    map[string]storage.PendingRow
	pendingIns []storage.PendingRow
	pendingPos int
	seenPending map[string]struct{}
}

// NewScanExecutor creates a new vectorized table scanner.
func NewScanExecutor(table *catalog.Table, txn *storage.Txn, engine *storage.Engine) *ScanExecutor {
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
	return &ScanExecutor{
		table:     table,
		txn:       txn,
		engine:    engine,
		schema:    table.Columns,
		slotToOut: slotToOut,
	}
}

func (s *ScanExecutor) Init() error {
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
	s.iter.First()
	s.exhausted = false
	s.lastPK = s.lastPK[:0]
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
	for s.iter != nil && s.iter.Valid() && s.chunk.Length < s.chunk.Capacity {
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
					decodePayloadDirect(pend.Payload, s.slotToOut, s.chunk)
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
				decodePayloadDirect(val, s.slotToOut, s.chunk)
			}
		}
		s.iter.Next()
	}

	// Emit uncommitted inserts from active transaction not yet present in Pebble
	if (s.iter == nil || !s.iter.Valid()) && s.pending != nil && s.pendingIns == nil {
		for pkStr, r := range s.pending {
			if _, seen := s.seenPending[pkStr]; !seen && !r.IsDelete {
				s.pendingIns = append(s.pendingIns, r)
			}
		}
		sort.Slice(s.pendingIns, func(i, j int) bool {
			return bytes.Compare(s.pendingIns[i].PKBytes, s.pendingIns[j].PKBytes) < 0
		})
	}
	for s.pendingPos < len(s.pendingIns) && s.chunk.Length < s.chunk.Capacity {
		decodePayloadDirect(s.pendingIns[s.pendingPos].Payload, s.slotToOut, s.chunk)
		s.pendingPos++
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

// decodePayloadDirect decodes binary row payload directly into BatchChunk typed slices without []any boxing.
func decodePayloadDirect(data []byte, slotToOut []int, chunk *BatchChunk) {
	if len(data) < 2 {
		return
	}
	rowIdx := chunk.Length
	slotCount := int(binary.BigEndian.Uint16(data[:2]))
	for i := range chunk.Columns {
		chunk.Columns[i].Nulls[rowIdx] = true
	}

	pos := 2
	for slot := 0; slot < slotCount && pos < len(data); slot++ {
		outIdx := slot
		if slotToOut != nil {
			if slot >= len(slotToOut) {
				outIdx = -1
			} else {
				outIdx = slotToOut[slot]
			}
		}
		if outIdx >= len(chunk.Columns) {
			outIdx = -1
		}

		tag := data[pos]
		pos++

		switch tag {
		case storage.TagNull:
			// already marked null
		case storage.TagBoolFalse:
			if outIdx >= 0 {
				cv := &chunk.Columns[outIdx]
				cv.Nulls[rowIdx] = false
				cv.Bools[rowIdx] = false
			}
		case storage.TagBoolTrue:
			if outIdx >= 0 {
				cv := &chunk.Columns[outIdx]
				cv.Nulls[rowIdx] = false
				cv.Bools[rowIdx] = true
			}
		case storage.TagInt64:
			if pos+8 > len(data) {
				return
			}
			if outIdx >= 0 {
				cv := &chunk.Columns[outIdx]
				cv.Nulls[rowIdx] = false
				cv.Int64s[rowIdx] = int64(binary.BigEndian.Uint64(data[pos : pos+8]))
			}
			pos += 8
		case storage.TagFloat64:
			if pos+8 > len(data) {
				return
			}
			if outIdx >= 0 {
				cv := &chunk.Columns[outIdx]
				cv.Nulls[rowIdx] = false
				cv.Float64s[rowIdx] = math.Float64frombits(binary.BigEndian.Uint64(data[pos : pos+8]))
			}
			pos += 8
		case storage.TagString:
			if pos+4 > len(data) {
				return
			}
			n := int(binary.BigEndian.Uint32(data[pos : pos+4]))
			pos += 4
			if pos+n > len(data) {
				return
			}
			if outIdx >= 0 {
				cv := &chunk.Columns[outIdx]
				cv.Nulls[rowIdx] = false
				cv.Strings[rowIdx] = string(data[pos : pos+n])
			}
			pos += n
		case storage.TagBytes:
			if pos+4 > len(data) {
				return
			}
			n := int(binary.BigEndian.Uint32(data[pos : pos+4]))
			pos += 4
			if pos+n > len(data) {
				return
			}
			if outIdx >= 0 {
				cv := &chunk.Columns[outIdx]
				cv.Nulls[rowIdx] = false
				b := make([]byte, n)
				copy(b, data[pos:pos+n])
				cv.Bytes[rowIdx] = b
			}
			pos += n
		case storage.TagVector:
			if pos+4 > len(data) {
				return
			}
			dim := int(binary.BigEndian.Uint32(data[pos : pos+4]))
			pos += 4
			if pos+dim*8 > len(data) {
				return
			}
			if outIdx >= 0 {
				vec := make([]float64, dim)
				for d := range dim {
					vec[d] = math.Float64frombits(binary.BigEndian.Uint64(data[pos+d*8 : pos+d*8+8]))
				}
				cv := &chunk.Columns[outIdx]
				cv.Nulls[rowIdx] = false
				cv.Vectors[rowIdx] = vec
			}
			pos += dim * 8
		default:
			return
		}
	}
	chunk.Length++
	chunk.RawLen = chunk.Length
}
