package executor

import (
	"bytes"
	"sort"

	"github.com/cockroachdb/pebble"
	"gosql/internal/storage"
)

// SetKeyRanges restricts the table scan to one or more primary-key [Lower, Upper) byte ranges.
func (s *ScanExecutor) SetKeyRanges(ranges []IndexKeyRange) {
	s.ranges = ranges
}

// Ranges returns the configured primary-key scan ranges, if any.
func (s *ScanExecutor) Ranges() []IndexKeyRange {
	return s.ranges
}

// SetReverse configures backward MVCC scanning in descending primary-key order.
func (s *ScanExecutor) SetReverse(rev bool) {
	s.reverse = rev
}

func (s *ScanExecutor) openNextRange() error {
	if s.iter != nil {
		_ = s.iter.Close()
		s.iter = nil
	}
	if len(s.ranges) == 0 {
		return nil
	}
	step := 1
	if s.reverse {
		step = -1
	}
	for s.rangePos >= 0 && s.rangePos < len(s.ranges) {
		r := s.ranges[s.rangePos]
		iter, err := s.engine.NewIter(&pebble.IterOptions{
			LowerBound: r.Lower,
			UpperBound: r.Upper,
		})
		if err != nil {
			return err
		}
		if s.reverse {
			iter.Last()
		} else {
			iter.First()
		}
		if iter.Valid() {
			s.iter = iter
			s.lastPK = s.lastPK[:0]
			return nil
		}
		_ = iter.Close()
		s.rangePos += step
	}
	return nil
}

func (s *ScanExecutor) pkInRanges(pk []byte) bool {
	if len(s.ranges) == 0 {
		return true
	}
	var keyBuf [72]byte
	full := storage.EncodeRowPrefixInto(keyBuf[:0], s.table.ID, pk)
	for _, r := range s.ranges {
		if (len(r.Lower) == 0 || bytes.Compare(full, r.Lower) >= 0) &&
			(len(r.Upper) == 0 || bytes.Compare(full, r.Upper) < 0) {
			return true
		}
	}
	return false
}

func (s *ScanExecutor) collectPendingInserts() {
	if s.pending == nil || s.pendingIns != nil {
		return
	}
	s.pendingIns = make([]storage.PendingRow, 0, len(s.pending))
	for pkStr, r := range s.pending {
		if _, seen := s.seenPending[pkStr]; !seen && !r.IsDelete && s.pkInRanges(r.PKBytes) {
			s.pendingIns = append(s.pendingIns, r)
		}
	}
	sort.Slice(s.pendingIns, func(i, j int) bool {
		if s.reverse {
			return bytes.Compare(s.pendingIns[i].PKBytes, s.pendingIns[j].PKBytes) > 0
		}
		return bytes.Compare(s.pendingIns[i].PKBytes, s.pendingIns[j].PKBytes) < 0
	})
}

func (s *ScanExecutor) flushRevPK() {
	if len(s.revPK) == 0 {
		return
	}
	if s.pending != nil {
		if pend, ok := s.pending[string(s.revPK)]; ok {
			s.seenPending[string(s.revPK)] = struct{}{}
			if !pend.IsDelete {
				decodePayloadMasked(pend.Payload, s.slotToOut, s.slotNeeded, s.decodeNone, s.chunk)
			}
			s.revHasVis, s.revTomb = false, false
			s.revPK = s.revPK[:0]
			return
		}
	}
	if s.revHasVis && !s.revTomb {
		decodePayloadMasked(s.revVal, s.slotToOut, s.slotNeeded, s.decodeNone, s.chunk)
	}
	s.revHasVis, s.revTomb = false, false
	s.revPK = s.revPK[:0]
}

func (s *ScanExecutor) nextReverse(readTS uint64) error {
	for s.chunk.Length < s.chunk.Capacity {
		if s.iter == nil || !s.iter.Valid() {
			if len(s.revPK) > 0 {
				s.flushRevPK()
				if s.chunk.Length >= s.chunk.Capacity {
					return nil
				}
			}
			if len(s.ranges) > 0 && s.rangePos > 0 {
				s.rangePos--
				if err := s.openNextRange(); err != nil {
					return err
				}
				if s.iter != nil && s.iter.Valid() {
					continue
				}
			}
			break
		}
		key := s.iter.Key()
		if len(key) < 14 {
			s.iter.Prev()
			continue
		}
		pk := key[6 : len(key)-8]
		if len(s.revPK) > 0 && !bytes.Equal(s.revPK, pk) {
			s.flushRevPK()
			if s.chunk.Length >= s.chunk.Capacity {
				return nil
			}
		}
		s.revPK = append(s.revPK[:0], pk...)
		ts, err := storage.ExtractTimestampFromKey(key)
		if err == nil && storage.IsVisible(ts, readTS) {
			s.revHasVis = true
			val := s.iter.Value()
			if len(val) == 1 && val[0] == storage.TagTombstone {
				s.revTomb = true
			} else {
				s.revTomb = false
				s.revVal = append(s.revVal[:0], val...)
			}
		}
		s.iter.Prev()
	}
	if len(s.revPK) > 0 && (s.iter == nil || !s.iter.Valid()) && s.chunk.Length < s.chunk.Capacity {
		s.flushRevPK()
	}
	if s.iter == nil || !s.iter.Valid() {
		s.collectPendingInserts()
		for s.pendingPos < len(s.pendingIns) && s.chunk.Length < s.chunk.Capacity {
			decodePayloadMasked(s.pendingIns[s.pendingPos].Payload, s.slotToOut, s.slotNeeded, s.decodeNone, s.chunk)
			s.pendingPos++
		}
	}
	return nil
}
