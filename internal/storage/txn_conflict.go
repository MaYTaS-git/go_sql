package storage

import (
	"bytes"
	"encoding/binary"
	"slices"

	"github.com/cockroachdb/pebble"
)

type conflictTarget struct {
	tid uint32
	pk  []byte
}

// checkWriteConflictsLocked verifies no concurrent commit wrote a version > tx.ReadTS for pending rows.
// When multiple rows share a table, a single sorted iterator scan avoids O(N) iterator allocations.
func (tx *Txn) checkWriteConflictsLocked() error {
	if !tx.explicit || len(tx.pendingRows) == 0 {
		return nil
	}
	if len(tx.pendingRows) == 1 {
		var pBuf [64]byte
		for _, r := range tx.pendingRows {
			prefix := EncodeRowPrefixInto(pBuf[:0], r.TableID, r.PKBytes)
			latestTS, hasVer, err := tx.latestKeyTS(prefix)
			if err != nil {
				return err
			}
			if hasVer && latestTS > tx.ReadTS {
				return ErrSerializationConflict
			}
		}
		return nil
	}

	targets := make([]conflictTarget, 0, len(tx.pendingRows))
	for _, r := range tx.pendingRows {
		targets = append(targets, conflictTarget{tid: r.TableID, pk: r.PKBytes})
	}
	slices.SortFunc(targets, func(a, b conflictTarget) int {
		if a.tid != b.tid {
			if a.tid < b.tid {
				return -1
			}
			return 1
		}
		return bytes.Compare(a.pk, b.pk)
	})

	var pfxBuf, loBuf, hiPfxBuf, hiBuf [72]byte
	for i := 0; i < len(targets); {
		tid := targets[i].tid
		j := i + 1
		for j < len(targets) && targets[j].tid == tid {
			j++
		}
		if j-i == 1 {
			prefix := EncodeRowPrefixInto(pfxBuf[:0], tid, targets[i].pk)
			latestTS, hasVer, err := tx.latestKeyTS(prefix)
			if err != nil {
				return err
			}
			if hasVer && latestTS > tx.ReadTS {
				return ErrSerializationConflict
			}
			i = j
			continue
		}

		lo := EncodeRowPrefixInto(loBuf[:0], tid, targets[i].pk)
		lastPfx := EncodeRowPrefixInto(hiPfxBuf[:0], tid, targets[j-1].pk)
		hi := PrefixUpperBoundInto(hiBuf[:0], lastPfx)
		if hi == nil {
			hi = EncodeTableUpperBound(tid)
		}
		iter, err := tx.engine.NewIter(&pebble.IterOptions{LowerBound: lo, UpperBound: hi})
		if err != nil {
			return err
		}

		for k := i; k < j; k++ {
			prefix := EncodeRowPrefixInto(pfxBuf[:0], tid, targets[k].pk)
			var valid bool
			if k == i {
				valid = iter.First()
			} else {
				valid = iter.SeekGE(prefix)
			}
			if !valid {
				break
			}
			key := iter.Key()
			if len(key) > len(prefix) && bytes.HasPrefix(key, prefix) {
				if len(key) == len(prefix)+8 {
					ts := ^binary.BigEndian.Uint64(key[len(key)-8:])
					if ts > tx.ReadTS {
						_ = iter.Close()
						return ErrSerializationConflict
					}
				} else {
					// Fallback if a raw storage caller uses non-prefix-free keys sharing prefix.
					latestTS, hasVer, lErr := tx.latestKeyTS(prefix)
					if lErr != nil {
						_ = iter.Close()
						return lErr
					}
					if hasVer && latestTS > tx.ReadTS {
						_ = iter.Close()
						return ErrSerializationConflict
					}
				}
			}
		}
		_ = iter.Close()
		i = j
	}
	return nil
}

func (tx *Txn) recordPendingIdxValLocked(tableID, indexID uint32, indexedBytes, pkBytes []byte, isDel bool) {
	if tx.pendingIdxVal == nil {
		tx.pendingIdxVal = make(map[string]map[string]bool, 4)
	}
	var pBuf [96]byte
	valPfx := EncodeIndexPrefixInto(pBuf[:0], tableID, indexID, indexedBytes)
	pkMap, ok := tx.pendingIdxVal[string(valPfx)]
	if !ok {
		pkMap = make(map[string]bool, 1)
		tx.pendingIdxVal[string(valPfx)] = pkMap
	}
	pkMap[string(pkBytes)] = isDel
}

func (tx *Txn) rebuildPendingIdxValLocked() {
	if tx.pendingIdxVal == nil {
		tx.pendingIdxVal = make(map[string]map[string]bool, len(tx.pendingIdx))
	} else {
		clear(tx.pendingIdxVal)
	}
	for _, op := range tx.pendingIdx {
		tx.recordPendingIdxValLocked(op.TableID, op.IndexID, op.IndexedBytes, op.PKBytes, op.IsDelete)
	}
	tx.pendingIdxValDirty = false
}

// LookupPendingIndex checks uncommitted index mutations for a given (tableID, indexID, indexedBytes).
// Returns any live conflicting PK != myPK, plus a set of uncommitted tombstoned PKs for that key value.
func (tx *Txn) LookupPendingIndex(tableID, indexID uint32, indexedBytes, myPK []byte) (conflictPK []byte, deletedPKs map[string]struct{}) {
	tx.mu.Lock()
	defer tx.mu.Unlock()
	if len(tx.pendingIdx) == 0 {
		return nil, nil
	}
	if tx.pendingIdxValDirty || tx.pendingIdxVal == nil {
		tx.rebuildPendingIdxValLocked()
	}
	var pBuf [96]byte
	valPfx := EncodeIndexPrefixInto(pBuf[:0], tableID, indexID, indexedBytes)
	pkMap := tx.pendingIdxVal[string(valPfx)]
	if len(pkMap) == 0 {
		return nil, nil
	}
	for pkStr, isDel := range pkMap {
		if isDel {
			if deletedPKs == nil {
				deletedPKs = make(map[string]struct{}, 2)
			}
			deletedPKs[pkStr] = struct{}{}
			continue
		}
		if len(pkStr) != len(myPK) || pkStr != string(myPK) {
			return []byte(pkStr), nil
		}
	}
	return nil, deletedPKs
}
