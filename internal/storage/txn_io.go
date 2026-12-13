package storage

import (
	"bytes"
	"fmt"
)

// PutRow buffers a row write inside the transaction using the inline single-row fast slot when eligible.
func (tx *Txn) PutRow(tableID uint32, pkBytes []byte, values []any) error {
	tx.mu.Lock()
	defer tx.mu.Unlock()

	if !tx.isActive {
		return fmt.Errorf("transaction is not active")
	}
	if tx.isReadOnly {
		return fmt.Errorf("cannot write in read-only transaction")
	}

	if !tx.explicit && tx.pendingRows == nil &&
		(!tx.hasSingle || (tx.singleRow.TableID == tableID && bytes.Equal(tx.singleRow.PKBytes, pkBytes))) {
		pk := append(tx.singlePKBuf[:0], pkBytes...)
		pl := EncodeRowPayloadInto(tx.singleValBuf[:0], values)
		tx.singleRow = PendingRow{
			TableID:  tableID,
			PKBytes:  pk,
			Payload:  pl,
			IsDelete: false,
		}
		tx.hasSingle = true
		return nil
	}

	pl := tx.encodeValuesIntoSlab(values)
	return tx.putRawLocked(tableID, pkBytes, pl, false, true)
}

func (tx *Txn) encodeValuesIntoSlab(values []any) []byte {
	const pageCap = 65536
	est := len(values)*12 + 4
	if cap(tx.slabPage)-len(tx.slabPage) < est {
		if est > 4096 {
			return EncodeRowPayload(values)
		}
		tx.slabPage = make([]byte, 0, pageCap)
	}
	start := len(tx.slabPage)
	grown := EncodeRowPayloadInto(tx.slabPage, values)
	if cap(grown) == pageCap && cap(tx.slabPage) == pageCap {
		tx.slabPage = grown
		return tx.slabPage[start:]
	}
	return bytes.Clone(grown[start:])
}

// PutRawRow buffers a pre-encoded row payload inside the transaction.
func (tx *Txn) PutRawRow(tableID uint32, pkBytes, payload []byte) error {
	tx.mu.Lock()
	defer tx.mu.Unlock()
	if !tx.isActive {
		return fmt.Errorf("transaction is not active")
	}
	if tx.isReadOnly {
		return fmt.Errorf("cannot write in read-only transaction")
	}
	return tx.putRawLocked(tableID, pkBytes, payload, false, false)
}

// DeleteRow buffers a tombstone for the given primary key.
func (tx *Txn) DeleteRow(tableID uint32, pkBytes []byte) error {
	tx.mu.Lock()
	defer tx.mu.Unlock()
	if !tx.isActive {
		return fmt.Errorf("transaction is not active")
	}
	if tx.isReadOnly {
		return fmt.Errorf("cannot write in read-only transaction")
	}
	return tx.putRawLocked(tableID, pkBytes, nil, true, true)
}

func (tx *Txn) cloneIntoSlab(src []byte) []byte {
	if len(src) == 0 {
		return nil
	}
	if len(src) > 4096 {
		return bytes.Clone(src)
	}
	const pageCap = 65536
	if cap(tx.slabPage)-len(tx.slabPage) < len(src) {
		tx.slabPage = make([]byte, 0, pageCap)
	}
	start := len(tx.slabPage)
	tx.slabPage = append(tx.slabPage, src...)
	return tx.slabPage[start : start+len(src)]
}

func (tx *Txn) putRawLocked(tableID uint32, pkBytes, payload []byte, isDel, ownedPayload bool) error {
	if !tx.explicit && tx.pendingRows == nil &&
		(!tx.hasSingle || (tx.singleRow.TableID == tableID && bytes.Equal(tx.singleRow.PKBytes, pkBytes))) {
		pk := append(tx.singlePKBuf[:0], pkBytes...)
		var pl []byte
		if !isDel {
			pl = append(tx.singleValBuf[:0], payload...)
		}
		tx.singleRow = PendingRow{
			TableID:  tableID,
			PKBytes:  pk,
			Payload:  pl,
			IsDelete: isDel,
		}
		tx.hasSingle = true
		return nil
	}

	if tx.hasSingle {
		tx.promoteSingleLocked()
	}
	if tx.pendingRows == nil {
		tx.pendingRows = make(map[string]PendingRow, 4)
	}

	pkCopy := tx.cloneIntoSlab(pkBytes)
	var plCopy []byte
	if !isDel {
		if ownedPayload {
			plCopy = payload
		} else {
			plCopy = tx.cloneIntoSlab(payload)
		}
	}
	var keyBuf [64]byte
	prefix := EncodeRowPrefixInto(keyBuf[:0], tableID, pkCopy)

	prev, hadPrev := tx.pendingRows[string(prefix)]
	var mapKey string
	if tx.explicit || !hadPrev {
		mapKey = string(prefix)
	}
	if tx.explicit {
		tx.undoLog = append(tx.undoLog, undoEntry{
			key:     mapKey,
			hadPrev: hadPrev,
			prevRow: prev,
		})
	}

	entry := PendingRow{
		TableID:  tableID,
		PKBytes:  pkCopy,
		Payload:  plCopy,
		IsDelete: isDel,
	}
	if hadPrev {
		tx.pendingRows[string(prefix)] = entry
	} else {
		tx.pendingRows[mapKey] = entry
	}
	return nil
}

// PutIndexEntry buffers a secondary index entry write.
func (tx *Txn) PutIndexEntry(tableID, indexID uint32, indexedBytes, pkBytes []byte) error {
	return tx.recordIndexOp(tableID, indexID, indexedBytes, pkBytes, false)
}

// DeleteIndexEntry buffers a secondary index tombstone.
func (tx *Txn) DeleteIndexEntry(tableID, indexID uint32, indexedBytes, pkBytes []byte) error {
	return tx.recordIndexOp(tableID, indexID, indexedBytes, pkBytes, true)
}

func (tx *Txn) recordIndexOp(tableID, indexID uint32, indexedBytes, pkBytes []byte, isDel bool) error {
	tx.mu.Lock()
	defer tx.mu.Unlock()

	if !tx.isActive {
		return fmt.Errorf("transaction is not active")
	}
	if tx.isReadOnly {
		return fmt.Errorf("cannot write in read-only transaction")
	}
	if tx.pendingIdx == nil {
		tx.pendingIdx = make(map[string]pendingIndexOp, 4)
	}

	var idxBuf [96]byte
	prefix := EncodeIndexEntryPrefixInto(idxBuf[:0], tableID, indexID, indexedBytes, pkBytes)
	prev, hadPrev := tx.pendingIdx[string(prefix)]
	var mapKey string
	if tx.explicit || !hadPrev {
		mapKey = string(prefix)
	}
	if tx.explicit {
		tx.undoLog = append(tx.undoLog, undoEntry{
			isIndex:   true,
			key:       mapKey,
			hadPrev:   hadPrev,
			prevIndex: prev,
		})
	}

	idxSlab := tx.cloneIntoSlab(indexedBytes)
	pkSlab := tx.cloneIntoSlab(pkBytes)
	entry := pendingIndexOp{
		TableID:      tableID,
		IndexID:      indexID,
		IndexedBytes: idxSlab,
		PKBytes:      pkSlab,
		IsDelete:     isDel,
	}
	if hadPrev {
		tx.pendingIdx[string(prefix)] = entry
	} else {
		tx.pendingIdx[mapKey] = entry
	}
	if !tx.pendingIdxValDirty {
		tx.recordPendingIdxValLocked(tableID, indexID, idxSlab, pkSlab, isDel)
	}
	return nil
}

// GetRawRow retrieves the raw visible row payload for a primary key without decoding into []any.
func (tx *Txn) GetRawRow(tableID uint32, pkBytes []byte) ([]byte, bool, error) {
	return tx.GetRawRowInto(tableID, pkBytes, nil)
}

// GetRawRowInto retrieves the raw visible row payload into dst when reading committed storage.
func (tx *Txn) GetRawRowInto(tableID uint32, pkBytes, dst []byte) ([]byte, bool, error) {
	tx.mu.Lock()
	if !tx.isActive {
		tx.mu.Unlock()
		return nil, false, fmt.Errorf("transaction is not active")
	}

	if tx.hasSingle && tx.singleRow.TableID == tableID && bytes.Equal(tx.singleRow.PKBytes, pkBytes) {
		isDel := tx.singleRow.IsDelete
		pl := tx.singleRow.Payload
		tx.mu.Unlock()
		if isDel {
			return nil, false, nil
		}
		return pl, true, nil
	}

	if len(tx.pendingRows) > 0 {
		var prefixBuf [64]byte
		prefix := EncodeRowPrefixInto(prefixBuf[:0], tableID, pkBytes)
		if pend, ok := tx.pendingRows[string(prefix)]; ok {
			tx.mu.Unlock()
			if pend.IsDelete {
				return nil, false, nil
			}
			return pend.Payload, true, nil
		}
	}
	readTS := tx.ReadTS
	tx.mu.Unlock()

	return tx.engine.GetRawRowInto(tableID, pkBytes, readTS, dst)
}

// GetRow retrieves the visible row version for a specific primary key.
func (tx *Txn) GetRow(tableID uint32, pkBytes []byte) ([]any, error) {
	raw, found, err := tx.GetRawRow(tableID, pkBytes)
	if err != nil || !found {
		return nil, err
	}
	return DecodeRowPayload(raw)
}
