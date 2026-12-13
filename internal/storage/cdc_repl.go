package storage

import (
	"bytes"
	"encoding/binary"
	"fmt"

	"github.com/cockroachdb/pebble"
)

var replAppliedSeqKey = []byte{'r', 0x01, 's', 'e', 'q'}

func marshalCDCEntryInto(dst []byte, e CDCEntry) []byte {
	need := 30 + len(e.PKBytes) + len(e.Payload)
	if cap(dst) < need {
		dst = make([]byte, 0, need)
	}
	dst = binary.BigEndian.AppendUint64(dst, e.Seq)
	dst = binary.BigEndian.AppendUint32(dst, e.TableID)
	dst = binary.BigEndian.AppendUint64(dst, e.CommitTS)
	dst = append(dst, e.Op)
	var del byte
	if e.IsDelete {
		del = 1
	}
	dst = append(dst, del)
	dst = binary.BigEndian.AppendUint32(dst, uint32(len(e.PKBytes)))
	dst = binary.BigEndian.AppendUint32(dst, uint32(len(e.Payload)))
	dst = append(dst, e.PKBytes...)
	dst = append(dst, e.Payload...)
	return dst
}

// MarshalCDCEntry serializes a CDCEntry into compact binary bytes.
func MarshalCDCEntry(e CDCEntry) []byte {
	return marshalCDCEntryInto(nil, e)
}

// UnmarshalCDCEntry decodes a binary serialized CDCEntry.
func UnmarshalCDCEntry(b []byte) (CDCEntry, bool) {
	if len(b) < 30 {
		return CDCEntry{}, false
	}
	seq := binary.BigEndian.Uint64(b[0:8])
	tid := binary.BigEndian.Uint32(b[8:12])
	ts := binary.BigEndian.Uint64(b[12:20])
	op := b[20]
	isDel := b[21] != 0
	pkLen := int(binary.BigEndian.Uint32(b[22:26]))
	plLen := int(binary.BigEndian.Uint32(b[26:30]))
	if 30+pkLen+plLen > len(b) {
		return CDCEntry{}, false
	}
	pos := 30
	pk := bytes.Clone(b[pos : pos+pkLen])
	pos += pkLen
	var pl []byte
	if plLen > 0 {
		pl = bytes.Clone(b[pos : pos+plLen])
	}
	return CDCEntry{
		Seq:      seq,
		TableID:  tid,
		PKBytes:  pk,
		Payload:  pl,
		IsDelete: isDel,
		CommitTS: ts,
		Op:       op,
	}, true
}

// ReplicaAppliedSeq returns the highest replication sequence durably persisted on this replica.
func (e *Engine) ReplicaAppliedSeq() uint64 {
	val, closer, err := e.Get(replAppliedSeqKey)
	if err != nil {
		return 0
	}
	if closer != nil {
		defer closer.Close()
	}
	if len(val) < 8 {
		return 0
	}
	return binary.BigEndian.Uint64(val[:8])
}

// ApplyReplicatedEntry idempotently applies a single CDC entry from a primary node onto a replica engine.
func (e *Engine) ApplyReplicatedEntry(entry CDCEntry, clock *Clock) error {
	return e.ApplyReplicatedBatch([]CDCEntry{entry}, clock)
}

// ApplyReplicatedBatch atomically applies a batch of CDC entries plus the applied sequence cursor.
func (e *Engine) ApplyReplicatedBatch(entries []CDCEntry, clock *Clock) error {
	if len(entries) == 0 {
		return nil
	}
	e.mu.RLock()
	if e.closed || e.db == nil {
		e.mu.RUnlock()
		return fmt.Errorf("storage engine is closed")
	}
	batch := e.db.NewBatch()
	defer batch.Close()

	var maxTS, maxSeq uint64
	var keyBuf [72]byte
	for i := range entries {
		en := &entries[i]
		if en.CommitTS > maxTS {
			maxTS = en.CommitTS
		}
		if en.Seq > maxSeq {
			maxSeq = en.Seq
		}
		switch en.Op {
		case CDCOpRow:
			k := EncodeTableRowKeyInto(keyBuf[:0], en.TableID, en.PKBytes, en.CommitTS)
			val := en.Payload
			if en.IsDelete {
				val = TombstoneValue
			}
			if err := batch.Set(k, val, nil); err != nil {
				e.mu.RUnlock()
				return err
			}
			e.markColSnapDirtyInBatch(en.TableID, batch)
		case CDCOpIndex, CDCOpMeta:
			val := en.Payload
			if en.Op == CDCOpIndex && en.IsDelete && len(val) == 0 {
				val = TombstoneValue
			}
			if err := batch.Set(en.PKBytes, val, nil); err != nil {
				e.mu.RUnlock()
				return err
			}
		case CDCOpDeleteRange:
			if err := batch.DeleteRange(en.PKBytes, en.Payload, nil); err != nil {
				e.mu.RUnlock()
				return err
			}
		}
	}
	if maxSeq > 0 {
		var seqBuf [8]byte
		binary.BigEndian.PutUint64(seqBuf[:], maxSeq)
		_ = batch.Set(replAppliedSeqKey, seqBuf[:], nil)
	}

	opts := pebble.NoSync
	if e.syncWAL.Load() {
		opts = pebble.Sync
	}
	err := batch.Commit(opts)
	e.mu.RUnlock()
	if err != nil {
		return err
	}

	if clock != nil && maxTS > 0 {
		clock.AdvanceTo(maxTS)
	}
	e.applyReplicaPostCommit(entries)
	return nil
}

func (e *Engine) applyReplicaPostCommit(entries []CDCEntry) {
	ddlNotify := false
	var lastTID uint32
	var extraTIDs map[uint32]struct{}
	for i := range entries {
		en := &entries[i]
		switch en.Op {
		case CDCOpRow:
			s := StripeForKey(en.TableID, en.PKBytes)
			e.stripes[s].seq.Add(2)
			e.markColSnapDirty(en.TableID)
			val := en.Payload
			if en.IsDelete {
				val = TombstoneValue
			}
			epoch := e.getTableEpoch(en.TableID)
			e.rowCache.Put(en.TableID, en.PKBytes, en.CommitTS, epoch, val, en.IsDelete, true)
			if guard := e.getPKGuard(en.TableID); guard != nil && !en.IsDelete {
				guard.observeKey(en.PKBytes)
			}
			e.noteTableWrite(en.TableID, en.CommitTS)
			if e.cdc != nil {
				e.recordCDC(en.TableID, en.PKBytes, val, en.IsDelete, en.CommitTS)
			}
			if en.TableID != lastTID {
				if lastTID == 0 {
					lastTID = en.TableID
				} else {
					if extraTIDs == nil {
						extraTIDs = make(map[uint32]struct{}, 4)
					}
					extraTIDs[en.TableID] = struct{}{}
				}
			}
		case CDCOpDeleteRange:
			if len(en.PKBytes) >= 5 && en.PKBytes[0] == 't' {
				tid := binary.BigEndian.Uint32(en.PKBytes[1:5])
				e.markColSnapDirty(tid)
				e.resetPKGuard(tid)
				ts := e.getTableState(tid)
				ts.epoch.Add(1)
				ts.commitSeq.Add(1)
				if tid != lastTID {
					if lastTID == 0 {
						lastTID = tid
					} else {
						if extraTIDs == nil {
							extraTIDs = make(map[uint32]struct{}, 4)
						}
						extraTIDs[tid] = struct{}{}
					}
				}
			}
			ddlNotify = true
		case CDCOpMeta:
			ddlNotify = true
		}
	}
	if lastTID != 0 {
		e.notifyReplHook(lastTID, false)
		for tid := range extraTIDs {
			e.notifyReplHook(tid, false)
		}
	}
	if ddlNotify {
		e.notifyReplHook(0, true)
	}
}

func (e *Engine) recordCDC(tableID uint32, pkBytes, payload []byte, isDelete bool, commitTS uint64) {
	if isDelete {
		payload = nil
	}
	e.recordCDCEntry(CDCEntry{TableID: tableID, PKBytes: pkBytes, Payload: payload, IsDelete: isDelete, CommitTS: commitTS, Op: CDCOpRow})
}

func (e *Engine) recordCDCEntry(entry CDCEntry) {
	if e.cdc == nil {
		return
	}
	e.recordCDCEntries([]CDCEntry{entry})
}

func appendPendingRowCDC(dst []CDCEntry, r PendingRow, commitTS uint64) []CDCEntry {
	var pl []byte
	if !r.IsDelete {
		pl = r.Payload
	}
	return append(dst, CDCEntry{TableID: r.TableID, PKBytes: r.PKBytes, Payload: pl, IsDelete: r.IsDelete, CommitTS: commitTS, Op: CDCOpRow})
}

func appendPendingIdxCDC(dst []CDCEntry, idx PendingIndexOp, commitTS uint64) []CDCEntry {
	k := EncodeIndexKey(idx.TableID, idx.IndexID, idx.IndexedBytes, idx.PKBytes, commitTS)
	var val []byte
	if idx.IsDelete {
		val = TombstoneValue
	}
	return append(dst, CDCEntry{TableID: idx.TableID, PKBytes: k, Payload: val, IsDelete: idx.IsDelete, CommitTS: commitTS, Op: CDCOpIndex})
}

func (e *Engine) recordCDCTxnBatch(rows map[string]PendingRow, idxs map[string]pendingIndexOp, commitTS uint64) {
	if e.cdc == nil || (len(rows) == 0 && len(idxs) == 0) {
		return
	}
	entries := make([]CDCEntry, 0, len(rows)+len(idxs))
	for _, r := range rows {
		entries = appendPendingRowCDC(entries, r, commitTS)
	}
	for _, idx := range idxs {
		entries = appendPendingIdxCDC(entries, idx, commitTS)
	}
	e.recordCDCEntries(entries)
}

func (e *Engine) recordCDCSliceBatch(rows []PendingRow, idxs []PendingIndexOp, commitTS uint64) {
	if e.cdc == nil || (len(rows) == 0 && len(idxs) == 0) {
		return
	}
	entries := make([]CDCEntry, 0, len(rows)+len(idxs))
	for _, r := range rows {
		entries = appendPendingRowCDC(entries, r, commitTS)
	}
	for _, idx := range idxs {
		entries = appendPendingIdxCDC(entries, idx, commitTS)
	}
	e.recordCDCEntries(entries)
}
