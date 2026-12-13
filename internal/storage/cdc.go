package storage

import (
	"bytes"
	"encoding/binary"

	"github.com/cockroachdb/pebble"
)

const (
	CDCOpRow         uint8 = 0
	CDCOpIndex       uint8 = 1
	CDCOpDeleteRange uint8 = 2
	CDCOpMeta        uint8 = 3
)

// CDCEntry captures a committed primary row, index, range delete, or metadata mutation.
type CDCEntry struct {
	Seq      uint64
	TableID  uint32
	PKBytes  []byte
	Payload  []byte
	IsDelete bool
	CommitTS uint64
	Op       uint8
}

func encodeCDCSeqKey(dst []byte, seq uint64) []byte {
	dst = append(dst[:0], 'r', 0x00)
	return binary.BigEndian.AppendUint64(dst, seq)
}

func cdcSeqUpperBound() []byte {
	return []byte{'r', 0x01}
}

// EnableCDC activates durable WAL change-data capture logging with the given retention window.
func (e *Engine) EnableCDC(capacity int) {
	if capacity < 1024 {
		capacity = 1024
	}
	e.mu.Lock()
	if e.cdc != nil {
		e.mu.Unlock()
		return
	}
	memCap := capacity
	if memCap > 4096 {
		memCap = 4096
	}
	c := &CDCLog{cap: capacity, memCap: memCap}
	if e.db != nil && !e.closed {
		c.restoreFromDB(e.db)
	}
	e.cdc = c
	e.mu.Unlock()
}

// ReadCDC returns committed CDC entries strictly after afterSeq up to limit entries.
func (e *Engine) ReadCDC(afterSeq uint64, limit int) []CDCEntry {
	entries, _ := e.ReadCDCChecked(afterSeq, limit)
	return entries
}

// ReadCDCChecked reads committed CDC entries after afterSeq and signals gap=true if the follower fell behind retention.
func (e *Engine) ReadCDCChecked(afterSeq uint64, limit int) (entries []CDCEntry, gap bool) {
	if e.cdc == nil {
		return nil, false
	}
	if limit <= 0 {
		limit = 256
	}
	c := e.cdc
	c.mu.RLock()

	if c.minSeq > 1 && afterSeq < c.minSeq-1 {
		c.mu.RUnlock()
		return nil, true
	}
	topSeq := c.nextSeq.Load()
	if afterSeq >= topSeq {
		c.mu.RUnlock()
		return nil, false
	}

	if n := len(c.ring); n > 0 && afterSeq+1 >= c.ringAt(0).Seq {
		lo, hi := 0, n
		for lo < hi {
			mid := int(uint(lo+hi) >> 1)
			if c.ringAt(mid).Seq <= afterSeq {
				lo = mid + 1
			} else {
				hi = mid
			}
		}
		avail := n - lo
		if avail > limit {
			avail = limit
		}
		var out []CDCEntry
		if avail > 0 {
			out = make([]CDCEntry, avail)
			for k := 0; k < avail; k++ {
				out[k] = c.ringAt(lo + k)
			}
		}
		c.mu.RUnlock()
		return out, false
	}
	c.mu.RUnlock()

	e.mu.RLock()
	defer e.mu.RUnlock()
	if e.closed || e.db == nil {
		return nil, false
	}
	var lo [10]byte
	iter, err := e.db.NewIter(&pebble.IterOptions{
		LowerBound: encodeCDCSeqKey(lo[:0], afterSeq+1),
		UpperBound: cdcSeqUpperBound(),
	})
	if err != nil {
		return nil, false
	}
	defer iter.Close()

	out := make([]CDCEntry, 0, limit)
	for iter.First(); iter.Valid() && len(out) < limit; iter.Next() {
		if entry, ok := UnmarshalCDCEntry(iter.Value()); ok {
			out = append(out, entry)
		}
	}
	return out, false
}

func (e *Engine) recordCDCEntries(items []CDCEntry) {
	c := e.cdc
	if c == nil || len(items) == 0 {
		return
	}

	c.mu.Lock()
	e.mu.RLock()
	closed := e.closed || e.db == nil
	var batch *pebble.Batch
	if !closed {
		batch = e.db.NewBatch()
	}

	var kbuf [10]byte
	var encBuf []byte
	for i := range items {
		seq := c.nextSeq.Add(1)
		if c.minSeq == 0 {
			c.minSeq = seq
		}
		eItem := CDCEntry{
			Seq:      seq,
			TableID:  items[i].TableID,
			PKBytes:  bytes.Clone(items[i].PKBytes),
			Payload:  bytes.Clone(items[i].Payload),
			IsDelete: items[i].IsDelete,
			CommitTS: items[i].CommitTS,
			Op:       items[i].Op,
		}
		if batch != nil {
			encBuf = marshalCDCEntryInto(encBuf[:0], eItem)
			_ = batch.Set(encodeCDCSeqKey(kbuf[:0], seq), encBuf, nil)
		}
		c.ringPush(eItem)
	}

	topSeq := c.nextSeq.Load()
	if batch != nil && topSeq-c.minSeq > uint64(c.cap)+1024 {
		trimTo := topSeq - uint64(c.cap)
		var lo, hi [10]byte
		_ = batch.DeleteRange(encodeCDCSeqKey(lo[:0], 0), encodeCDCSeqKey(hi[:0], trimTo), nil)
		c.minSeq = trimTo
	}

	if batch != nil {
		_ = batch.Commit(pebble.NoSync)
		_ = batch.Close()
	}
	e.mu.RUnlock()
	c.mu.Unlock()
	c.signalWaiters()
}

func (e *Engine) recordCDCRowBatch(tableID uint32, rows []BatchRow, commitTS uint64) {
	if e.cdc == nil || len(rows) == 0 {
		return
	}
	entries := make([]CDCEntry, len(rows))
	for i := range rows {
		r := &rows[i]
		var pl []byte
		if !r.IsDelete {
			pl = r.Payload
		}
		entries[i] = CDCEntry{
			TableID:  tableID,
			PKBytes:  r.PKBytes,
			Payload:  pl,
			IsDelete: r.IsDelete,
			CommitTS: commitTS,
			Op:       CDCOpRow,
		}
	}
	e.recordCDCEntries(entries)
}
