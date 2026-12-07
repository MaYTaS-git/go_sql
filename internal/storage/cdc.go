package storage

import (
	"bytes"
	"encoding/binary"
	"sync"
	"sync/atomic"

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

// CDCLog persists committed mutations in Pebble under prefix 'r'/0/{seq} with an in-memory hot tail cache.
type CDCLog struct {
	mu       sync.RWMutex
	entries  []CDCEntry
	memCap   int
	cap      int
	minSeq   uint64
	nextSeq  atomic.Uint64
	notifyMu sync.Mutex
	notifyCh chan struct{}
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

func (c *CDCLog) restoreFromDB(db *pebble.DB) {
	iter, err := db.NewIter(&pebble.IterOptions{
		LowerBound: []byte{'r', 0x00},
		UpperBound: cdcSeqUpperBound(),
	})
	if err != nil {
		return
	}
	defer iter.Close()

	if iter.First() {
		if k := iter.Key(); len(k) == 10 {
			c.minSeq = binary.BigEndian.Uint64(k[2:10])
		}
	}
	if iter.Last() {
		if k := iter.Key(); len(k) == 10 {
			maxSeq := binary.BigEndian.Uint64(k[2:10])
			c.nextSeq.Store(maxSeq)
		}
		var tail []CDCEntry
		for valid := iter.Valid(); valid && len(tail) < c.memCap; valid = iter.Prev() {
			if entry, ok := UnmarshalCDCEntry(iter.Value()); ok {
				tail = append(tail, entry)
			}
		}
		// Reverse descending scan back to ascending Seq order.
		for l, r := 0, len(tail)-1; l < r; l, r = l+1, r-1 {
			tail[l], tail[r] = tail[r], tail[l]
		}
		c.entries = tail
	}
}

// CDCNextSeq returns the highest sequence number recorded in the CDC log.
func (e *Engine) CDCNextSeq() uint64 {
	if e.cdc == nil {
		return 0
	}
	return e.cdc.nextSeq.Load()
}

// CDCWaitChan returns a notification channel closed whenever new CDC entries arrive.
func (e *Engine) CDCWaitChan() <-chan struct{} {
	if e.cdc == nil {
		return nil
	}
	c := e.cdc
	c.notifyMu.Lock()
	if c.notifyCh == nil {
		c.notifyCh = make(chan struct{})
	}
	ch := c.notifyCh
	c.notifyMu.Unlock()
	return ch
}

func (c *CDCLog) signalWaiters() {
	c.notifyMu.Lock()
	if c.notifyCh != nil {
		close(c.notifyCh)
		c.notifyCh = nil
	}
	c.notifyMu.Unlock()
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
	defer c.mu.RUnlock()

	if c.minSeq > 1 && afterSeq < c.minSeq-1 {
		return nil, true
	}
	topSeq := c.nextSeq.Load()
	if afterSeq >= topSeq {
		return nil, false
	}

	if len(c.entries) > 0 && afterSeq+1 >= c.entries[0].Seq {
		out := make([]CDCEntry, 0, min(limit, len(c.entries)))
		for i := range c.entries {
			if c.entries[i].Seq > afterSeq {
				out = append(out, c.entries[i])
				if len(out) >= limit {
					break
				}
			}
		}
		return out, false
	}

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
		if len(c.entries) < c.memCap {
			c.entries = append(c.entries, eItem)
		} else if c.memCap > 0 {
			copy(c.entries, c.entries[1:])
			c.entries[len(c.entries)-1] = eItem
		}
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
