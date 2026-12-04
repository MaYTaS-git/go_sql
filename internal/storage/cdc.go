package storage

import (
	"bytes"
	"sync"
	"sync/atomic"
)

// CDCEntry captures a single committed row mutation for replication or change-data capture.
type CDCEntry struct {
	Seq      uint64
	TableID  uint32
	PKBytes  []byte
	Payload  []byte
	IsDelete bool
	CommitTS uint64
}

// CDCLog is an optional bounded ring buffer recording committed primary-row mutations.
type CDCLog struct {
	mu      sync.RWMutex
	entries []CDCEntry
	cap     int
	nextSeq atomic.Uint64
}

// EnableCDC activates WAL change-data capture logging with the given ring capacity.
func (e *Engine) EnableCDC(capacity int) {
	if capacity < 1024 {
		capacity = 1024
	}
	e.mu.Lock()
	if e.cdc == nil {
		e.cdc = &CDCLog{cap: capacity}
	}
	e.mu.Unlock()
}

// CDCNextSeq returns the highest sequence number recorded in the CDC log.
func (e *Engine) CDCNextSeq() uint64 {
	if e.cdc == nil {
		return 0
	}
	return e.cdc.nextSeq.Load()
}

// ReadCDC returns committed CDC entries strictly after afterSeq up to limit entries.
func (e *Engine) ReadCDC(afterSeq uint64, limit int) []CDCEntry {
	if e.cdc == nil {
		return nil
	}
	if limit <= 0 {
		limit = 256
	}
	c := e.cdc
	c.mu.RLock()
	defer c.mu.RUnlock()

	var out []CDCEntry
	for _, entry := range c.entries {
		if entry.Seq > afterSeq {
			out = append(out, entry)
			if len(out) >= limit {
				break
			}
		}
	}
	return out
}

func (e *Engine) recordCDC(tableID uint32, pkBytes, payload []byte, isDelete bool, commitTS uint64) {
	if e.cdc == nil {
		return
	}
	c := e.cdc
	seq := c.nextSeq.Add(1)
	var pl []byte
	if !isDelete && len(payload) > 0 {
		pl = bytes.Clone(payload)
	}
	entry := CDCEntry{
		Seq:      seq,
		TableID:  tableID,
		PKBytes:  bytes.Clone(pkBytes),
		Payload:  pl,
		IsDelete: isDelete,
		CommitTS: commitTS,
	}
	c.mu.Lock()
	if len(c.entries) < c.cap {
		c.entries = append(c.entries, entry)
	} else {
		copy(c.entries, c.entries[1:])
		c.entries[len(c.entries)-1] = entry
	}
	c.mu.Unlock()
}

// ApplyReplicatedEntry idempotently applies a CDC entry from a primary node onto a replica engine.
func (e *Engine) ApplyReplicatedEntry(entry CDCEntry, clock *Clock) error {
	for clock != nil && clock.Last() < entry.CommitTS {
		clock.Now()
	}
	s := StripeForKey(entry.TableID, entry.PKBytes)
	e.lockStripe(s)
	defer e.unlockStripe(s)

	e.stripeSeq[s].Add(1)
	defer e.stripeSeq[s].Add(1)

	var keyBuf [72]byte
	k := EncodeTableRowKeyInto(keyBuf[:0], entry.TableID, entry.PKBytes, entry.CommitTS)
	val := entry.Payload
	if entry.IsDelete {
		val = TombstoneValue
	}
	err := e.Set(k, val)
	if err == nil {
		epoch := e.tableEpoch[entry.TableID&4095].Load()
		e.rowCache.Put(entry.TableID, entry.PKBytes, entry.CommitTS, epoch, val, entry.IsDelete, true)
		e.noteTableWrite(entry.TableID, entry.CommitTS)
		e.recordCDC(entry.TableID, entry.PKBytes, val, entry.IsDelete, entry.CommitTS)
	}
	return err
}
