package storage

import (
	"encoding/binary"
	"sync"
	"sync/atomic"

	"github.com/cockroachdb/pebble"
)

// CDCLog persists committed mutations in Pebble under prefix 'r'/0/{seq} with an in-memory hot tail cache.
type CDCLog struct {
	mu       sync.RWMutex
	ring     []CDCEntry
	ringHead int
	memCap   int
	cap      int
	minSeq   uint64
	nextSeq  atomic.Uint64
	notifyMu sync.Mutex
	notifyCh chan struct{}
}

func (c *CDCLog) ringAt(i int) CDCEntry {
	idx := c.ringHead + i
	if idx >= len(c.ring) {
		idx -= len(c.ring)
	}
	return c.ring[idx]
}

func (c *CDCLog) ringPush(e CDCEntry) {
	if c.memCap <= 0 {
		return
	}
	if len(c.ring) < c.memCap {
		c.ring = append(c.ring, e)
		return
	}
	c.ring[c.ringHead] = e
	c.ringHead++
	if c.ringHead == c.memCap {
		c.ringHead = 0
	}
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
		c.ring = tail
		c.ringHead = 0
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
