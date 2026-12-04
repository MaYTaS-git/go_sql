package storage

import (
	"bytes"
	"encoding/binary"
	"sync"

	"github.com/cockroachdb/pebble"
)

// GetRawRowInto retrieves the visible row payload at readTS using the MVCC point cache when possible.
func (e *Engine) GetRawRowInto(tableID uint32, pkBytes []byte, readTS uint64, dst []byte) ([]byte, bool, error) {
	epoch := e.tableEpoch[tableID&4095].Load()
	if out, found, hit := e.rowCache.Get(tableID, pkBytes, readTS, epoch, dst); hit {
		return out, found, nil
	}

	s := StripeForKey(tableID, pkBytes)
	seq1 := e.stripeSeq[s].Load()

	var prefixBuf [64]byte
	var upperBuf [64]byte
	var seekBuf [72]byte
	prefix := EncodeRowPrefixInto(prefixBuf[:0], tableID, pkBytes)
	upper := PrefixUpperBoundInto(upperBuf[:0], prefix)

	iter, err := e.NewIter(&pebble.IterOptions{
		LowerBound: prefix,
		UpperBound: upper,
	})
	if err != nil {
		return nil, false, err
	}
	defer iter.Close()

	seekKey := EncodeTableRowKeyInto(seekBuf[:0], tableID, pkBytes, readTS)
	if !iter.SeekGE(seekKey) {
		if seq1&1 == 0 && e.stripeSeq[s].Load() == seq1 && !iter.First() {
			e.rowCache.Put(tableID, pkBytes, 0, epoch, nil, true, true)
		}
		return nil, false, nil
	}

	val := iter.Value()
	recTS, tsErr := ExtractTimestampFromKey(iter.Key())
	isTombstone := len(val) == 1 && val[0] == TagTombstone
	if tsErr == nil && seq1&1 == 0 && e.stripeSeq[s].Load() == seq1 {
		e.rowCache.Put(tableID, pkBytes, recTS, epoch, val, isTombstone, true)
	}
	if isTombstone {
		return nil, false, nil
	}
	return append(dst[:0], val...), true, nil
}

// PutCommittedRow atomically commits a single non-indexed row directly to Pebble and updates rowCache.
func (e *Engine) PutCommittedRow(tableID uint32, pkBytes, payload []byte, clock *Clock) error {
	s := StripeForKey(tableID, pkBytes)
	e.lockStripe(s)
	err := e.writeCommittedRowLocked(s, tableID, pkBytes, payload, false, clock)
	e.unlockStripe(s)
	return err
}

// PutCommittedRowIfAbsent atomically checks primary key non-existence and commits a new row under the stripe lock.
func (e *Engine) PutCommittedRowIfAbsent(tableID uint32, pkBytes, payload []byte, clock *Clock) error {
	s := StripeForKey(tableID, pkBytes)
	e.lockStripe(s)
	if _, found, err := e.GetRawRowInto(tableID, pkBytes, clock.Last(), nil); err != nil {
		e.unlockStripe(s)
		return err
	} else if found {
		e.unlockStripe(s)
		return ErrDuplicateKey
	}
	err := e.writeCommittedRowLocked(s, tableID, pkBytes, payload, false, clock)
	e.unlockStripe(s)
	return err
}

// DeleteCommittedRowIfExists atomically checks primary key existence and commits a tombstone under the stripe lock.
func (e *Engine) DeleteCommittedRowIfExists(tableID uint32, pkBytes []byte, clock *Clock) (bool, error) {
	s := StripeForKey(tableID, pkBytes)
	e.lockStripe(s)
	if _, found, err := e.GetRawRowInto(tableID, pkBytes, clock.Last(), nil); err != nil {
		e.unlockStripe(s)
		return false, err
	} else if !found {
		e.unlockStripe(s)
		return false, nil
	}
	err := e.writeCommittedRowLocked(s, tableID, pkBytes, TombstoneValue, true, clock)
	e.unlockStripe(s)
	return err == nil, err
}

func (e *Engine) writeCommittedRowLocked(s uint32, tableID uint32, pkBytes, val []byte, deleted bool, clock *Clock) error {
	e.stripeSeq[s].Add(1)
	commitTS := clock.Now()
	var keyBuf [72]byte
	k := EncodeTableRowKeyInto(keyBuf[:0], tableID, pkBytes, commitTS)
	err := e.Set(k, val)
	if err == nil {
		epoch := e.tableEpoch[tableID&4095].Load()
		e.rowCache.Put(tableID, pkBytes, commitTS, epoch, val, deleted, false)
	}
	e.stripeSeq[s].Add(1)
	return err
}

type cacheSlot struct {
	hash    uint64
	tableID uint32
	epoch   uint32
	ts      uint64
	pkLen   uint16
	valLen  uint16
	deleted bool
	valid   bool
	pk      [32]byte
	val     [128]byte
}

type rowCacheShard struct {
	mu    sync.RWMutex
	slots []cacheSlot
	mask  uint64
}

// shardedRowCache is a bounded direct-mapped MVCC-safe row cache stored value-inline to avoid GC scans.
type shardedRowCache struct {
	shards [64]rowCacheShard
}

func newShardedRowCache(totalSlots int) *shardedRowCache {
	perShard := totalSlots / 64
	if perShard < 32 {
		perShard = 32
	}
	// Round down/up to power of two for mask
	sz := 32
	for sz*2 <= perShard {
		sz *= 2
	}
	c := &shardedRowCache{}
	for i := range c.shards {
		c.shards[i].slots = make([]cacheSlot, sz)
		c.shards[i].mask = uint64(sz - 1)
	}
	return c
}

func hashRowKey64(tableID uint32, pk []byte) uint64 {
	const offset64 = 14695981039346656037
	const prime64 = 1099511628211
	h := uint64(offset64)
	h ^= uint64(tableID)
	h *= prime64
	for _, b := range pk {
		h ^= uint64(b)
		h *= prime64
	}
	return h
}

func (c *shardedRowCache) Get(tableID uint32, pk []byte, readTS uint64, epoch uint32, dst []byte) (out []byte, found bool, hit bool) {
	if c == nil || len(pk) > 32 {
		return nil, false, false
	}
	h := hashRowKey64(tableID, pk)
	sh := &c.shards[h&63]
	sh.mu.RLock()
	sl := &sh.slots[(h>>6)&sh.mask]
	if sl.valid && sl.hash == h && sl.tableID == tableID && sl.epoch == epoch && int(sl.pkLen) == len(pk) &&
		sl.ts <= readTS && bytes.Equal(sl.pk[:sl.pkLen], pk) {
		if sl.deleted {
			sh.mu.RUnlock()
			return nil, false, true
		}
		out = append(dst[:0], sl.val[:sl.valLen]...)
		sh.mu.RUnlock()
		return out, true, true
	}
	sh.mu.RUnlock()
	return nil, false, false
}

func (c *shardedRowCache) Put(tableID uint32, pk []byte, ts uint64, epoch uint32, payload []byte, deleted bool, ifNewerOnly bool) {
	if c == nil || len(pk) > 32 || (!deleted && len(payload) > 128) {
		if c != nil && len(pk) <= 32 {
			// Invalidate oversized payload slot so stale cached value isn't served
			c.invalidate(tableID, pk)
		}
		return
	}
	h := hashRowKey64(tableID, pk)
	sh := &c.shards[h&63]
	sh.mu.Lock()
	sl := &sh.slots[(h>>6)&sh.mask]
	if ifNewerOnly && sl.valid && sl.hash == h && sl.tableID == tableID && sl.epoch == epoch &&
		int(sl.pkLen) == len(pk) && bytes.Equal(sl.pk[:sl.pkLen], pk) && sl.ts >= ts {
		sh.mu.Unlock()
		return
	}
	sl.hash = h
	sl.tableID = tableID
	sl.epoch = epoch
	sl.ts = ts
	sl.pkLen = uint16(len(pk))
	sl.deleted = deleted
	sl.valid = true
	copy(sl.pk[:], pk)
	if !deleted {
		sl.valLen = uint16(len(payload))
		copy(sl.val[:], payload)
	} else {
		sl.valLen = 0
	}
	sh.mu.Unlock()
}

func (c *shardedRowCache) invalidate(tableID uint32, pk []byte) {
	h := hashRowKey64(tableID, pk)
	sh := &c.shards[h&63]
	sh.mu.Lock()
	sl := &sh.slots[(h>>6)&sh.mask]
	if sl.valid && sl.hash == h && sl.tableID == tableID && int(sl.pkLen) == len(pk) && bytes.Equal(sl.pk[:sl.pkLen], pk) {
		sl.valid = false
	}
	sh.mu.Unlock()
}

// decodeTableIDPrefix parses tableID from 't'/{tableID(4)}/0/... keys.
func decodeTableIDFromRowPrefix(key []byte) (uint32, []byte, bool) {
	if len(key) < 14 || key[0] != 't' || key[5] != 0 {
		return 0, nil, false
	}
	return binary.BigEndian.Uint32(key[1:5]), key[6 : len(key)-8], true
}
