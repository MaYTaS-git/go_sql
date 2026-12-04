package storage

import (
	"bytes"
	"encoding/binary"
	"sync"

	"github.com/cockroachdb/pebble"
)

const (
	rowCacheWays       = 4
	maxCachedPayloadSz = 2048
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
	err := e.commitSingleKey(k, val)
	if err == nil {
		epoch := e.tableEpoch[tableID&4095].Load()
		e.rowCache.Put(tableID, pkBytes, commitTS, epoch, val, deleted, false)
		e.noteTableWrite(tableID, commitTS)
		e.recordCDC(tableID, pkBytes, val, deleted, commitTS)
	}
	e.stripeSeq[s].Add(1)
	return err
}

type cacheSlot struct {
	hash    uint64
	ringPos uint64
	ts      uint64
	tableID uint32
	epoch   uint32
	tick    uint32
	pkLen   uint16
	valLen  uint16
	deleted bool
	valid   bool
	pk      [32]byte
}

type cacheBucket struct {
	ways [rowCacheWays]cacheSlot
}

type rowCacheShard struct {
	mu       sync.RWMutex
	buckets  []cacheBucket
	mask     uint64
	slab     []byte
	ringHead uint64
	clock    uint32
}

// shardedRowCache is a 4-way set-associative MVCC-safe row cache backed by GC-free shard slab rings.
type shardedRowCache struct {
	shards [64]rowCacheShard
}

func newShardedRowCache(totalSlots, cacheSizeMB int) *shardedRowCache {
	perShardBuckets := (totalSlots / 64) / rowCacheWays
	if perShardBuckets < 16 {
		perShardBuckets = 16
	}
	sz := 16
	for sz*2 <= perShardBuckets {
		sz *= 2
	}
	slabCap := 128 << 10
	if cacheSizeMB >= 256 {
		slabCap = 512 << 10
	}
	c := &shardedRowCache{}
	for i := range c.shards {
		c.shards[i].buckets = make([]cacheBucket, sz)
		c.shards[i].mask = uint64(sz - 1)
		c.shards[i].slab = make([]byte, slabCap)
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
	b := &sh.buckets[(h>>6)&sh.mask]
	slabCap := uint64(len(sh.slab))
	for i := range b.ways {
		sl := &b.ways[i]
		if sl.valid && sl.hash == h && sl.tableID == tableID && sl.epoch == epoch &&
			int(sl.pkLen) == len(pk) && sl.ts <= readTS && bytes.Equal(sl.pk[:sl.pkLen], pk) {
			if sl.deleted {
				sh.mu.RUnlock()
				return nil, false, true
			}
			if sh.ringHead-sl.ringPos <= slabCap {
				off := int(sl.ringPos % slabCap)
				if off+int(sl.valLen) <= len(sh.slab) {
					out = append(dst[:0], sh.slab[off:off+int(sl.valLen)]...)
					sh.mu.RUnlock()
					return out, true, true
				}
			}
		}
	}
	sh.mu.RUnlock()
	return nil, false, false
}

func (c *shardedRowCache) Put(tableID uint32, pk []byte, ts uint64, epoch uint32, payload []byte, deleted bool, ifNewerOnly bool) {
	if c == nil || len(pk) > 32 || (!deleted && len(payload) > maxCachedPayloadSz) {
		if c != nil && len(pk) <= 32 {
			c.invalidate(tableID, pk)
		}
		return
	}
	h := hashRowKey64(tableID, pk)
	sh := &c.shards[h&63]
	sh.mu.Lock()
	sh.clock++
	b := &sh.buckets[(h>>6)&sh.mask]

	targetIdx := -1
	victimIdx := 0
	minTick := ^uint32(0)
	for i := range b.ways {
		sl := &b.ways[i]
		if sl.valid && sl.hash == h && sl.tableID == tableID && int(sl.pkLen) == len(pk) && bytes.Equal(sl.pk[:sl.pkLen], pk) {
			if ifNewerOnly && sl.epoch == epoch && sl.ts >= ts {
				sh.mu.Unlock()
				return
			}
			targetIdx = i
			break
		}
		if !sl.valid && targetIdx < 0 {
			targetIdx = i
		} else if sl.tick < minTick {
			minTick = sl.tick
			victimIdx = i
		}
	}
	if targetIdx < 0 {
		targetIdx = victimIdx
	}
	sl := &b.ways[targetIdx]
	sl.hash = h
	sl.tableID = tableID
	sl.epoch = epoch
	sl.ts = ts
	sl.tick = sh.clock
	sl.pkLen = uint16(len(pk))
	sl.deleted = deleted
	sl.valid = true
	copy(sl.pk[:], pk)
	if !deleted && len(payload) > 0 {
		slabCap := uint64(len(sh.slab))
		rem := slabCap - (sh.ringHead % slabCap)
		if uint64(len(payload)) > rem {
			sh.ringHead += rem
		}
		pos := sh.ringHead
		off := int(pos % slabCap)
		copy(sh.slab[off:off+len(payload)], payload)
		sh.ringHead = pos + uint64(len(payload))
		sl.ringPos = pos
		sl.valLen = uint16(len(payload))
	} else {
		sl.ringPos = sh.ringHead
		sl.valLen = 0
	}
	sh.mu.Unlock()
}

func (c *shardedRowCache) invalidate(tableID uint32, pk []byte) {
	h := hashRowKey64(tableID, pk)
	sh := &c.shards[h&63]
	sh.mu.Lock()
	b := &sh.buckets[(h>>6)&sh.mask]
	for i := range b.ways {
		sl := &b.ways[i]
		if sl.valid && sl.hash == h && sl.tableID == tableID && int(sl.pkLen) == len(pk) && bytes.Equal(sl.pk[:sl.pkLen], pk) {
			sl.valid = false
		}
	}
	sh.mu.Unlock()
}

func decodeTableIDFromRowPrefix(key []byte) (uint32, []byte, bool) {
	if len(key) < 14 || key[0] != 't' || key[5] != 0 {
		return 0, nil, false
	}
	return binary.BigEndian.Uint32(key[1:5]), key[6 : len(key)-8], true
}
