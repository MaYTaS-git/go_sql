package storage

import (
	"bytes"
	"encoding/binary"
	"slices"
	"sync"

	"github.com/cockroachdb/pebble"
)

type iterScratch struct {
	opts    pebble.IterOptions
	loBuf   [128]byte
	hiBuf   [128]byte
	seekBuf [136]byte
}

var iterScratchPool = sync.Pool{
	New: func() any { return &iterScratch{} },
}

func (sc *iterScratch) release() {
	sc.opts.LowerBound = nil
	sc.opts.UpperBound = nil
	iterScratchPool.Put(sc)
}

type batchCacheScratch struct {
	hashes []uint64
	next   []int32
}

var batchPutPool sync.Pool

func (c *shardedRowCache) PutBatch(tableID uint32, ts uint64, epoch uint32, rows []BatchRow) {
	n := len(rows)
	if c == nil || n == 0 {
		return
	}
	if n == 1 {
		r := &rows[0]
		val := r.Payload
		if r.IsDelete {
			val = TombstoneValue
		}
		c.Put(tableID, r.PKBytes, ts, epoch, val, r.IsDelete, false)
		return
	}

	var head [rowCacheShards]int32
	for i := range head {
		head[i] = -1
	}
	var localHashes [256]uint64
	var localNext [256]int32
	var hashes []uint64
	var next []int32
	var pooled *batchCacheScratch
	if n <= len(localHashes) {
		hashes = localHashes[:n]
		next = localNext[:n]
	} else {
		sc, _ := batchPutPool.Get().(*batchCacheScratch)
		if sc == nil {
			sc = &batchCacheScratch{}
		}
		if cap(sc.hashes) < n {
			sc.hashes = make([]uint64, n)
			sc.next = make([]int32, n)
		} else {
			sc.hashes = sc.hashes[:n]
			sc.next = sc.next[:n]
		}
		pooled = sc
		hashes = sc.hashes
		next = sc.next
	}

	for i := n - 1; i >= 0; i-- {
		pk := rows[i].PKBytes
		if len(pk) > 32 {
			next[i] = -1
			continue
		}
		h := hashRowKey64(tableID, pk)
		hashes[i] = h
		shIdx := h & (rowCacheShards - 1)
		next[i] = head[shIdx]
		head[shIdx] = int32(i)
	}

	for shIdx := 0; shIdx < rowCacheShards; shIdx++ {
		idx := head[shIdx]
		if idx < 0 {
			continue
		}
		sh := &c.shards[shIdx]
		sh.mu.Lock()
		nowTick := sh.clock.Add(1)
		for idx >= 0 {
			r := &rows[idx]
			h := hashes[idx]
			if !r.IsDelete && len(r.Payload) > maxCachedPayloadSz {
				invalidateLocked(sh, h, tableID, r.PKBytes)
			} else {
				val := r.Payload
				if r.IsDelete {
					val = TombstoneValue
				}
				putSlotLocked(sh, h, tableID, ts, epoch, r.PKBytes, val, r.IsDelete, false, nowTick)
			}
			idx = next[idx]
		}
		sh.mu.Unlock()
	}

	if pooled != nil && cap(pooled.hashes) <= 65536 {
		batchPutPool.Put(pooled)
	}
}

func checkBatchUniqueOnly(rows []BatchRow) error {
	if len(rows) <= 1 {
		return nil
	}
	sorted := true
	for i := 1; i < len(rows); i++ {
		c := bytes.Compare(rows[i-1].PKBytes, rows[i].PKBytes)
		if c == 0 {
			return ErrDuplicateKey
		}
		if c > 0 {
			sorted = false
			break
		}
	}
	if sorted {
		return nil
	}
	var idxStack [64]int
	var idxs []int
	if len(rows) <= len(idxStack) {
		idxs = idxStack[:len(rows)]
	} else {
		idxs = make([]int, len(rows))
	}
	for i := range rows {
		idxs[i] = i
	}
	slices.SortFunc(idxs, func(a, b int) int {
		return bytes.Compare(rows[a].PKBytes, rows[b].PKBytes)
	})
	for k := 1; k < len(idxs); k++ {
		if bytes.Equal(rows[idxs[k-1]].PKBytes, rows[idxs[k]].PKBytes) {
			return ErrDuplicateKey
		}
	}
	return nil
}

// MaxTableInt64PK seeks the highest persisted 8-byte integer PK for tableID, if any.
func (e *Engine) MaxTableInt64PK(tableID uint32) (int64, bool) {
	if e == nil {
		return 0, false
	}
	sc := iterScratchPool.Get().(*iterScratch)
	sc.loBuf[0] = 't'
	binary.BigEndian.PutUint32(sc.loBuf[1:5], tableID)
	sc.loBuf[5] = 0
	sc.hiBuf[0] = 't'
	binary.BigEndian.PutUint32(sc.hiBuf[1:5], tableID)
	sc.hiBuf[5] = 1
	sc.opts.LowerBound = sc.loBuf[:6]
	sc.opts.UpperBound = sc.hiBuf[:6]
	iter, err := e.NewIter(&sc.opts)
	if err != nil {
		sc.release()
		return 0, false
	}
	defer func() {
		_ = iter.Close()
		sc.release()
	}()
	if !iter.Last() {
		return 0, false
	}
	key := iter.Key()
	if len(key) < 14 {
		return 0, false
	}
	pk := key[6 : len(key)-8]
	if len(pk) != 8 {
		return 0, false
	}
	v, _, err := DecodeInt64(pk)
	if err != nil {
		return 0, false
	}
	return v, true
}
