package planner

import (
	"sync"
	"sync/atomic"

	"gosql/internal/sql/parser"
)

const numPlanShards = 32

type planSlot struct {
	key  string
	stmt parser.Statement
	ref  atomic.Bool
}

type planShard struct {
	mu      sync.RWMutex
	entries map[string]*planSlot
	ring    []*planSlot
	hand    int
}

// PlanCache caches parsed SQL AST statements across 32 lock-striped CLOCK RWMutex shards.
type PlanCache struct {
	shards [numPlanShards]planShard
	perCap int
}

// GlobalPlanCache is the shared query statement cache.
var GlobalPlanCache = NewPlanCache(4096)

// NewPlanCache creates a lock-striped query plan cache.
func NewPlanCache(capacity int) *PlanCache {
	perCap := capacity / numPlanShards
	if perCap < 32 {
		perCap = 32
	}
	c := &PlanCache{perCap: perCap}
	for i := range c.shards {
		c.shards[i].entries = make(map[string]*planSlot, perCap)
		c.shards[i].ring = make([]*planSlot, 0, perCap)
	}
	return c
}

func hashQuery32(q string) uint32 {
	var h uint32 = 2166136261
	for i := 0; i < len(q); i++ {
		h ^= uint32(q[i])
		h *= 16777619
	}
	return h
}

func hashBytes32(q []byte) uint32 {
	var h uint32 = 2166136261
	for _, b := range q {
		h ^= uint32(b)
		h *= 16777619
	}
	return h
}

// Get retrieves a cached AST statement under an RLock using second-chance CLOCK ref bits.
func (c *PlanCache) Get(query string) (parser.Statement, bool) {
	sh := &c.shards[hashQuery32(query)&(numPlanShards-1)]
	sh.mu.RLock()
	slot, ok := sh.entries[query]
	if ok {
		if !slot.ref.Load() {
			slot.ref.Store(true)
		}
		stmt := slot.stmt
		sh.mu.RUnlock()
		return stmt, true
	}
	sh.mu.RUnlock()
	return nil, false
}

// GetBytes retrieves a cached AST statement from a byte slice without allocating a string.
func (c *PlanCache) GetBytes(query []byte) (parser.Statement, bool) {
	sh := &c.shards[hashBytes32(query)&(numPlanShards-1)]
	sh.mu.RLock()
	slot, ok := sh.entries[string(query)]
	if ok {
		if !slot.ref.Load() {
			slot.ref.Store(true)
		}
		stmt := slot.stmt
		sh.mu.RUnlock()
		return stmt, true
	}
	sh.mu.RUnlock()
	return nil, false
}

// Put stores a parsed statement using per-shard 2-chance CLOCK replacement.
func (c *PlanCache) Put(query string, stmt parser.Statement) {
	sh := &c.shards[hashQuery32(query)&(numPlanShards-1)]
	sh.mu.Lock()
	if slot, exists := sh.entries[query]; exists {
		slot.stmt = stmt
		slot.ref.Store(true)
		sh.mu.Unlock()
		return
	}
	if len(sh.ring) < c.perCap {
		slot := &planSlot{key: query, stmt: stmt}
		slot.ref.Store(true)
		sh.ring = append(sh.ring, slot)
		sh.entries[query] = slot
		sh.mu.Unlock()
		return
	}
	for {
		slot := sh.ring[sh.hand]
		sh.hand++
		if sh.hand == len(sh.ring) {
			sh.hand = 0
		}
		if slot.ref.Load() {
			slot.ref.Store(false)
			continue
		}
		delete(sh.entries, slot.key)
		slot.key = query
		slot.stmt = stmt
		slot.ref.Store(true)
		sh.entries[query] = slot
		break
	}
	sh.mu.Unlock()
}
