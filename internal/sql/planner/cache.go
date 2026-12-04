package planner

import (
	"sync"

	"gosql/internal/sql/parser"
)

const numPlanShards = 32

type planShard struct {
	mu      sync.RWMutex
	entries map[string]parser.Statement
	ring    []string
	nextIdx int
}

// PlanCache caches parsed SQL AST statements across 32 lock-striped RWMutex shards.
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
		c.shards[i].entries = make(map[string]parser.Statement, perCap)
		c.shards[i].ring = make([]string, 0, perCap)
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

// Get retrieves a cached AST statement under an RLock without mutating LRU pointers.
func (c *PlanCache) Get(query string) (parser.Statement, bool) {
	sh := &c.shards[hashQuery32(query)&(numPlanShards-1)]
	sh.mu.RLock()
	stmt, ok := sh.entries[query]
	sh.mu.RUnlock()
	return stmt, ok
}

// GetBytes retrieves a cached AST statement from a byte slice without allocating a string.
func (c *PlanCache) GetBytes(query []byte) (parser.Statement, bool) {
	sh := &c.shards[hashBytes32(query)&(numPlanShards-1)]
	sh.mu.RLock()
	stmt, ok := sh.entries[string(query)]
	sh.mu.RUnlock()
	return stmt, ok
}

// Put stores a parsed statement using bounded per-shard ring eviction.
func (c *PlanCache) Put(query string, stmt parser.Statement) {
	sh := &c.shards[hashQuery32(query)&(numPlanShards-1)]
	sh.mu.Lock()
	if _, exists := sh.entries[query]; exists {
		sh.entries[query] = stmt
		sh.mu.Unlock()
		return
	}
	if len(sh.ring) < c.perCap {
		sh.ring = append(sh.ring, query)
	} else {
		oldKey := sh.ring[sh.nextIdx]
		delete(sh.entries, oldKey)
		sh.ring[sh.nextIdx] = query
		sh.nextIdx = (sh.nextIdx + 1) % c.perCap
	}
	sh.entries[query] = stmt
	sh.mu.Unlock()
}
