package planner

import (
	"sync"

	"gosql/internal/sql/parser"
)

// PlanCache caches parsed SQL AST statements to eliminate repeated parsing overhead.
type PlanCache struct {
	mu       sync.RWMutex
	capacity int
	entries  map[string]parser.Statement
	keys     []string
}

// GlobalPlanCache is the shared query statement cache.
var GlobalPlanCache = NewPlanCache(1024)

// NewPlanCache creates an LRU query plan cache.
func NewPlanCache(capacity int) *PlanCache {
	return &PlanCache{
		capacity: capacity,
		entries:  make(map[string]parser.Statement),
		keys:     make([]string, 0, capacity),
	}
}

// Get retrieves a cached AST statement if present.
func (c *PlanCache) Get(query string) (parser.Statement, bool) {
	c.mu.RLock()
	stmt, ok := c.entries[query]
	c.mu.RUnlock()
	return stmt, ok
}

// Put stores a parsed statement in the cache.
func (c *PlanCache) Put(query string, stmt parser.Statement) {
	c.mu.Lock()
	defer c.mu.Unlock()

	if _, exists := c.entries[query]; exists {
		return
	}

	if len(c.keys) >= c.capacity {
		// Evict oldest
		oldest := c.keys[0]
		c.keys = c.keys[1:]
		delete(c.entries, oldest)
	}

	c.entries[query] = stmt
	c.keys = append(c.keys, query)
}
