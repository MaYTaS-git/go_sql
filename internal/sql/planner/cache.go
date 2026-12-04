package planner

import (
	"container/list"
	"sync"

	"gosql/internal/sql/parser"
)

type cacheItem struct {
	key  string
	stmt parser.Statement
}

// PlanCache caches parsed SQL AST statements using an O(1) LRU cache.
type PlanCache struct {
	mu       sync.Mutex
	capacity int
	entries  map[string]*list.Element
	lru      *list.List
}

// GlobalPlanCache is the shared query statement cache.
var GlobalPlanCache = NewPlanCache(4096)

// NewPlanCache creates an LRU query plan cache.
func NewPlanCache(capacity int) *PlanCache {
	if capacity <= 0 {
		capacity = 1024
	}
	return &PlanCache{
		capacity: capacity,
		entries:  make(map[string]*list.Element, capacity),
		lru:      list.New(),
	}
}

// Get retrieves a cached AST statement and promotes it to MRU.
func (c *PlanCache) Get(query string) (parser.Statement, bool) {
	c.mu.Lock()
	defer c.mu.Unlock()
	elem, ok := c.entries[query]
	if !ok {
		return nil, false
	}
	c.lru.MoveToFront(elem)
	return elem.Value.(*cacheItem).stmt, true
}

// Put stores a parsed statement in the LRU cache.
func (c *PlanCache) Put(query string, stmt parser.Statement) {
	c.mu.Lock()
	defer c.mu.Unlock()

	if elem, exists := c.entries[query]; exists {
		c.lru.MoveToFront(elem)
		elem.Value.(*cacheItem).stmt = stmt
		return
	}

	if c.lru.Len() >= c.capacity {
		oldest := c.lru.Back()
		if oldest != nil {
			c.lru.Remove(oldest)
			delete(c.entries, oldest.Value.(*cacheItem).key)
		}
	}

	elem := c.lru.PushFront(&cacheItem{key: query, stmt: stmt})
	c.entries[query] = elem
}
