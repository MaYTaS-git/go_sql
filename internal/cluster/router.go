package cluster

import (
	"fmt"
	"sort"
	"sync"
)

// ShardPlacement identifies the leader and replica node addresses owning a shard.
type ShardPlacement struct {
	ShardID  int
	Leader   string
	Replicas []string
}

type ringEntry struct {
	hash uint64
	node string
}

// ShardRouter implements consistent hashing and table+PK key routing across cluster nodes.
type ShardRouter struct {
	mu        sync.RWMutex
	numShards int
	vnodes    int
	nodes     []string
	ring      []ringEntry
}

// NewShardRouter initializes a consistent-hash shard router with numShards virtual partitions.
func NewShardRouter(numShards, vnodes int) *ShardRouter {
	if numShards <= 0 {
		numShards = 64
	}
	if vnodes <= 0 {
		vnodes = 32
	}
	return &ShardRouter{
		numShards: numShards,
		vnodes:    vnodes,
	}
}

// AddNode registers a cluster node onto the consistent hash ring.
func (r *ShardRouter) AddNode(addr string) {
	r.mu.Lock()
	defer r.mu.Unlock()
	for _, n := range r.nodes {
		if n == addr {
			return
		}
	}
	r.nodes = append(r.nodes, addr)
	for v := 0; v < r.vnodes; v++ {
		key := fmt.Sprintf("%s#%d", addr, v)
		r.ring = append(r.ring, ringEntry{hash: fnv64([]byte(key)), node: addr})
	}
	sort.Slice(r.ring, func(i, j int) bool { return r.ring[i].hash < r.ring[j].hash })
}

// RemoveNode removes a node from the consistent hash ring.
func (r *ShardRouter) RemoveNode(addr string) {
	r.mu.Lock()
	defer r.mu.Unlock()
	filteredNodes := r.nodes[:0]
	for _, n := range r.nodes {
		if n != addr {
			filteredNodes = append(filteredNodes, n)
		}
	}
	r.nodes = filteredNodes
	filteredRing := r.ring[:0]
	for _, e := range r.ring {
		if e.node != addr {
			filteredRing = append(filteredRing, e)
		}
	}
	r.ring = filteredRing
}

// Nodes returns a snapshot copy of all registered cluster node addresses.
func (r *ShardRouter) Nodes() []string {
	r.mu.RLock()
	out := append([]string(nil), r.nodes...)
	r.mu.RUnlock()
	return out
}

// RouteKey deterministically maps (tableID, pkBytes) to a shard ID and replica node placement.
func (r *ShardRouter) RouteKey(tableID uint32, pkBytes []byte, repFactor int) ShardPlacement {
	h := fnv64TableKey(tableID, pkBytes)
	shardID := int(h % uint64(r.numShards))

	r.mu.RLock()
	defer r.mu.RUnlock()
	if len(r.ring) == 0 || len(r.nodes) == 0 {
		return ShardPlacement{ShardID: shardID}
	}
	if repFactor <= 0 {
		repFactor = 1
	}
	if repFactor > len(r.nodes) {
		repFactor = len(r.nodes)
	}

	idx := sort.Search(len(r.ring), func(i int) bool { return r.ring[i].hash >= h })
	if idx == len(r.ring) {
		idx = 0
	}

	leader := r.ring[idx].node
	seen := map[string]struct{}{leader: {}}
	var replicas []string
	for off := 1; off < len(r.ring) && len(seen) < repFactor; off++ {
		cand := r.ring[(idx+off)%len(r.ring)].node
		if _, exists := seen[cand]; !exists {
			seen[cand] = struct{}{}
			replicas = append(replicas, cand)
		}
	}
	return ShardPlacement{
		ShardID:  shardID,
		Leader:   leader,
		Replicas: replicas,
	}
}

func fnv64TableKey(tableID uint32, pk []byte) uint64 {
	const offset64 = 14695981039346656037
	const prime64 = 1099511628211
	h := uint64(offset64)
	h ^= uint64(tableID)
	h *= prime64
	for _, b := range pk {
		h ^= uint64(b)
		h *= prime64
	}
	return mixHash64(h)
}

func fnv64(b []byte) uint64 {
	const offset64 = 14695981039346656037
	const prime64 = 1099511628211
	h := uint64(offset64)
	for _, c := range b {
		h ^= uint64(c)
		h *= prime64
	}
	return mixHash64(h)
}

func mixHash64(h uint64) uint64 {
	h ^= h >> 30
	h *= 0xbf58476d1ce4e5b9
	h ^= h >> 27
	h *= 0x94d049bb133111eb
	return h ^ (h >> 31)
}
