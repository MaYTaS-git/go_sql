package cluster

import (
	"slices"
	"sort"
	"strconv"
	"sync"
	"sync/atomic"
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

type routerSnap struct {
	nodes []string
	ring  []ringEntry
}

// ShardRouter implements consistent hashing and table+PK key routing across cluster nodes.
type ShardRouter struct {
	mu        sync.Mutex
	numShards int
	vnodes    int
	nodes     []string
	ring      []ringEntry
	snap      atomic.Pointer[routerSnap]
}

// NewShardRouter initializes a consistent-hash shard router with numShards virtual partitions.
func NewShardRouter(numShards, vnodes int) *ShardRouter {
	if numShards <= 0 {
		numShards = 64
	}
	if vnodes <= 0 {
		vnodes = 32
	}
	r := &ShardRouter{
		numShards: numShards,
		vnodes:    vnodes,
	}
	r.snap.Store(&routerSnap{})
	return r
}

func (r *ShardRouter) publishSnapLocked() {
	r.snap.Store(&routerSnap{
		nodes: append([]string(nil), r.nodes...),
		ring:  append([]ringEntry(nil), r.ring...),
	})
}

// AddNode registers a cluster node onto the consistent hash ring.
func (r *ShardRouter) AddNode(addr string) {
	r.mu.Lock()
	defer r.mu.Unlock()
	if slices.Contains(r.nodes, addr) {
		return
	}
	r.nodes = append(r.nodes, addr)
	var keyBuf [96]byte
	for v := 0; v < r.vnodes; v++ {
		kb := append(keyBuf[:0], addr...)
		kb = append(kb, '#')
		kb = strconv.AppendInt(kb, int64(v), 10)
		r.ring = append(r.ring, ringEntry{hash: fnv64(kb), node: addr})
	}
	slices.SortFunc(r.ring, func(a, b ringEntry) int {
		if a.hash < b.hash {
			return -1
		}
		if a.hash > b.hash {
			return 1
		}
		return 0
	})
	r.publishSnapLocked()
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
	r.publishSnapLocked()
}

// Nodes returns a snapshot copy of all registered cluster node addresses.
func (r *ShardRouter) Nodes() []string {
	s := r.snap.Load()
	return append([]string(nil), s.nodes...)
}

// RouteKey deterministically maps (tableID, pkBytes) to a shard ID and replica node placement.
func (r *ShardRouter) RouteKey(tableID uint32, pkBytes []byte, repFactor int) ShardPlacement {
	h := fnv64TableKey(tableID, pkBytes)
	shardID := int(h % uint64(r.numShards))

	s := r.snap.Load()
	if len(s.ring) == 0 || len(s.nodes) == 0 {
		return ShardPlacement{ShardID: shardID}
	}
	if repFactor <= 0 {
		repFactor = 1
	} else if repFactor > len(s.nodes) {
		repFactor = len(s.nodes)
	}

	idx := sort.Search(len(s.ring), func(i int) bool { return s.ring[i].hash >= h })
	if idx == len(s.ring) {
		idx = 0
	}

	leader := s.ring[idx].node
	if repFactor == 1 {
		return ShardPlacement{ShardID: shardID, Leader: leader}
	}
	var seenBuf [8]string
	seenSlice := append(seenBuf[:0], leader)
	var seenMap map[string]struct{}
	if repFactor > len(seenBuf) {
		seenMap = make(map[string]struct{}, repFactor)
		seenMap[leader] = struct{}{}
	}
	replicas := make([]string, 0, repFactor-1)
	for off := 1; off < len(s.ring) && len(replicas)+1 < repFactor; off++ {
		cand := s.ring[(idx+off)%len(s.ring)].node
		if seenMap != nil {
			if _, exists := seenMap[cand]; exists {
				continue
			}
			seenMap[cand] = struct{}{}
		} else {
			if slices.Contains(seenSlice, cand) {
				continue
			}
			seenSlice = append(seenSlice, cand)
		}
		replicas = append(replicas, cand)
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
