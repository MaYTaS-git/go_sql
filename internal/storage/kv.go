package storage

import (
	"fmt"
	"io"
	"path/filepath"
	"sync"
	"sync/atomic"

	"github.com/cockroachdb/pebble"
	"github.com/cockroachdb/pebble/bloom"
	"github.com/cockroachdb/pebble/vfs"
	"gosql/pkg/util"
)

var nextEngineID atomic.Uint64

type tpcLockShard struct {
	mu sync.Mutex
	m  map[string]string
	_  [48]byte
}

// Engine wraps the Pebble LSM storage engine.
type Engine struct {
	id            uint64
	db            *pebble.DB
	cache         *pebble.Cache
	isMem         bool
	syncWAL       atomic.Bool
	groupCommitUs atomic.Int64
	stripes       [numLockStripes]paddedStripe
	tblFast       [4096]atomic.Pointer[tableState]
	tblOverMu     sync.RWMutex
	tblOver       map[uint32]*tableState
	hasTblOver    atomic.Bool
	maxSeenTS     atomic.Uint64
	colPersistMu  sync.Mutex
	expMu         sync.Mutex
	expReads      map[uint64]uint64
	rowCache        *shardedRowCache
	cdc             *CDCLog
	readOnlyReplica atomic.Bool
	replHook        atomic.Pointer[func(uint32, bool)]
	tpcShards       [64]tpcLockShard
	gcMu            sync.Mutex
	gcActive      bool
	gcLastBatch   int
	gcPending     []*gcRequest
	gcFlushBuf    []*gcRequest
	mu            sync.RWMutex
	closed        bool
}

// OpenEngine initializes a new Pebble storage instance with tuned performance options.
func OpenEngine(dataDir string, cacheSizeMB int, maxOpenFiles int, syncWAL bool) (*Engine, error) {
	cleanDir := filepath.Clean(dataDir)
	if abs, err := filepath.Abs(cleanDir); err == nil {
		cleanDir = abs
	}

	if err := util.EnsureDir(cleanDir); err != nil {
		return nil, fmt.Errorf("failed to ensure data dir %s: %w", cleanDir, err)
	}

	cache := pebble.NewCache(int64(cacheSizeMB) * 1024 * 1024)
	opts := buildPebbleOptions(cache, nil, maxOpenFiles, false)

	db, err := pebble.Open(cleanDir, opts)
	if err != nil {
		cache.Unref()
		return nil, fmt.Errorf("failed to open pebble db at %s: %w", cleanDir, err)
	}

	eng := newEngineInstance(db, cache, cacheSizeMB, syncWAL)
	eng.restoreColSnapsOnOpen()
	return eng, nil
}

// OpenMemEngine initializes a 100% pure in-memory Pebble storage instance without disk dependency.
func OpenMemEngine(cacheSizeMB int) (*Engine, error) {
	memFS := vfs.NewMem()
	cache := pebble.NewCache(int64(cacheSizeMB) * 1024 * 1024)
	opts := buildPebbleOptions(cache, memFS, 500, true)

	db, err := pebble.Open("", opts)
	if err != nil {
		cache.Unref()
		return nil, fmt.Errorf("failed to open in-memory pebble db: %w", err)
	}

	eng := newEngineInstance(db, cache, cacheSizeMB, false)
	eng.isMem = true
	return eng, nil
}

func buildPebbleOptions(cache *pebble.Cache, fs vfs.FS, maxOpenFiles int, disableWAL bool) *pebble.Options {
	opts := &pebble.Options{
		FS:                          fs,
		Cache:                       cache,
		MaxOpenFiles:                maxOpenFiles,
		MemTableSize:                64 << 20, // 64MB memtables for high write throughput
		MemTableStopWritesThreshold: 8,
		L0CompactionFileThreshold:   4,
		L0StopWritesThreshold:       12,
		DisableWAL:                  disableWAL,
		MaxConcurrentCompactions:    func() int { return 4 },
		Logger:                      &pebbleLogger{},
	}
	opts.EnsureDefaults()

	// Apply 10-bit Bloom Filters across LSM levels and skip compression on hot L0/L1 levels.
	for i := range opts.Levels {
		opts.Levels[i].FilterPolicy = bloom.FilterPolicy(10)
		opts.Levels[i].BlockSize = 32 << 10
		if i <= 1 {
			opts.Levels[i].Compression = pebble.NoCompression
		}
	}
	return opts
}

func newEngineInstance(db *pebble.DB, cache *pebble.Cache, cacheSizeMB int, syncWAL bool) *Engine {
	rcSlots := 16384
	switch {
	case cacheSizeMB >= 1024:
		rcSlots = 1048576
	case cacheSizeMB >= 512:
		rcSlots = 524288
	case cacheSizeMB >= 256:
		rcSlots = 262144
	case cacheSizeMB > 64:
		rcSlots = 65536
	}
	eng := &Engine{
		id:       nextEngineID.Add(1),
		db:       db,
		cache:    cache,
		rowCache: newShardedRowCache(rcSlots, cacheSizeMB),
	}
	eng.syncWAL.Store(syncWAL)
	return eng
}

// Close gracefully flushes and shuts down the storage engine.
func (e *Engine) Close() error {
	e.mu.Lock()
	defer e.mu.Unlock()

	if e.closed {
		return nil
	}
	e.closed = true

	var err error
	if e.db != nil {
		err = e.db.Close()
	}
	if e.cache != nil {
		e.cache.Unref()
	}
	return err
}

// Get retrieves a key from Pebble storage.
func (e *Engine) Get(key []byte) ([]byte, io.Closer, error) {
	e.mu.RLock()
	defer e.mu.RUnlock()

	if e.closed {
		return nil, nil, fmt.Errorf("storage engine is closed")
	}
	return e.db.Get(key)
}

// Set writes a key-value pair to Pebble storage.
func (e *Engine) Set(key, value []byte) error {
	e.mu.RLock()
	defer e.mu.RUnlock()

	if e.closed {
		return fmt.Errorf("storage engine is closed")
	}

	opts := pebble.NoSync
	if e.syncWAL.Load() {
		opts = pebble.Sync
	}
	if err := e.db.Set(key, value, opts); err != nil {
		return err
	}
	if e.cdc != nil && len(key) > 0 && key[0] == '/' {
		e.recordCDCEntry(CDCEntry{Op: CDCOpMeta, PKBytes: key, Payload: value})
	}
	return nil
}

// Delete removes a key from Pebble storage.
func (e *Engine) Delete(key []byte) error {
	e.mu.RLock()
	defer e.mu.RUnlock()

	if e.closed {
		return fmt.Errorf("storage engine is closed")
	}

	opts := pebble.NoSync
	if e.syncWAL.Load() {
		opts = pebble.Sync
	}
	return e.db.Delete(key, opts)
}

// DeleteRange removes all keys in [start, end) atomically via a Pebble range tombstone.
func (e *Engine) DeleteRange(start, end []byte) error {
	e.mu.RLock()
	defer e.mu.RUnlock()

	if e.closed {
		return fmt.Errorf("storage engine is closed")
	}

	opts := pebble.NoSync
	if e.syncWAL.Load() {
		opts = pebble.Sync
	}
	if len(start) >= 5 && start[0] == 't' {
		// Bump table epoch so point cache entries for truncated/dropped tables are instantly invalidated
		tid := uint32(start[1])<<24 | uint32(start[2])<<16 | uint32(start[3])<<8 | uint32(start[4])
		e.markColSnapDirty(tid)
		e.resetPKGuard(tid)
		ts := e.getTableState(tid)
		ts.epoch.Add(1)
		ts.commitSeq.Add(1)
	}
	if err := e.db.DeleteRange(start, end, opts); err != nil {
		return err
	}
	if e.cdc != nil && len(start) > 0 && (start[0] == 't' || start[0] == 'i') {
		e.recordCDCEntry(CDCEntry{Op: CDCOpDeleteRange, PKBytes: start, Payload: end})
	}
	return nil
}

// NewIter creates a new range iterator over the Pebble storage.
func (e *Engine) NewIter(opts *pebble.IterOptions) (*pebble.Iterator, error) {
	e.mu.RLock()
	defer e.mu.RUnlock()

	if e.closed {
		return nil, fmt.Errorf("storage engine is closed")
	}
	return e.db.NewIter(opts)
}

// NewBatch creates a new atomic write batch.
func (e *Engine) NewBatch() *pebble.Batch {
	e.mu.RLock()
	defer e.mu.RUnlock()

	if e.closed {
		return nil
	}
	return e.db.NewBatch()
}

// NewBatchWithSize creates a new atomic write batch with a pre-sized internal buffer.
func (e *Engine) NewBatchWithSize(size int) *pebble.Batch {
	e.mu.RLock()
	defer e.mu.RUnlock()

	if e.closed {
		return nil
	}
	return e.db.NewBatchWithSize(size)
}

// NewIndexedBatch creates a readable/iterable write batch for intra-txn visibility.
func (e *Engine) NewIndexedBatch() *pebble.Batch {
	e.mu.RLock()
	defer e.mu.RUnlock()

	if e.closed {
		return nil
	}
	return e.db.NewIndexedBatch()
}
