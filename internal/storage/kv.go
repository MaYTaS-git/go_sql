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
	"gosql/pkg/logger"
	"gosql/pkg/util"
)

type pebbleLogger struct{}

func (l *pebbleLogger) Infof(format string, args ...any) {
	logger.Debug("Pebble: "+format, args...)
}

func (l *pebbleLogger) Fatalf(format string, args ...any) {
	logger.Error("Pebble Fatal: "+format, args...)
}

// Engine wraps the Pebble LSM storage engine.
type Engine struct {
	db             *pebble.DB
	cache          *pebble.Cache
	syncWAL        atomic.Bool
	groupCommitUs  atomic.Int64
	stripes        [1024]sync.Mutex
	stripeSeq      [1024]atomic.Uint64
	tableEpoch     [4096]atomic.Uint32
	tableCommitSeq [4096]atomic.Uint64
	tableMaxTS     [4096]atomic.Uint64
	rowCache       *shardedRowCache
	cdc            *CDCLog
	gcMu           sync.Mutex
	gcActive       bool
	gcLastBatch    int
	gcPending      []*gcRequest
	mu             sync.RWMutex
	closed         bool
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
	opts := &pebble.Options{
		Cache:                       cache,
		MaxOpenFiles:                maxOpenFiles,
		MemTableSize:                64 << 20, // 64MB memtables for high write throughput
		MemTableStopWritesThreshold: 8,
		L0CompactionFileThreshold:   4,
		L0StopWritesThreshold:       12,
		Logger:                      &pebbleLogger{},
	}
	opts.EnsureDefaults()

	// Apply 10-bit Bloom Filters across LSM levels to accelerate point reads
	for i := range opts.Levels {
		opts.Levels[i].FilterPolicy = bloom.FilterPolicy(10)
		opts.Levels[i].BlockSize = 32 << 10 // 32 KB blocks
	}

	db, err := pebble.Open(cleanDir, opts)
	if err != nil {
		cache.Unref()
		return nil, fmt.Errorf("failed to open pebble db at %s: %w", cleanDir, err)
	}

	rcSlots := 4096
	if cacheSizeMB >= 256 {
		rcSlots = 65536
	}
	eng := &Engine{
		db:       db,
		cache:    cache,
		rowCache: newShardedRowCache(rcSlots, cacheSizeMB),
	}
	eng.syncWAL.Store(syncWAL)
	return eng, nil
}

// OpenMemEngine initializes a 100% pure in-memory Pebble storage instance without disk dependency.
func OpenMemEngine(cacheSizeMB int) (*Engine, error) {
	memFS := vfs.NewMem()
	cache := pebble.NewCache(int64(cacheSizeMB) * 1024 * 1024)
	opts := &pebble.Options{
		FS:                          memFS,
		Cache:                       cache,
		MemTableSize:                64 << 20,
		MemTableStopWritesThreshold: 8,
		L0CompactionFileThreshold:   4,
		L0StopWritesThreshold:       12,
		Logger:                      &pebbleLogger{},
	}
	opts.EnsureDefaults()

	for i := range opts.Levels {
		opts.Levels[i].FilterPolicy = bloom.FilterPolicy(10)
		opts.Levels[i].BlockSize = 32 << 10
	}

	db, err := pebble.Open("", opts)
	if err != nil {
		cache.Unref()
		return nil, fmt.Errorf("failed to open in-memory pebble db: %w", err)
	}

	rcSlots := 4096
	if cacheSizeMB >= 256 {
		rcSlots = 65536
	}
	eng := &Engine{
		db:       db,
		cache:    cache,
		rowCache: newShardedRowCache(rcSlots, cacheSizeMB),
	}
	eng.syncWAL.Store(false)
	return eng, nil
}

// SetSyncWAL updates synchronous WAL flushing mode at runtime.
func (e *Engine) SetSyncWAL(enabled bool) {
	e.syncWAL.Store(enabled)
}

// SyncWAL returns the active synchronous WAL flushing setting.
func (e *Engine) SyncWAL() bool {
	return e.syncWAL.Load()
}

// lockStripe locks a deterministic mutex stripe for key concurrency control.
func (e *Engine) lockStripe(idx uint32) {
	e.stripes[idx&1023].Lock()
}

func (e *Engine) unlockStripe(idx uint32) {
	e.stripes[idx&1023].Unlock()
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
	return e.db.Set(key, value, opts)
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
		e.tableEpoch[tid&4095].Add(1)
		e.tableCommitSeq[tid&4095].Add(1)
	}
	return e.db.DeleteRange(start, end, opts)
}

// CompactAll triggers full LSM compaction across the keyspace.
func (e *Engine) CompactAll() error {
	e.mu.RLock()
	defer e.mu.RUnlock()

	if e.closed {
		return fmt.Errorf("storage engine is closed")
	}
	return e.db.Compact([]byte{0x00}, []byte{0xFF}, true)
}

// Flush flushes active memtables to SSTables on disk.
func (e *Engine) Flush() error {
	e.mu.RLock()
	defer e.mu.RUnlock()

	if e.closed {
		return fmt.Errorf("storage engine is closed")
	}
	return e.db.Flush()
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

// NewIndexedBatch creates a readable/iterable write batch for intra-txn visibility.
func (e *Engine) NewIndexedBatch() *pebble.Batch {
	e.mu.RLock()
	defer e.mu.RUnlock()

	if e.closed {
		return nil
	}
	return e.db.NewIndexedBatch()
}
