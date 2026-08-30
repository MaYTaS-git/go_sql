package storage

import (
	"fmt"
	"io"
	"path/filepath"
	"sync"

	"github.com/cockroachdb/pebble"
	"gosql/pkg/util"
)

// Engine wraps the Pebble LSM storage engine.
type Engine struct {
	db      *pebble.DB
	cache   *pebble.Cache
	syncWAL bool
	mu      sync.RWMutex
	closed  bool
}

// OpenEngine initializes a new Pebble storage instance.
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
		Cache:        cache,
		MaxOpenFiles: maxOpenFiles,
	}
	opts.EnsureDefaults()

	db, err := pebble.Open(cleanDir, opts)
	if err != nil {
		cache.Unref()
		return nil, fmt.Errorf("failed to open pebble db at %s: %w", cleanDir, err)
	}

	return &Engine{
		db:      db,
		cache:   cache,
		syncWAL: syncWAL,
	}, nil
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

// Get retrieves the value for a given key.
func (e *Engine) Get(key []byte) ([]byte, io.Closer, error) {
	e.mu.RLock()
	defer e.mu.RUnlock()

	if e.closed {
		return nil, nil, fmt.Errorf("storage engine is closed")
	}

	val, closer, err := e.db.Get(key)
	if err == pebble.ErrNotFound {
		return nil, nil, nil
	}
	return val, closer, err
}

// Set stores a key-value pair.
func (e *Engine) Set(key, value []byte) error {
	e.mu.RLock()
	defer e.mu.RUnlock()

	if e.closed {
		return fmt.Errorf("storage engine is closed")
	}

	writeOpts := pebble.NoSync
	if e.syncWAL {
		writeOpts = pebble.Sync
	}

	return e.db.Set(key, value, writeOpts)
}

// Delete removes a key.
func (e *Engine) Delete(key []byte) error {
	e.mu.RLock()
	defer e.mu.RUnlock()

	if e.closed {
		return fmt.Errorf("storage engine is closed")
	}

	writeOpts := pebble.NoSync
	if e.syncWAL {
		writeOpts = pebble.Sync
	}

	return e.db.Delete(key, writeOpts)
}

// ApplyBatch atomically writes a batch of operations.
func (e *Engine) ApplyBatch(batch *pebble.Batch) error {
	e.mu.RLock()
	defer e.mu.RUnlock()

	if e.closed {
		return fmt.Errorf("storage engine is closed")
	}

	writeOpts := pebble.NoSync
	if e.syncWAL {
		writeOpts = pebble.Sync
	}

	return batch.Commit(writeOpts)
}

// NewBatch returns a new Pebble write batch.
func (e *Engine) NewBatch() *pebble.Batch {
	return e.db.NewBatch()
}

// NewIter creates a new iterator with optional lower/upper bounds.
func (e *Engine) NewIter(opts *pebble.IterOptions) (*pebble.Iterator, error) {
	e.mu.RLock()
	defer e.mu.RUnlock()

	if e.closed {
		return nil, fmt.Errorf("storage engine is closed")
	}

	return e.db.NewIter(opts)
}
