package storage

import (
	"errors"
	"sync/atomic"
	"time"
)

// ErrSerializationConflict indicates a concurrent write-write conflict under Snapshot Isolation (SQLSTATE 40001).
var ErrSerializationConflict = errors.New("could not serialize access due to concurrent update")

// ErrDuplicateKey indicates a primary key or unique constraint violation (SQLSTATE 23505).
var ErrDuplicateKey = errors.New("duplicate key value violates unique constraint")

// ErrReadOnlyReplica indicates a write was attempted on a read-only replica node (SQLSTATE 25006).
var ErrReadOnlyReplica = errors.New("cannot execute write transaction on a read-only replica")

// Clock generates strictly monotonic MVCC or Hybrid Logical Clock (HLC) timestamps.
type Clock struct {
	lastTS  atomic.Uint64
	hlcMode atomic.Bool
}

// NewClock creates a new clock initialized with current epoch nanoseconds.
func NewClock() *Clock {
	c := &Clock{}
	now := uint64(time.Now().UnixNano())
	c.lastTS.Store(now)
	return c
}

// Now returns the next strictly monotonic timestamp via a single atomic increment or HLC pack.
func (c *Clock) Now() uint64 {
	if !c.hlcMode.Load() {
		return c.lastTS.Add(1)
	}
	return c.hlcNow()
}

// Last returns the latest timestamp observed via an atomic load without contending on the cache line.
func (c *Clock) Last() uint64 {
	return c.lastTS.Load()
}

// AdvanceTo advances the clock so future Now() calls exceed minTS cleanly.
func (c *Clock) AdvanceTo(minTS uint64) {
	for {
		cur := c.lastTS.Load()
		if cur >= minTS || c.lastTS.CompareAndSwap(cur, minTS) {
			return
		}
	}
}

// IsVisible returns true if a record written at writeTS is visible to a reader at readTS.
func IsVisible(writeTS, readTS uint64) bool {
	return writeTS <= readTS
}
