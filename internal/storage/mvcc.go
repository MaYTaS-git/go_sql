package storage

import (
	"sync/atomic"
	"time"
)

// Clock generates strictly monotonic MVCC timestamps.
type Clock struct {
	lastTS atomic.Uint64
}

// NewClock creates a new clock initialized with current epoch nanoseconds.
func NewClock() *Clock {
	c := &Clock{}
	now := uint64(time.Now().UnixNano())
	c.lastTS.Store(now)
	return c
}

// Now returns the next monotonic timestamp.
func (c *Clock) Now() uint64 {
	for {
		cur := c.lastTS.Load()
		now := uint64(time.Now().UnixNano())
		next := now
		if next <= cur {
			next = cur + 1
		}
		if c.lastTS.CompareAndSwap(cur, next) {
			return next
		}
	}
}

// IsVisible returns true if a record written at writeTS is visible to a reader at readTS.
func IsVisible(writeTS, readTS uint64) bool {
	return writeTS <= readTS
}
