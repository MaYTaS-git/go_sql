package storage

import "time"

const hlcLogicalMask = (uint64(1) << 20) - 1

// EnableHLC switches this clock into distributed Hybrid Logical Clock mode:
// (UnixMilli << 20) | logical20, preserving strict causal ordering across cluster nodes.
func (c *Clock) EnableHLC() {
	if c == nil {
		return
	}
	c.AdvanceTo(uint64(time.Now().UnixMilli()) << 20)
	c.hlcMode.Store(true)
}

// ObserveHLC updates the clock upon receiving a remote node's HLC timestamp.
func (c *Clock) ObserveHLC(remoteTS uint64) uint64 {
	phys := uint64(time.Now().UnixMilli()) << 20
	for {
		cur := c.lastTS.Load()
		curPhys := cur & ^hlcLogicalMask
		remPhys := remoteTS & ^hlcLogicalMask
		maxPhys := curPhys
		if remPhys > maxPhys {
			maxPhys = remPhys
		}
		if phys > maxPhys {
			maxPhys = phys
		}
		var next uint64
		if maxPhys == curPhys && maxPhys == remPhys {
			if cur >= remoteTS {
				next = cur + 1
			} else {
				next = remoteTS + 1
			}
		} else if maxPhys == curPhys {
			next = cur + 1
		} else if maxPhys == remPhys {
			next = remoteTS + 1
		} else {
			next = phys
		}
		if c.lastTS.CompareAndSwap(cur, next) {
			return next
		}
	}
}

func (c *Clock) hlcNow() uint64 {
	phys := uint64(time.Now().UnixMilli()) << 20
	for {
		cur := c.lastTS.Load()
		curPhys := cur & ^hlcLogicalMask
		var next uint64
		if phys > curPhys {
			next = phys
		} else {
			next = cur + 1
		}
		if c.lastTS.CompareAndSwap(cur, next) {
			return next
		}
	}
}
