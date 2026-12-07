package executor

import (
	"runtime"
	"sync/atomic"
)

var customParallelWorkers atomic.Int32

// SetParallelWorkers overrides the default GOMAXPROCS worker count (<=0 restores automatic sizing).
func SetParallelWorkers(n int) {
	if n < 0 {
		n = 0
	}
	customParallelWorkers.Store(int32(n))
}

func parallelWorkerCount(maxCap int) int {
	w := int(customParallelWorkers.Load())
	if w <= 0 {
		w = runtime.GOMAXPROCS(0)
	}
	if w < 1 {
		w = 1
	}
	if maxCap <= 0 || maxCap > 64 {
		maxCap = 64
	}
	if w > maxCap {
		w = maxCap
	}
	return w
}

func effectiveChunkWorkers(numChunks, workers int) int {
	if numChunks < 4 || workers <= 1 {
		return 1
	}
	half := numChunks / 2
	if half < workers {
		if half < 1 {
			return 1
		}
		return half
	}
	return workers
}
