package util

import (
	"bytes"
	"sync"
)

var (
	// BufferPool provides reusable bytes.Buffer instances.
	BufferPool = sync.Pool{
		New: func() any {
			return bytes.NewBuffer(make([]byte, 0, 1024))
		},
	}

	// ByteSlicePool provides reusable 4KB byte slices for IO/encoding.
	ByteSlicePool = sync.Pool{
		New: func() any {
			b := make([]byte, 4096)
			return &b
		},
	}

	// Int64SlicePool provides reusable int64 slices for vector operations (default batch 1024).
	Int64SlicePool = sync.Pool{
		New: func() any {
			s := make([]int64, 1024)
			return &s
		},
	}

	// Float64SlicePool provides reusable float64 slices for vector operations.
	Float64SlicePool = sync.Pool{
		New: func() any {
			s := make([]float64, 1024)
			return &s
		},
	}

	// BoolSlicePool provides reusable bool/null bitmap slices.
	BoolSlicePool = sync.Pool{
		New: func() any {
			s := make([]bool, 1024)
			return &s
		},
	}

	// Uint16SlicePool provides selection vectors for batch filtering.
	Uint16SlicePool = sync.Pool{
		New: func() any {
			s := make([]uint16, 1024)
			return &s
		},
	}
)

// GetBuffer gets a reset buffer from the pool.
func GetBuffer() *bytes.Buffer {
	buf := BufferPool.Get().(*bytes.Buffer)
	buf.Reset()
	return buf
}

// PutBuffer returns a buffer to the pool if it has not grown excessively.
func PutBuffer(buf *bytes.Buffer) {
	if buf == nil || buf.Cap() > 1024*1024 { // Drop oversized buffers > 1MB
		return
	}
	buf.Reset()
	BufferPool.Put(buf)
}
