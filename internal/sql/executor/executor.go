package executor

import (
	"gosql/internal/catalog"
)

// Executor is the interface implemented by all vectorized physical operators.
type Executor interface {
	// Init initializes or resets the operator before iteration.
	Init() error

	// Next produces the next batch of rows (up to 1024). Returns (nil, nil) when exhausted.
	Next() (*BatchChunk, error)

	// Close releases resources and returns chunks to pools.
	Close() error

	// Schema returns the output column definitions.
	Schema() []catalog.Column
}
