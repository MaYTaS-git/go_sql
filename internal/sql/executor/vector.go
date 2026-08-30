package executor

import (
	"fmt"
	"sync"

	"gosql/internal/catalog"
)

// DefaultBatchSize is the standard number of rows per vectorized chunk.
const DefaultBatchSize = 1024

// ColumnVector represents a contiguous column of typed data.
type ColumnVector struct {
	Type     catalog.DataType
	Nulls    []bool
	Int64s   []int64
	Float64s []float64
	Strings  []string
	Bytes    [][]byte
	Bools    []bool
}

// EnsureCapacity allocates internal slices if needed.
func (cv *ColumnVector) EnsureCapacity(cap int) {
	if len(cv.Nulls) < cap {
		cv.Nulls = make([]bool, cap)
		cv.Int64s = make([]int64, cap)
		cv.Float64s = make([]float64, cap)
		cv.Strings = make([]string, cap)
		cv.Bytes = make([][]byte, cap)
		cv.Bools = make([]bool, cap)
	}
}

// Reset clears column vector data without deallocating slices.
func (cv *ColumnVector) Reset() {
	for i := range cv.Nulls {
		cv.Nulls[i] = false
		cv.Int64s[i] = 0
		cv.Float64s[i] = 0
		cv.Strings[i] = ""
		cv.Bytes[i] = nil
		cv.Bools[i] = false
	}
}

// BatchChunk represents a columnar batch of up to 1024 rows.
type BatchChunk struct {
	Capacity  int
	Length    int
	Columns   []ColumnVector
	SelVector []uint16 // Row indices when filtered
	HasSel    bool
}

// Reset resets chunk length and columns.
func (bc *BatchChunk) Reset() {
	bc.Length = 0
	bc.HasSel = false
	for i := range bc.Columns {
		bc.Columns[i].Reset()
	}
}

// AppendRow appends a single row of `any` values to the chunk.
func (bc *BatchChunk) AppendRow(vals []any) {
	idx := bc.Length
	for colIdx, v := range vals {
		if colIdx >= len(bc.Columns) {
			continue
		}
		cv := &bc.Columns[colIdx]
		if v == nil {
			cv.Nulls[idx] = true
			continue
		}
		cv.Nulls[idx] = false
		switch val := v.(type) {
		case bool:
			cv.Bools[idx] = val
			if cv.Type == catalog.TypeUnknown {
				cv.Type = catalog.TypeBool
			}
		case int:
			cv.Int64s[idx] = int64(val)
			if cv.Type == catalog.TypeUnknown {
				cv.Type = catalog.TypeInt64
			}
		case int32:
			cv.Int64s[idx] = int64(val)
			if cv.Type == catalog.TypeUnknown {
				cv.Type = catalog.TypeInt32
			}
		case int64:
			cv.Int64s[idx] = val
			if cv.Type == catalog.TypeUnknown {
				cv.Type = catalog.TypeInt64
			}
		case float32:
			cv.Float64s[idx] = float64(val)
			if cv.Type == catalog.TypeUnknown {
				cv.Type = catalog.TypeFloat64
			}
		case float64:
			cv.Float64s[idx] = val
			if cv.Type == catalog.TypeUnknown {
				cv.Type = catalog.TypeFloat64
			}
		case string:
			cv.Strings[idx] = val
			if cv.Type == catalog.TypeUnknown {
				cv.Type = catalog.TypeString
			}
		case []byte:
			cv.Bytes[idx] = val
			if cv.Type == catalog.TypeUnknown {
				cv.Type = catalog.TypeBytes
			}
		default:
			str := fmt.Sprintf("%v", val)
			cv.Strings[idx] = str
			if cv.Type == catalog.TypeUnknown {
				cv.Type = catalog.TypeString
			}
		}
	}
	bc.Length++
}

// GetValue returns the column value at row index.
func (bc *BatchChunk) GetValue(colIdx, rowIdx int) any {
	if colIdx >= len(bc.Columns) || rowIdx >= bc.Length {
		return nil
	}
	actualRow := rowIdx
	if bc.HasSel {
		actualRow = int(bc.SelVector[rowIdx])
	}
	cv := &bc.Columns[colIdx]
	if cv.Nulls[actualRow] {
		return nil
	}
	switch cv.Type {
	case catalog.TypeBool:
		return cv.Bools[actualRow]
	case catalog.TypeInt16, catalog.TypeInt32, catalog.TypeInt64:
		return cv.Int64s[actualRow]
	case catalog.TypeFloat32, catalog.TypeFloat64:
		return cv.Float64s[actualRow]
	case catalog.TypeString:
		return cv.Strings[actualRow]
	case catalog.TypeBytes:
		return cv.Bytes[actualRow]
	default:
		if cv.Strings[actualRow] != "" {
			return cv.Strings[actualRow]
		}
		if cv.Float64s[actualRow] != 0 {
			return cv.Float64s[actualRow]
		}
		if cv.Bools[actualRow] {
			return true
		}
		return cv.Int64s[actualRow]
	}
}

// GetRow copies all column values for rowIdx into dest.
func (bc *BatchChunk) GetRow(rowIdx int, dest []any) {
	for i := 0; i < len(bc.Columns) && i < len(dest); i++ {
		dest[i] = bc.GetValue(i, rowIdx)
	}
}

var chunkPool = sync.Pool{
	New: func() any {
		return &BatchChunk{
			Capacity:  DefaultBatchSize,
			SelVector: make([]uint16, DefaultBatchSize),
		}
	},
}

// AllocChunk acquires a reusable BatchChunk initialized for cols.
func AllocChunk(cols []catalog.Column) *BatchChunk {
	chunk := chunkPool.Get().(*BatchChunk)
	chunk.Reset()

	if len(chunk.Columns) < len(cols) {
		chunk.Columns = make([]ColumnVector, len(cols))
	} else {
		chunk.Columns = chunk.Columns[:len(cols)]
	}

	for i, col := range cols {
		chunk.Columns[i].Type = col.Type
		chunk.Columns[i].EnsureCapacity(chunk.Capacity)
	}

	return chunk
}

// FreeChunk returns a BatchChunk to the memory pool.
func FreeChunk(chunk *BatchChunk) {
	if chunk == nil {
		return
	}
	chunk.Reset()
	chunkPool.Put(chunk)
}
