package executor

import (
	"fmt"
	"strings"
	"sync"

	"gosql/internal/catalog"
)

// DefaultBatchSize is the standard number of rows per vectorized chunk.
const DefaultBatchSize = 1024

// ColumnVector represents a contiguous column of typed data.
type ColumnVector struct {
	Type        catalog.DataType
	Borrowed    bool
	Nulls       []bool
	Int64s      []int64
	Float64s    []float64
	Strings     []string
	StrArena    []byte
	Bytes       [][]byte
	BytesArena  []byte
	Bools       []bool
	Vectors     [][]float64
	VectorArena []float64
}

// EnsureCapacity allocates internal slices if needed.
func (cv *ColumnVector) EnsureCapacity(cap int) {
	if cv.Borrowed {
		cv.clearBorrowed()
	}
	if len(cv.Nulls) < cap {
		cv.Nulls = make([]bool, cap)
		cv.Int64s = make([]int64, cap)
		cv.Float64s = make([]float64, cap)
		cv.Strings = make([]string, cap)
		cv.Bytes = make([][]byte, cap)
		cv.Bools = make([]bool, cap)
		cv.Vectors = make([][]float64, cap)
	}
}

func (cv *ColumnVector) clearBorrowed() {
	cv.Borrowed, cv.Nulls, cv.Int64s, cv.Float64s = false, nil, nil, nil
	cv.Strings, cv.Bools, cv.Bytes, cv.Vectors = nil, nil, nil, nil
}

// ResetN clears up to n rows in the column vector without touching unused tail slots.
func (cv *ColumnVector) ResetN(n int) {
	if cv.Borrowed {
		cv.clearBorrowed()
		return
	}
	if n <= 0 {
		return
	}
	if n > len(cv.Nulls) {
		n = len(cv.Nulls)
	}
	clear(cv.Nulls[:n])
	switch cv.Type {
	case catalog.TypeBool:
		clear(cv.Bools[:n])
	case catalog.TypeInt16, catalog.TypeInt32, catalog.TypeInt64, catalog.TypeTimestamp:
		clear(cv.Int64s[:n])
	case catalog.TypeFloat32, catalog.TypeFloat64:
		clear(cv.Float64s[:n])
	case catalog.TypeString, catalog.TypeJSON, catalog.TypeUUID, catalog.TypeNumeric:
		clear(cv.Strings[:n])
		cv.StrArena = cv.StrArena[:0]
	case catalog.TypeBytes:
		clear(cv.Bytes[:n])
		cv.BytesArena = cv.BytesArena[:0]
	case catalog.TypeVector:
		clear(cv.Vectors[:n])
		cv.VectorArena = cv.VectorArena[:0]
	default:
		clear(cv.Int64s[:n])
		clear(cv.Float64s[:n])
		clear(cv.Strings[:n])
		cv.StrArena = cv.StrArena[:0]
		clear(cv.Bytes[:n])
		cv.BytesArena = cv.BytesArena[:0]
		clear(cv.Bools[:n])
		clear(cv.Vectors[:n])
		cv.VectorArena = cv.VectorArena[:0]
	}
}

// CloneRowStrings replaces chunk-arena-backed strings, bytes, and vectors in row with independent heap copies.
func CloneRowStrings(row []any) {
	for i, v := range row {
		switch val := v.(type) {
		case string:
			row[i] = strings.Clone(val)
		case []byte:
			cp := make([]byte, len(val))
			copy(cp, val)
			row[i] = cp
		case []float64:
			cp := make([]float64, len(val))
			copy(cp, val)
			row[i] = cp
		}
	}
}

// BatchChunk represents a columnar batch of up to 1024 rows.
type BatchChunk struct {
	Capacity  int
	Length    int
	RawLen    int
	Columns   []ColumnVector
	SelVector []uint16
	HasSel    bool
}

// Reset clears active rows and selection metadata without zeroing unused capacity.
func (bc *BatchChunk) Reset() {
	n := bc.RawLen
	if bc.Length > n {
		n = bc.Length
	}
	bc.Length = 0
	bc.RawLen = 0
	bc.HasSel = false
	for i := range bc.Columns {
		bc.Columns[i].ResetN(n)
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
		case int16:
			cv.Int64s[idx] = int64(val)
			if cv.Type == catalog.TypeUnknown {
				cv.Type = catalog.TypeInt16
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
		case []float64:
			cv.Vectors[idx] = val
			if cv.Type == catalog.TypeUnknown {
				cv.Type = catalog.TypeVector
			}
		default:
			cv.Strings[idx] = fmt.Sprintf("%v", val)
			if cv.Type == catalog.TypeUnknown {
				cv.Type = catalog.TypeString
			}
		}
	}
	bc.Length++
	bc.RawLen = bc.Length
}

// GetValue returns the column value at logical rowIdx.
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
	case catalog.TypeInt16, catalog.TypeInt32, catalog.TypeInt64, catalog.TypeTimestamp:
		return cv.Int64s[actualRow]
	case catalog.TypeFloat32, catalog.TypeFloat64:
		return cv.Float64s[actualRow]
	case catalog.TypeString, catalog.TypeJSON, catalog.TypeUUID, catalog.TypeNumeric:
		return cv.Strings[actualRow]
	case catalog.TypeBytes:
		return cv.Bytes[actualRow]
	case catalog.TypeVector:
		return cv.Vectors[actualRow]
	default:
		if cv.Vectors[actualRow] != nil {
			return cv.Vectors[actualRow]
		}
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

// GetRow copies all column values for logical rowIdx into dest.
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
	if chunk != nil {
		chunk.Reset()
		chunkPool.Put(chunk)
	}
}
