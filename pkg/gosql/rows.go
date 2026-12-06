package gosql

import (
	"fmt"
	"strings"

	"gosql/internal/catalog"
	"gosql/internal/sql/executor"
	"gosql/internal/sql/parser"
	"gosql/internal/storage"
)

// Rows provides an iterator over query results returned by DB.Query.
type Rows struct {
	plan       executor.Executor
	txn        *storage.Txn
	cols       []catalog.Column
	colIdx     []int
	colIdxBuf  [6]int
	chunk      *executor.BatchChunk
	rowBuf     []any
	rowIdx     int
	singleRow  []any
	singleDone bool
	hasRaw     bool
	rawTable   *catalog.Table
	rawItems   []parser.SelectItem
	rawBuf     [96]byte
	rawPayload []byte
	numCols    int
	closed     bool
	err        error
}

// Columns returns the output column metadata for the query result.
func (r *Rows) Columns() []catalog.Column {
	if r.cols == nil && r.hasRaw && r.rawTable != nil && len(r.rawItems) > 0 {
		outCols, _, ok := resolveProjInto(r.rawTable, r.rawItems, make([]catalog.Column, 0, len(r.rawItems)), nil)
		if ok {
			r.cols = outCols
		}
	}
	return r.cols
}

// Next advances to the next row, returning false when exhausted or closed.
func (r *Rows) Next() bool {
	if r.closed {
		return false
	}
	if r.plan == nil {
		if r.singleDone || (!r.hasRaw && r.singleRow == nil) {
			return false
		}
		r.singleDone = true
		if !r.hasRaw {
			r.rowBuf = r.singleRow
		}
		return true
	}
	r.rowIdx++
	for r.chunk == nil || r.rowIdx >= r.chunk.Length {
		ch, err := r.plan.Next()
		if err != nil {
			r.err = err
			return false
		}
		if ch == nil {
			return false
		}
		r.chunk = ch
		r.rowIdx = 0
	}
	return true
}

// Err returns the execution error, if any, encountered during Next iteration.
func (r *Rows) Err() error { return r.err }

// Scan copies the current row column values into dest pointers.
func (r *Rows) Scan(dest ...any) error {
	if r.hasRaw {
		return scanRawPayloadToDest(r.rawPayload, r.rawTable, r.numCols, r.colIdx, dest)
	}
	if r.plan != nil && r.chunk != nil {
		return scanChunkRowInto(r.chunk, r.rowIdx, dest)
	}
	if len(dest) != len(r.rowBuf) {
		return fmt.Errorf("scan expected %d columns, got %d", len(r.rowBuf), len(dest))
	}
	for i, val := range r.rowBuf {
		if err := assignDest(dest[i], val); err != nil {
			return err
		}
	}
	return nil
}

// Close releases executor chunks and rolls back any read-only snapshot transaction.
func (r *Rows) Close() error {
	if r.closed {
		return nil
	}
	r.closed = true
	var err error
	if r.plan != nil {
		err = r.plan.Close()
		r.plan = nil
	}
	if r.txn != nil {
		_ = r.txn.Rollback()
		r.txn = nil
	}
	if err == nil {
		err = r.err
	}
	return err
}

func scanChunkRowInto(ch *executor.BatchChunk, rowIdx int, dest []any) error {
	if len(dest) != len(ch.Columns) {
		return fmt.Errorf("scan expected %d columns, got %d", len(ch.Columns), len(dest))
	}
	actual := rowIdx
	if ch.HasSel {
		actual = int(ch.SelVector[rowIdx])
	}
	for i := range dest {
		cv := &ch.Columns[i]
		if cv.Nulls[actual] {
			if a, ok := dest[i].(*any); ok {
				*a = nil
			}
			continue
		}
		switch cv.Type {
		case catalog.TypeInt16, catalog.TypeInt32, catalog.TypeInt64, catalog.TypeTimestamp:
			v := cv.Int64s[actual]
			switch d := dest[i].(type) {
			case *int64:
				*d = v
			case *int:
				*d = int(v)
			case *float64:
				*d = float64(v)
			case *any:
				*d = v
			default:
				return assignDest(dest[i], v)
			}
		case catalog.TypeFloat32, catalog.TypeFloat64:
			v := cv.Float64s[actual]
			switch d := dest[i].(type) {
			case *float64:
				*d = v
			case *int64:
				*d = int64(v)
			case *any:
				*d = v
			default:
				return assignDest(dest[i], v)
			}
		case catalog.TypeString, catalog.TypeJSON, catalog.TypeUUID, catalog.TypeNumeric:
			s := strings.Clone(cv.Strings[actual])
			switch d := dest[i].(type) {
			case *string:
				*d = s
			case *any:
				*d = s
			default:
				return assignDest(dest[i], s)
			}
		case catalog.TypeBool:
			b := cv.Bools[actual]
			switch d := dest[i].(type) {
			case *bool:
				*d = b
			case *any:
				*d = b
			default:
				return assignDest(dest[i], b)
			}
		default:
			v := ch.GetValue(i, rowIdx)
			if s, ok := v.(string); ok {
				v = strings.Clone(s)
			}
			if err := assignDest(dest[i], v); err != nil {
				return err
			}
		}
	}
	return nil
}
