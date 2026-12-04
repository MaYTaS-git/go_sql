package gosql

import (
	"bytes"
	"fmt"
	"strconv"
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
	chunk      *executor.BatchChunk
	rowBuf     []any
	rowIdx     int
	singleRow  []any
	singleDone bool
	closed     bool
}

// Columns returns the output column metadata for the query result.
func (r *Rows) Columns() []catalog.Column {
	return r.cols
}

// Next advances to the next row, returning false when exhausted or closed.
func (r *Rows) Next() bool {
	if r.closed {
		return false
	}
	if r.plan == nil {
		if r.singleDone || r.singleRow == nil {
			return false
		}
		r.singleDone = true
		r.rowBuf = r.singleRow
		return true
	}
	r.rowIdx++
	for r.chunk == nil || r.rowIdx >= r.chunk.Length {
		ch, err := r.plan.Next()
		if err != nil || ch == nil {
			return false
		}
		r.chunk = ch
		r.rowIdx = 0
	}
	r.chunk.GetRow(r.rowIdx, r.rowBuf)
	executor.CloneRowStrings(r.rowBuf)
	return true
}

// Scan copies the current row column values into dest pointers.
func (r *Rows) Scan(dest ...any) error {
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
	return err
}

func projectSimpleRow(tbl *catalog.Table, items []parser.SelectItem, full []any) ([]catalog.Column, []any) {
	if len(items) == 1 && items[0].IsAll {
		return tbl.Columns, full
	}
	var outCols []catalog.Column
	var outVals []any
	for _, it := range items {
		if it.IsAll {
			outCols = append(outCols, tbl.Columns...)
			outVals = append(outVals, full...)
			continue
		}
		if cr, ok := it.Expr.(*parser.ColumnRefExpr); ok {
			if cr.Name == "*" {
				outCols = append(outCols, tbl.Columns...)
				outVals = append(outVals, full...)
				continue
			}
			if c, idx, found := tbl.GetColumn(cr.Name); found {
				col := *c
				if it.Alias != "" {
					col.Name = it.Alias
				}
				outCols = append(outCols, col)
				outVals = append(outVals, full[idx])
			}
		}
	}
	if len(outCols) == 0 {
		return tbl.Columns, full
	}
	return outCols, outVals
}

func assignDest(dst, src any) error {
	switch d := dst.(type) {
	case *int64:
		switch v := src.(type) {
		case int64:
			*d = v
		case int:
			*d = int64(v)
		case float64:
			*d = int64(v)
		}
	case *int:
		switch v := src.(type) {
		case int64:
			*d = int(v)
		case int:
			*d = v
		}
	case *float64:
		switch v := src.(type) {
		case float64:
			*d = v
		case int64:
			*d = float64(v)
		}
	case *string:
		if s, ok := src.(string); ok {
			*d = s
		} else if src != nil {
			*d = fmt.Sprintf("%v", src)
		}
	case *bool:
		if b, ok := src.(bool); ok {
			*d = b
		}
	case *any:
		*d = src
	default:
		return fmt.Errorf("unsupported Scan destination %T", dst)
	}
	return nil
}

type discardWriter struct {
	lastCount int64
}

func (d *discardWriter) Write(p []byte) (int, error) {
	if len(p) > 6 && p[0] == 'C' {
		tag := strings.TrimRight(string(bytes.TrimPrefix(p[5:], []byte{})), "\x00")
		parts := strings.Fields(tag)
		if len(parts) > 0 {
			if n, err := strconv.ParseInt(parts[len(parts)-1], 10, 64); err == nil {
				d.lastCount = n
			}
		}
	}
	return len(p), nil
}
