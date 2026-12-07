package executor

import (
	"bufio"
	"encoding/binary"
	"fmt"
	"io"
	"math"
	"os"
	"sync/atomic"
)

const defaultQuerySpillBudget int64 = 256 * 1024 * 1024

var querySpillBudget atomic.Int64

func init() {
	querySpillBudget.Store(defaultQuerySpillBudget)
}

// SetQuerySpillBudget configures the per-operator RAM threshold before disk spill engages.
func SetQuerySpillBudget(bytes int64) {
	if bytes < 16*1024 {
		bytes = 16 * 1024
	}
	querySpillBudget.Store(bytes)
}

// QuerySpillBudget returns the active per-operator memory spill threshold in bytes.
func QuerySpillBudget() int64 {
	return querySpillBudget.Load()
}

func estimateOwnedChunkBytes(ch *BatchChunk) int64 {
	if ch == nil {
		return 0
	}
	var sum int64 = 128
	for i := range ch.Columns {
		c := &ch.Columns[i]
		sum += int64(cap(c.Nulls))
		sum += int64(cap(c.Int64s)) * 8
		sum += int64(cap(c.Float64s)) * 8
		sum += int64(cap(c.Bools))
		sum += int64(cap(c.Strings)) * 16
		sum += int64(cap(c.StrArena))
		sum += int64(len(c.Bytes)) * 32
		sum += int64(len(c.Vectors)) * 64
	}
	return sum
}

func estimateRowMemBytes(row []any) int64 {
	sum := int64(32 + len(row)*16)
	for _, v := range row {
		switch x := v.(type) {
		case string:
			sum += int64(len(x))
		case []byte:
			sum += int64(len(x))
		case []float64:
			sum += int64(len(x) * 8)
		}
	}
	return sum
}

type spillRowWriter struct {
	f   *os.File
	bw  *bufio.Writer
	buf []byte
}

func newSpillRowWriter(path string) (*spillRowWriter, error) {
	f, err := os.Create(path)
	if err != nil {
		return nil, err
	}
	return &spillRowWriter{
		f:   f,
		bw:  bufio.NewWriterSize(f, 32*1024),
		buf: make([]byte, 0, 256),
	}, nil
}

func (w *spillRowWriter) writeRow(row []any) error {
	w.buf = appendEncodedSpillRow(w.buf[:0], row)
	var hdr [4]byte
	binary.LittleEndian.PutUint32(hdr[:], uint32(len(w.buf)))
	if _, err := w.bw.Write(hdr[:]); err != nil {
		return err
	}
	_, err := w.bw.Write(w.buf)
	return err
}

func (w *spillRowWriter) writeChunk(ch *BatchChunk, rowBuf []any) error {
	for i := 0; i < ch.Length; i++ {
		ch.GetRow(i, rowBuf)
		if err := w.writeRow(rowBuf); err != nil {
			return err
		}
	}
	return nil
}

func (w *spillRowWriter) close() error {
	if w == nil || w.f == nil {
		return nil
	}
	err1 := w.bw.Flush()
	err2 := w.f.Close()
	w.f = nil
	if err1 != nil {
		return err1
	}
	return err2
}

type spillRowReader struct {
	f   *os.File
	br  *bufio.Reader
	buf []byte
}

func newSpillRowReader(path string) (*spillRowReader, error) {
	f, err := os.Open(path)
	if err != nil {
		return nil, err
	}
	return &spillRowReader{
		f:  f,
		br: bufio.NewReaderSize(f, 32*1024),
	}, nil
}

func (r *spillRowReader) readRow(numCols int) ([]any, error) {
	var hdr [4]byte
	if _, err := io.ReadFull(r.br, hdr[:]); err != nil {
		return nil, err
	}
	sz := int(binary.LittleEndian.Uint32(hdr[:]))
	if cap(r.buf) < sz {
		r.buf = make([]byte, sz)
	} else {
		r.buf = r.buf[:sz]
	}
	if _, err := io.ReadFull(r.br, r.buf); err != nil {
		return nil, err
	}
	return decodeSpillRow(r.buf, numCols)
}

func (r *spillRowReader) close() error {
	if r == nil || r.f == nil {
		return nil
	}
	err := r.f.Close()
	r.f = nil
	return err
}

func appendEncodedSpillRow(dst []byte, row []any) []byte {
	for _, v := range row {
		if v == nil {
			dst = append(dst, 0)
			continue
		}
		switch x := v.(type) {
		case bool:
			if x {
				dst = append(dst, 1)
			} else {
				dst = append(dst, 2)
			}
		case int64:
			dst = append(dst, 3)
			dst = binary.LittleEndian.AppendUint64(dst, uint64(x))
		case int:
			dst = append(dst, 3)
			dst = binary.LittleEndian.AppendUint64(dst, uint64(x))
		case float64:
			dst = append(dst, 4)
			dst = binary.LittleEndian.AppendUint64(dst, math.Float64bits(x))
		case string:
			dst = append(dst, 5)
			dst = binary.LittleEndian.AppendUint32(dst, uint32(len(x)))
			dst = append(dst, x...)
		case []byte:
			dst = append(dst, 6)
			dst = binary.LittleEndian.AppendUint32(dst, uint32(len(x)))
			dst = append(dst, x...)
		case []float64:
			dst = append(dst, 7)
			dst = binary.LittleEndian.AppendUint32(dst, uint32(len(x)))
			for _, f := range x {
				dst = binary.LittleEndian.AppendUint64(dst, math.Float64bits(f))
			}
		default:
			dst = append(dst, 5)
			s := ""
			if x != nil {
				s = fmtAny(x)
			}
			dst = binary.LittleEndian.AppendUint32(dst, uint32(len(s)))
			dst = append(dst, s...)
		}
	}
	return dst
}

func decodeSpillRow(b []byte, numCols int) ([]any, error) {
	var row []any
	if numCols > 0 {
		row = make([]any, 0, numCols)
	} else {
		row = make([]any, 0, 8)
	}
	pos := 0
	for (numCols < 0 || len(row) < numCols) && pos < len(b) {
		tag := b[pos]
		pos++
		var val any
		switch tag {
		case 0:
			val = nil
		case 1:
			val = true
		case 2:
			val = false
		case 3:
			val = int64(binary.LittleEndian.Uint64(b[pos : pos+8]))
			pos += 8
		case 4:
			val = math.Float64frombits(binary.LittleEndian.Uint64(b[pos : pos+8]))
			pos += 8
		case 5:
			n := int(binary.LittleEndian.Uint32(b[pos : pos+4]))
			pos += 4
			val = string(b[pos : pos+n])
			pos += n
		case 6:
			n := int(binary.LittleEndian.Uint32(b[pos : pos+4]))
			pos += 4
			cp := make([]byte, n)
			copy(cp, b[pos:pos+n])
			val = cp
			pos += n
		case 7:
			d := int(binary.LittleEndian.Uint32(b[pos : pos+4]))
			pos += 4
			vec := make([]float64, d)
			for j := 0; j < d; j++ {
				vec[j] = math.Float64frombits(binary.LittleEndian.Uint64(b[pos : pos+8]))
				pos += 8
			}
			val = vec
		}
		row = append(row, val)
	}
	for numCols > 0 && len(row) < numCols {
		row = append(row, nil)
	}
	return row, nil
}

func fmtAny(v any) string {
	return fmt.Sprintf("%v", v)
}
