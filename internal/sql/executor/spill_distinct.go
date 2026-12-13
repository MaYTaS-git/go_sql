package executor

import (
	"fmt"
	"io"
	"os"
	"path/filepath"
)

const hashSpillParts = 16

type distinctSpillState struct {
	dir     string
	numCols int
	partIdx int
	reader  *spillRowReader
	seen    map[string]struct{}
	keyBuf  []byte
}

func hashKeyBucket(k []byte) int {
	const (
		offset64 = 14695981039346656037
		prime64  = 1099511628211
	)
	var h uint64 = offset64
	for _, b := range k {
		h ^= uint64(b)
		h *= prime64
	}
	return int(h & (hashSpillParts - 1))
}

func hashKeyString(k string) int {
	const (
		offset64 = 14695981039346656037
		prime64  = 1099511628211
	)
	var h uint64 = offset64
	for i := 0; i < len(k); i++ {
		h ^= uint64(k[i])
		h *= prime64
	}
	return int(h & (hashSpillParts - 1))
}

func initDistinctSpill(d *DistinctExecutor, firstPending *BatchChunk, rowIdx int) (*distinctSpillState, error) {
	dir, err := os.MkdirTemp("", "gosql_dist_*")
	if err != nil {
		return nil, err
	}
	ds := &distinctSpillState{dir: dir, numCols: len(d.child.Schema())}
	writers := make([]*spillRowWriter, hashSpillParts)
	for p := 0; p < hashSpillParts; p++ {
		w, err := newSpillRowWriter(filepath.Join(dir, fmt.Sprintf("p_%d.bin", p)))
		if err != nil {
			ds.close()
			return nil, err
		}
		writers[p] = w
	}
	defer func() {
		for _, w := range writers {
			_ = w.close()
		}
	}()

	var keyBuf []byte
	var tmpRow [1]any
	writeTagged := func(emitted bool, row []any) error {
		keyBuf = appendDistinctKey(keyBuf[:0], row)
		p := hashKeyBucket(keyBuf)
		tag := int64(0)
		if emitted {
			tag = 1
		}
		rec := make([]any, 0, len(row)+1)
		rec = append(rec, tag)
		rec = append(rec, row...)
		return writers[p].writeRow(rec)
	}
	if d.sawNull {
		tmpRow[0] = nil
		if err := writeTagged(true, tmpRow[:]); err != nil {
			return nil, err
		}
	}
	for k := range d.seenInt {
		tmpRow[0] = k
		if err := writeTagged(true, tmpRow[:]); err != nil {
			return nil, err
		}
	}
	for k := range d.seenStr {
		tmpRow[0] = k
		if err := writeTagged(true, tmpRow[:]); err != nil {
			return nil, err
		}
	}
	for k := range d.seen {
		p := hashKeyString(k)
		if err := writers[p].writeRow([]any{int64(2), k}); err != nil {
			return nil, err
		}
	}
	d.seen, d.seenInt, d.seenStr = nil, nil, nil

	rowBuf := make([]any, ds.numCols)
	if firstPending != nil {
		for i := rowIdx; i < firstPending.Length; i++ {
			firstPending.GetRow(i, rowBuf)
			if err := writeTagged(false, rowBuf); err != nil {
				return nil, err
			}
		}
	}
	for {
		ch, err := d.child.Next()
		if err != nil {
			return nil, err
		}
		if ch == nil {
			break
		}
		for i := 0; i < ch.Length; i++ {
			ch.GetRow(i, rowBuf)
			if err := writeTagged(false, rowBuf); err != nil {
				return nil, err
			}
		}
	}
	return ds, nil
}

func (ds *distinctSpillState) nextChunk(out *BatchChunk) (*BatchChunk, error) {
	out.Reset()
	for out.Length < out.Capacity {
		for ds.reader == nil {
			if ds.partIdx >= hashSpillParts {
				break
			}
			pPath := filepath.Join(ds.dir, fmt.Sprintf("p_%d.bin", ds.partIdx))
			ds.partIdx++
			r, err := newSpillRowReader(pPath)
			if err != nil {
				return nil, err
			}
			ds.seen = make(map[string]struct{})
			for {
				rec, err := r.readRow(ds.numCols + 1)
				if err == io.EOF {
					break
				}
				if err != nil {
					_ = r.close()
					return nil, err
				}
				tag, _ := rec[0].(int64)
				if tag == 1 {
					ds.keyBuf = appendDistinctKey(ds.keyBuf[:0], rec[1:])
					ds.seen[string(ds.keyBuf)] = struct{}{}
				} else if tag == 2 {
					ks, _ := rec[1].(string)
					ds.seen[ks] = struct{}{}
				}
			}
			_ = r.close()
			r2, err := newSpillRowReader(pPath)
			if err != nil {
				return nil, err
			}
			ds.reader = r2
		}
		if ds.reader == nil {
			break
		}
		rec, err := ds.reader.readRow(ds.numCols + 1)
		if err == io.EOF {
			_ = ds.reader.close()
			ds.reader = nil
			ds.seen = nil
			continue
		}
		if err != nil {
			return nil, err
		}
		if tag, _ := rec[0].(int64); tag != 0 {
			continue
		}
		row := rec[1:]
		ds.keyBuf = appendDistinctKey(ds.keyBuf[:0], row)
		if _, ok := ds.seen[string(ds.keyBuf)]; ok {
			continue
		}
		ds.seen[string(ds.keyBuf)] = struct{}{}
		out.AppendRow(row)
	}
	if out.Length == 0 {
		return nil, nil
	}
	return out, nil
}

func (ds *distinctSpillState) close() {
	if ds == nil {
		return
	}
	if ds.reader != nil {
		_ = ds.reader.close()
		ds.reader = nil
	}
	ds.seen = nil
	if ds.dir != "" {
		_ = os.RemoveAll(ds.dir)
	}
}
