package executor

import (
	"bytes"
	"sync"

	"github.com/cockroachdb/pebble"
	"gosql/internal/catalog"
	"gosql/internal/storage"
)

var borrowShellPool = sync.Pool{
	New: func() any {
		return &BatchChunk{
			Capacity:  DefaultBatchSize,
			SelVector: make([]uint16, DefaultBatchSize),
		}
	},
}

func allocBorrowChunk(cols []catalog.Column) *BatchChunk {
	c := borrowShellPool.Get().(*BatchChunk)
	if cap(c.Columns) < len(cols) {
		c.Columns = make([]ColumnVector, len(cols))
	} else {
		c.Columns = c.Columns[:len(cols)]
	}
	for i, col := range cols {
		c.Columns[i].Type = col.Type
	}
	c.Length, c.RawLen, c.HasSel = 0, 0, false
	return c
}

func freeBorrowChunk(c *BatchChunk) {
	if c == nil {
		return
	}
	for i := range c.Columns {
		c.Columns[i].clearBorrowed()
	}
	c.Length, c.RawLen, c.HasSel = 0, 0, false
	borrowShellPool.Put(c)
}

func (p *ParallelScanExecutor) runMorselWorker(id int, lo, hi []byte, cacheOK, skipTS bool, capOut *[]cachedChunk, capRows *int) error {
	_ = id
	iter, err := p.engine.NewIter(&pebble.IterOptions{LowerBound: lo, UpperBound: hi})
	if err != nil {
		return err
	}
	defer iter.Close()

	var lastPK []byte
	readTS := p.txn.ReadTS
	chunk := AllocChunk(p.table.Columns)

	rowOps := 0
	for iter.First(); iter.Valid(); iter.Next() {
		rowOps++
		if rowOps&255 == 0 && p.stopped.Load() {
			FreeChunk(chunk)
			return nil
		}
		key := iter.Key()
		if len(key) < 14 {
			continue
		}
		pk := key[6 : len(key)-8]
		if len(lastPK) > 0 && bytes.Equal(lastPK, pk) {
			continue
		}
		if !skipTS {
			ts, err := storage.ExtractTimestampFromKey(key)
			if err != nil || !storage.IsVisible(ts, readTS) {
				continue
			}
		}
		lastPK = append(lastPK[:0], pk...)
		val := iter.Value()
		if len(val) == 1 && val[0] == storage.TagTombstone {
			continue
		}
		decodePayloadMasked(val, p.slotToOut, p.slotNeeded, p.decodeNone, chunk)
		if chunk.Length == chunk.Capacity {
			if cacheOK {
				*capOut = append(*capOut, cloneChunkForCache(chunk, p.neededCols))
				*capRows += chunk.Length
			}
			if p.emitOrDrop(chunk) {
				chunk = AllocChunk(p.table.Columns)
			} else {
				chunk.Reset()
			}
		}
	}
	if chunk.Length > 0 {
		if cacheOK {
			*capOut = append(*capOut, cloneChunkForCache(chunk, p.neededCols))
			*capRows += chunk.Length
		}
		if !p.emitOrDrop(chunk) {
			FreeChunk(chunk)
		}
	} else {
		FreeChunk(chunk)
	}
	return nil
}

func (p *ParallelScanExecutor) emitOrDrop(chunk *BatchChunk) bool {
	if p.filter != nil {
		n := p.filter.EvalVector(chunk, chunk.SelVector[:])
		if n == 0 {
			return false
		}
		chunk.Length = n
		chunk.HasSel = true
	}
	select {
	case p.outCh <- chunk:
		return true
	case <-p.stopCh:
		return false
	}
}
