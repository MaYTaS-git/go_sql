package executor

import (
	"encoding/binary"
	"math"
	"unsafe"

	"gosql/internal/catalog"
	"gosql/internal/storage"
)

const colPersistMagic = 0x47434F4C // "GCOL"

// PersistAsync schedules non-blocking background persistence of a table's cached columnar snapshot.
func (c *ColumnCache) PersistAsync(engine *storage.Engine, tableID uint32, expectedSeq uint64) {
	if c == nil || engine == nil || engine.IsInMemory() {
		return
	}
	go c.persistTableIfMatch(engine, tableID, expectedSeq)
}

func (c *ColumnCache) persistTableIfMatch(engine *storage.Engine, tableID uint32, expectedSeq uint64) {
	seqNow, _ := engine.TableVersion(tableID)
	if seqNow != expectedSeq {
		return
	}
	key := colCacheKey{engineID: engine.ID(), tableID: tableID}
	c.mu.Lock()
	snap, ok := c.tables[key]
	if !ok || snap.commitSeq != expectedSeq || snap.totalRows == 0 {
		c.mu.Unlock()
		return
	}
	if snap.published == nil {
		snap.published = buildPublishedChunks(snap)
	}
	if len(snap.published) == 0 {
		c.mu.Unlock()
		return
	}
	hdr, rawChunks := encodeSnapshotBinary(snap)
	c.mu.Unlock()
	engine.WriteColSnapshot(tableID, expectedSeq, hdr, rawChunks)
}

// PersistEngineSnapshots writes all cached snapshots belonging to engine to Pebble synchronously.
func (c *ColumnCache) PersistEngineSnapshots(engine *storage.Engine) {
	if c == nil || engine == nil || engine.IsInMemory() {
		return
	}
	engID := engine.ID()
	type snapWork struct {
		tableID uint32
		seq     uint64
		hdr     []byte
		chunks  [][]byte
	}
	var todo []snapWork

	c.mu.Lock()
	for k, snap := range c.tables {
		if k.engineID != engID || snap.totalRows == 0 {
			continue
		}
		if snap.published == nil {
			snap.published = buildPublishedChunks(snap)
		}
		if len(snap.published) == 0 {
			continue
		}
		seqNow, _ := engine.TableVersion(snap.tableID)
		if seqNow != snap.commitSeq {
			continue
		}
		hdr, rawChunks := encodeSnapshotBinary(snap)
		todo = append(todo, snapWork{tableID: snap.tableID, seq: snap.commitSeq, hdr: hdr, chunks: rawChunks})
	}
	c.mu.Unlock()

	for i := range todo {
		engine.WriteColSnapshot(todo[i].tableID, todo[i].seq, todo[i].hdr, todo[i].chunks)
	}
}

func (c *ColumnCache) tryLoadPersisted(engine *storage.Engine, tbl *catalog.Table, commitSeq, maxTS, readTS uint64, needed []bool) ([]cachedChunk, bool) {
	if readTS < maxTS {
		return nil, false
	}
	hdr, rawChunks, ok := engine.ReadColSnapshot(tbl.ID)
	if !ok || len(hdr) < 32 {
		return nil, false
	}
	if binary.BigEndian.Uint32(hdr[0:4]) != colPersistMagic {
		return nil, false
	}
	savedSeq := binary.BigEndian.Uint64(hdr[4:12])
	savedMaxTS := binary.BigEndian.Uint64(hdr[12:20])
	numCols := int(binary.BigEndian.Uint32(hdr[20:24]))
	totalRows := int(binary.BigEndian.Uint64(hdr[24:32]))
	if savedSeq != commitSeq || savedMaxTS > readTS || numCols != len(tbl.Columns) || totalRows <= 0 {
		return nil, false
	}
	if len(hdr) < 32+numCols {
		return nil, false
	}
	colValid := make([]bool, numCols)
	for i := 0; i < numCols; i++ {
		colValid[i] = hdr[32+i] != 0
	}
	if !colsCovered(colValid, needed) {
		return nil, false
	}

	decodedValid := make([]bool, numCols)
	if needed == nil {
		copy(decodedValid, colValid)
	} else {
		for i, need := range needed {
			if need {
				decodedValid[i] = true
			}
		}
	}

	chunks := make([]cachedChunk, 0, len(rawChunks))
	for _, buf := range rawChunks {
		ch, decOK := decodeCachedChunkBinary(buf, tbl.Columns, colValid, needed)
		if !decOK {
			return nil, false
		}
		chunks = append(chunks, ch)
	}
	c.PutSnapshot(engine.ID(), tbl.ID, savedSeq, savedMaxTS, numCols, decodedValid, chunks, totalRows)
	return chunks, len(chunks) > 0
}

func encodeSnapshotBinary(snap *cachedTableSnapshot) ([]byte, [][]byte) {
	hdr := make([]byte, 32+snap.numCols)
	binary.BigEndian.PutUint32(hdr[0:4], colPersistMagic)
	binary.BigEndian.PutUint64(hdr[4:12], snap.commitSeq)
	binary.BigEndian.PutUint64(hdr[12:20], snap.maxTS)
	binary.BigEndian.PutUint32(hdr[20:24], uint32(snap.numCols))
	binary.BigEndian.PutUint64(hdr[24:32], uint64(snap.totalRows))
	for i, v := range snap.colValid {
		if v {
			hdr[32+i] = 1
		}
	}

	outChunks := make([][]byte, len(snap.published))
	for ci := range snap.published {
		ch := &snap.published[ci]
		var buf []byte
		buf = binary.BigEndian.AppendUint16(buf, uint16(ch.Length))
		dirPos := len(buf)
		buf = append(buf, make([]byte, len(snap.colValid)*4)...)
		nullBytes := (ch.Length + 7) / 8
		for colIdx, valid := range snap.colValid {
			if !valid {
				continue
			}
			v := &ch.Cols[colIdx]
			nb := make([]byte, nullBytes)
			for r := 0; r < ch.Length; r++ {
				if v.Nulls[r] {
					nb[r>>3] |= 1 << (r & 7)
				}
			}
			buf = append(buf, nb...)
			switch {
			case v.Bools != nil:
				bb := make([]byte, nullBytes)
				for r := 0; r < ch.Length; r++ {
					if v.Bools[r] {
						bb[r>>3] |= 1 << (r & 7)
					}
				}
				buf = append(buf, bb...)
			case v.Int64s != nil:
				for r := 0; r < ch.Length; r++ {
					buf = binary.BigEndian.AppendUint64(buf, uint64(v.Int64s[r]))
				}
			case v.Float64s != nil:
				for r := 0; r < ch.Length; r++ {
					buf = binary.BigEndian.AppendUint64(buf, math.Float64bits(v.Float64s[r]))
				}
			case v.Strings != nil:
				totalStr := 0
				for r := 0; r < ch.Length; r++ {
					totalStr += len(v.Strings[r])
				}
				buf = binary.BigEndian.AppendUint32(buf, uint32(totalStr))
				for r := 0; r < ch.Length; r++ {
					buf = binary.BigEndian.AppendUint32(buf, uint32(len(v.Strings[r])))
				}
				for r := 0; r < ch.Length; r++ {
					buf = append(buf, v.Strings[r]...)
				}
			}
			binary.BigEndian.PutUint32(buf[dirPos+colIdx*4:dirPos+(colIdx+1)*4], uint32(len(buf)))
		}
		outChunks[ci] = buf
	}
	return hdr, outChunks
}

func decodeCachedChunkBinary(buf []byte, cols []catalog.Column, colValid, needed []bool) (cachedChunk, bool) {
	if len(buf) < 2+len(cols)*4 {
		return cachedChunk{}, false
	}
	n := int(binary.BigEndian.Uint16(buf[:2]))
	dirPos := 2
	pos := 2 + len(cols)*4
	nullBytes := (n + 7) / 8
	out := cachedChunk{Length: n, Cols: make([]cachedColVec, len(cols))}

	for ci, col := range cols {
		if !colValid[ci] {
			continue
		}
		colEnd := int(binary.BigEndian.Uint32(buf[dirPos+ci*4 : dirPos+(ci+1)*4]))
		if colEnd < pos || colEnd > len(buf) {
			return cachedChunk{}, false
		}
		if needed != nil && (ci >= len(needed) || !needed[ci]) {
			pos = colEnd
			continue
		}
		if pos+nullBytes > colEnd {
			return cachedChunk{}, false
		}
		nb := buf[pos : pos+nullBytes]
		pos += nullBytes
		dst := cachedColVec{Nulls: make([]bool, n)}
		for r := 0; r < n; r++ {
			dst.Nulls[r] = (nb[r>>3] & (1 << (r & 7))) != 0
		}
		switch col.Type {
		case catalog.TypeBool:
			if pos+nullBytes > len(buf) {
				return cachedChunk{}, false
			}
			bb := buf[pos : pos+nullBytes]
			pos += nullBytes
			dst.Bools = make([]bool, n)
			for r := 0; r < n; r++ {
				dst.Bools[r] = (bb[r>>3] & (1 << (r & 7))) != 0
			}
		case catalog.TypeInt16, catalog.TypeInt32, catalog.TypeInt64, catalog.TypeTimestamp:
			if pos+n*8 > len(buf) {
				return cachedChunk{}, false
			}
			dst.Int64s = make([]int64, n)
			for r := 0; r < n; r++ {
				dst.Int64s[r] = int64(binary.BigEndian.Uint64(buf[pos : pos+8]))
				pos += 8
			}
		case catalog.TypeFloat32, catalog.TypeFloat64:
			if pos+n*8 > len(buf) {
				return cachedChunk{}, false
			}
			dst.Float64s = make([]float64, n)
			for r := 0; r < n; r++ {
				dst.Float64s[r] = math.Float64frombits(binary.BigEndian.Uint64(buf[pos : pos+8]))
				pos += 8
			}
		case catalog.TypeString, catalog.TypeJSON, catalog.TypeUUID, catalog.TypeNumeric:
			if pos+4+n*4 > len(buf) {
				return cachedChunk{}, false
			}
			totalStr := int(binary.BigEndian.Uint32(buf[pos : pos+4]))
			pos += 4
			lensPos := pos
			pos += n * 4
			if pos+totalStr > len(buf) {
				return cachedChunk{}, false
			}
			arena := make([]byte, totalStr)
			copy(arena, buf[pos:pos+totalStr])
			pos += totalStr
			dst.StrArena = arena
			dst.Strings = make([]string, n)
			off := 0
			for r := 0; r < n; r++ {
				ln := int(binary.BigEndian.Uint32(buf[lensPos+r*4 : lensPos+(r+1)*4]))
				if ln > 0 {
					dst.Strings[r] = unsafe.String(&arena[off], ln)
					off += ln
				}
			}
		}
		out.Cols[ci] = dst
	}
	return out, true
}
