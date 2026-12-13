package executor

import (
	"encoding/binary"
	"math"
	"strings"
	"unsafe"

	"gosql/internal/catalog"
)

const colPersistMagicV2 = 0x47434F32 // "GCO2": native LE copy + zero-null fast path + zone stats

var hostLittleEndian = detectLittleEndian()

func detectLittleEndian() bool {
	var v uint16 = 1
	return *(*byte)(unsafe.Pointer(&v)) == 1
}

func extendZeroBytes(buf []byte, n int) ([]byte, int) {
	off := len(buf)
	if n <= 0 {
		return buf, off
	}
	if cap(buf)-off < n {
		nb := make([]byte, off+n, max(cap(buf)*2, off+n))
		copy(nb, buf)
		return nb, off
	}
	buf = buf[:off+n]
	clear(buf[off:])
	return buf, off
}

func appendVecRawLE[T int64 | float64](buf []byte, vals []T, n int) []byte {
	need := n * 8
	buf, off := extendZeroBytes(buf, need)
	if hostLittleEndian && n > 0 {
		copy(buf[off:], unsafe.Slice((*byte)(unsafe.Pointer(&vals[0])), need))
		return buf
	}
	for r := 0; r < n; r++ {
		binary.LittleEndian.PutUint64(buf[off+r*8:], *(*uint64)(unsafe.Pointer(&vals[r])))
	}
	return buf
}

func decodeVecRawLE[T int64 | float64](buf []byte, pos, colEnd, n int) ([]T, int, bool) {
	need := n * 8
	if pos+need > colEnd {
		return nil, pos, false
	}
	out := make([]T, n)
	if hostLittleEndian && n > 0 {
		copy(unsafe.Slice((*byte)(unsafe.Pointer(&out[0])), need), buf[pos:pos+need])
		return out, pos + need, true
	}
	for r := 0; r < n; r++ {
		u := binary.LittleEndian.Uint64(buf[pos+r*8:])
		out[r] = *(*T)(unsafe.Pointer(&u))
	}
	return out, pos + need, true
}

func encodeSnapshotBinaryV2(snap *cachedTableSnapshot) ([]byte, [][]byte) {
	hdr := make([]byte, 32+snap.numCols)
	binary.BigEndian.PutUint32(hdr[0:4], colPersistMagicV2)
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
		nullBytes := (ch.Length + 7) / 8
		estCap := 2 + len(snap.colValid)*4
		for colIdx, valid := range snap.colValid {
			if !valid {
				continue
			}
			v := &ch.Cols[colIdx]
			estCap += 40 + nullBytes
			switch {
			case v.Bools != nil:
				estCap += nullBytes
			case v.Int64s != nil, v.Float64s != nil:
				estCap += ch.Length * 8
			case v.Strings != nil:
				estCap += 4 + ch.Length*4 + len(v.StrArena)
			}
		}
		buf := make([]byte, 2+len(snap.colValid)*4, estCap)
		binary.BigEndian.PutUint16(buf[:2], uint16(ch.Length))
		dirPos := 2

		for colIdx, valid := range snap.colValid {
			if !valid {
				continue
			}
			v := &ch.Cols[colIdx]
			hasAnyNull := true
			if v.Zone.Computed && !v.Zone.AnyNull {
				hasAnyNull = false
			}
			// Per-column header (40 bytes): flags(1), computed(1), anyNull(1), allNull(1), padding(4), minI(8), maxI(8), minF(8), maxF(8)
			var meta [40]byte
			if hasAnyNull {
				meta[0] |= 1
			}
			if v.Zone.Computed {
				meta[1] = 1
				if v.Zone.AnyNull {
					meta[2] = 1
				}
				if v.Zone.AllNull {
					meta[3] = 1
				}
				binary.LittleEndian.PutUint64(meta[8:16], uint64(v.Zone.MinI))
				binary.LittleEndian.PutUint64(meta[16:24], uint64(v.Zone.MaxI))
				binary.LittleEndian.PutUint64(meta[24:32], math.Float64bits(v.Zone.MinF))
				binary.LittleEndian.PutUint64(meta[32:40], math.Float64bits(v.Zone.MaxF))
			}
			buf = append(buf, meta[:]...)

			if hasAnyNull {
				var off int
				buf, off = extendZeroBytes(buf, nullBytes)
				nb := buf[off:]
				for r := 0; r < ch.Length; r++ {
					if v.Nulls[r] {
						nb[r>>3] |= 1 << (r & 7)
					}
				}
			}

			switch {
			case v.Bools != nil:
				var off int
				buf, off = extendZeroBytes(buf, nullBytes)
				bb := buf[off:]
				for r := 0; r < ch.Length; r++ {
					if v.Bools[r] {
						bb[r>>3] |= 1 << (r & 7)
					}
				}
			case v.Int64s != nil:
				buf = appendVecRawLE(buf, v.Int64s, ch.Length)
			case v.Float64s != nil:
				buf = appendVecRawLE(buf, v.Float64s, ch.Length)
			case v.Strings != nil:
				totalStr := 0
				for r := 0; r < ch.Length; r++ {
					totalStr += len(v.Strings[r])
				}
				buf = binary.LittleEndian.AppendUint32(buf, uint32(totalStr))
				for r := 0; r < ch.Length; r++ {
					buf = binary.LittleEndian.AppendUint32(buf, uint32(len(v.Strings[r])))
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

func decodeCachedChunkV2(buf []byte, cols []catalog.Column, colValid, needed []bool) (cachedChunk, bool) {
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
		if pos+40 > colEnd {
			return cachedChunk{}, false
		}
		meta := buf[pos : pos+40]
		pos += 40

		dst := cachedColVec{Nulls: make([]bool, n)}
		hasNullBitmap := (meta[0] & 1) != 0
		if meta[1] != 0 {
			dst.Zone = colZoneStats{
				Computed: true,
				AnyNull:  meta[2] != 0,
				AllNull:  meta[3] != 0,
				MinI:     int64(binary.LittleEndian.Uint64(meta[8:16])),
				MaxI:     int64(binary.LittleEndian.Uint64(meta[16:24])),
				MinF:     math.Float64frombits(binary.LittleEndian.Uint64(meta[24:32])),
				MaxF:     math.Float64frombits(binary.LittleEndian.Uint64(meta[32:40])),
			}
		}

		if hasNullBitmap {
			if pos+nullBytes > colEnd {
				return cachedChunk{}, false
			}
			nb := buf[pos : pos+nullBytes]
			pos += nullBytes
			for r := 0; r < n; r++ {
				dst.Nulls[r] = (nb[r>>3] & (1 << (r & 7))) != 0
			}
		}

		switch col.Type {
		case catalog.TypeBool:
			if pos+nullBytes > colEnd {
				return cachedChunk{}, false
			}
			bb := buf[pos : pos+nullBytes]
			pos += nullBytes
			dst.Bools = make([]bool, n)
			for r := 0; r < n; r++ {
				dst.Bools[r] = (bb[r>>3] & (1 << (r & 7))) != 0
			}
		case catalog.TypeInt16, catalog.TypeInt32, catalog.TypeInt64, catalog.TypeTimestamp:
			vals, nextPos, ok := decodeVecRawLE[int64](buf, pos, colEnd, n)
			if !ok {
				return cachedChunk{}, false
			}
			dst.Int64s = vals
			pos = nextPos
		case catalog.TypeFloat32, catalog.TypeFloat64:
			vals, nextPos, ok := decodeVecRawLE[float64](buf, pos, colEnd, n)
			if !ok {
				return cachedChunk{}, false
			}
			dst.Float64s = vals
			pos = nextPos
		case catalog.TypeString, catalog.TypeJSON, catalog.TypeUUID, catalog.TypeNumeric:
			if pos+4+n*4 > colEnd {
				return cachedChunk{}, false
			}
			totalStr := int(binary.LittleEndian.Uint32(buf[pos : pos+4]))
			pos += 4
			lensPos := pos
			pos += n * 4
			if pos+totalStr > colEnd {
				return cachedChunk{}, false
			}
			arena := make([]byte, totalStr)
			copy(arena, buf[pos:pos+totalStr])
			pos += totalStr
			dst.StrArena = arena
			dst.Strings = make([]string, n)
			off := 0
			var minS, maxS string
			hasS := false
			for r := 0; r < n; r++ {
				ln := int(binary.LittleEndian.Uint32(buf[lensPos+r*4 : lensPos+(r+1)*4]))
				if ln > 0 {
					sv := unsafe.String(&arena[off], ln)
					dst.Strings[r] = sv
					off += ln
				}
				if dst.Zone.Computed && !dst.Zone.AllNull && !dst.Nulls[r] {
					v := dst.Strings[r]
					if !hasS || v < minS {
						minS = v
					}
					if !hasS || v > maxS {
						maxS = v
					}
					hasS = true
				}
			}
			if hasS {
				dst.Zone.MinS = strings.Clone(minS)
				dst.Zone.MaxS = strings.Clone(maxS)
			}
		}
		out.Cols[ci] = dst
	}
	return out, true
}
