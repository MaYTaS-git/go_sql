package executor

import (
	"bytes"
	"slices"
	"strings"

	"gosql/internal/catalog"
)

func siftUpHeap(h []sortItem, i int, better func(a, b sortItem) bool) {
	for i > 0 {
		p := (i - 1) / 2
		if !better(h[p], h[i]) {
			break
		}
		h[p], h[i] = h[i], h[p]
		i = p
	}
}

func siftDownHeap(h []sortItem, i int, better func(a, b sortItem) bool) {
	n := len(h)
	for {
		l := 2*i + 1
		if l >= n {
			break
		}
		worst := l
		if r := l + 1; r < n && better(h[worst], h[r]) {
			worst = r
		}
		if !better(h[i], h[worst]) {
			break
		}
		h[i], h[worst] = h[worst], h[i]
		i = worst
	}
}

func siftDownTopK[T any](h []T, better func(a, b T) bool) {
	n := len(h)
	i := 0
	for {
		l := (i << 1) + 1
		if l >= n {
			break
		}
		worst := l
		if r := l + 1; r < n && better(h[worst], h[r]) {
			worst = r
		}
		if !better(h[i], h[worst]) {
			break
		}
		h[i], h[worst] = h[worst], h[i]
		i = worst
	}
}

func appendChunkRowSlot(chunks []*BatchChunk, schema []catalog.Column, src *BatchChunk, srcLogical, srcActual int) ([]*BatchChunk, uint32) {
	var dst *BatchChunk
	if len(chunks) > 0 {
		last := chunks[len(chunks)-1]
		if last.Length < last.Capacity {
			dst = last
		}
	}
	if dst == nil {
		dst = AllocChunk(schema)
		chunks = append(chunks, dst)
	}
	rowIdx := dst.Length
	copyChunkRowToSlot(dst, rowIdx, src, srcLogical, srcActual)
	dst.Length++
	dst.RawLen = dst.Length
	slot := (uint32(len(chunks)-1) << 16) | uint32(rowIdx)
	return chunks, slot
}

func copyChunkRowToSlot(dst *BatchChunk, dstRow int, src *BatchChunk, srcLogical, srcActual int) {
	for c := range dst.Columns {
		dc := &dst.Columns[c]
		sc := &src.Columns[c]
		if sc.Nulls[srcActual] {
			dc.Nulls[dstRow] = true
			continue
		}
		dc.Nulls[dstRow] = false
		switch dc.Type {
		case catalog.TypeBool:
			dc.Bools[dstRow] = sc.Bools[srcActual]
		case catalog.TypeInt16, catalog.TypeInt32, catalog.TypeInt64, catalog.TypeTimestamp:
			dc.Int64s[dstRow] = sc.Int64s[srcActual]
		case catalog.TypeFloat32, catalog.TypeFloat64:
			dc.Float64s[dstRow] = sc.Float64s[srcActual]
		case catalog.TypeString, catalog.TypeJSON, catalog.TypeUUID, catalog.TypeNumeric:
			dc.Strings[dstRow] = strings.Clone(sc.Strings[srcActual])
		case catalog.TypeBytes:
			dc.Bytes[dstRow] = bytes.Clone(sc.Bytes[srcActual])
		case catalog.TypeVector:
			dc.Vectors[dstRow] = slices.Clone(sc.Vectors[srcActual])
		default:
			v := src.GetValue(c, srcLogical)
			if v == nil {
				dc.Nulls[dstRow] = true
			} else if sVal, ok := v.(string); ok {
				dc.Strings[dstRow] = strings.Clone(sVal)
			} else if iVal, ok := v.(int64); ok {
				dc.Int64s[dstRow] = iVal
			} else if fVal, ok := v.(float64); ok {
				dc.Float64s[dstRow] = fVal
			} else if bVal, ok := v.(bool); ok {
				dc.Bools[dstRow] = bVal
			}
		}
	}
}

func gatherChunkRefs(out *BatchChunk, owned []*BatchChunk, refs []uint32) {
	n := len(refs)
	for c := range out.Columns {
		dc := &out.Columns[c]
		switch dc.Type {
		case catalog.TypeBool:
			for i, ref := range refs {
				sc := &owned[ref>>16].Columns[c]
				r := int(ref & 0xFFFF)
				if sc.Nulls[r] {
					dc.Nulls[i] = true
				} else {
					dc.Bools[i] = sc.Bools[r]
				}
			}
		case catalog.TypeInt16, catalog.TypeInt32, catalog.TypeInt64, catalog.TypeTimestamp:
			for i, ref := range refs {
				sc := &owned[ref>>16].Columns[c]
				r := int(ref & 0xFFFF)
				if sc.Nulls[r] {
					dc.Nulls[i] = true
				} else {
					dc.Int64s[i] = sc.Int64s[r]
				}
			}
		case catalog.TypeFloat32, catalog.TypeFloat64:
			for i, ref := range refs {
				sc := &owned[ref>>16].Columns[c]
				r := int(ref & 0xFFFF)
				if sc.Nulls[r] {
					dc.Nulls[i] = true
				} else {
					dc.Float64s[i] = sc.Float64s[r]
				}
			}
		case catalog.TypeString, catalog.TypeJSON, catalog.TypeUUID, catalog.TypeNumeric:
			for i, ref := range refs {
				sc := &owned[ref>>16].Columns[c]
				r := int(ref & 0xFFFF)
				if sc.Nulls[r] {
					dc.Nulls[i] = true
				} else {
					dc.Strings[i] = sc.Strings[r]
				}
			}
		case catalog.TypeBytes:
			for i, ref := range refs {
				sc := &owned[ref>>16].Columns[c]
				r := int(ref & 0xFFFF)
				if sc.Nulls[r] {
					dc.Nulls[i] = true
				} else {
					dc.Bytes[i] = sc.Bytes[r]
				}
			}
		case catalog.TypeVector:
			for i, ref := range refs {
				sc := &owned[ref>>16].Columns[c]
				r := int(ref & 0xFFFF)
				if sc.Nulls[r] {
					dc.Nulls[i] = true
				} else {
					dc.Vectors[i] = sc.Vectors[r]
				}
			}
		default:
			for i, ref := range refs {
				ch := owned[ref>>16]
				r := int(ref & 0xFFFF)
				v := ch.GetValue(c, r)
				if v == nil {
					dc.Nulls[i] = true
				} else if sv, ok := v.(string); ok {
					dc.Strings[i] = sv
				} else if iv, ok := v.(int64); ok {
					dc.Int64s[i] = iv
				} else if fv, ok := v.(float64); ok {
					dc.Float64s[i] = fv
				} else if bv, ok := v.(bool); ok {
					dc.Bools[i] = bv
				}
			}
		}
	}
	out.Length = n
	out.RawLen = n
}
