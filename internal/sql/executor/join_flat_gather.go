package executor

import "gosql/internal/catalog"

func gatherProbeCols(dst *BatchChunk, colOff int, src *BatchChunk, rows []uint16) {
	n := len(rows)
	for ci := range src.Columns {
		s, d := &src.Columns[ci], &dst.Columns[colOff+ci]
		sn, dn := s.Nulls, d.Nulls
		switch d.Type {
		case catalog.TypeBool:
			sb, db := s.Bools, d.Bools
			for m := 0; m < n; m++ {
				r := rows[m]
				dn[m] = sn[r]
				if !sn[r] {
					db[m] = sb[r]
				}
			}
		case catalog.TypeInt16, catalog.TypeInt32, catalog.TypeInt64, catalog.TypeTimestamp:
			si, di := s.Int64s, d.Int64s
			for m := 0; m < n; m++ {
				r := rows[m]
				dn[m] = sn[r]
				if !sn[r] {
					di[m] = si[r]
				}
			}
		case catalog.TypeFloat32, catalog.TypeFloat64:
			sf, df := s.Float64s, d.Float64s
			for m := 0; m < n; m++ {
				r := rows[m]
				dn[m] = sn[r]
				if !sn[r] {
					df[m] = sf[r]
				}
			}
		case catalog.TypeString, catalog.TypeJSON, catalog.TypeUUID, catalog.TypeNumeric:
			ss, ds := s.Strings, d.Strings
			need := 0
			for m := 0; m < n; m++ {
				r := rows[m]
				if !sn[r] {
					need += len(ss[r])
				}
			}
			if need > 0 && len(d.StrArena) == 0 && cap(d.StrArena) < need {
				capNeed := max(need, DefaultBatchSize*24)
				d.StrArena = make([]byte, 0, capNeed)
			}
			for m := 0; m < n; m++ {
				r := rows[m]
				dn[m] = sn[r]
				if !sn[r] {
					if len(d.StrArena)+len(ss[r]) > cap(d.StrArena) {
						copyArenaStringCell(d, m, ss[r])
					} else {
						ds[m] = appendArenaStr(d, ss[r])
					}
				}
			}
		default:
			for m := 0; m < n; m++ {
				r := rows[m]
				copyCellSlow(d, m, s, int(r))
			}
		}
	}
}

func gatherBuildCols(dst *BatchChunk, colOff, buildWidth int, chunks []*BatchChunk, refs []uint32) {
	if len(refs) == 0 {
		return
	}
	n := len(refs)
	if len(chunks) == 0 {
		for ci := 0; ci < buildWidth; ci++ {
			dn := dst.Columns[colOff+ci].Nulls
			for m := 0; m < n; m++ {
				dn[m] = true
			}
		}
		return
	}
	numCols := len(chunks[0].Columns)
	for ci := 0; ci < numCols; ci++ {
		d := &dst.Columns[colOff+ci]
		dn := d.Nulls
		switch d.Type {
		case catalog.TypeBool:
			db := d.Bools
			for m := 0; m < n; m++ {
				ref := refs[m]
				if ref == flatJoinNullRef {
					dn[m] = true
					continue
				}
				sc := &chunks[ref>>16].Columns[ci]
				r := ref & 0xFFFF
				dn[m] = sc.Nulls[r]
				if !sc.Nulls[r] {
					db[m] = sc.Bools[r]
				}
			}
		case catalog.TypeInt16, catalog.TypeInt32, catalog.TypeInt64, catalog.TypeTimestamp:
			di := d.Int64s
			for m := 0; m < n; m++ {
				ref := refs[m]
				if ref == flatJoinNullRef {
					dn[m] = true
					continue
				}
				sc := &chunks[ref>>16].Columns[ci]
				r := ref & 0xFFFF
				dn[m] = sc.Nulls[r]
				if !sc.Nulls[r] {
					di[m] = sc.Int64s[r]
				}
			}
		case catalog.TypeFloat32, catalog.TypeFloat64:
			df := d.Float64s
			for m := 0; m < n; m++ {
				ref := refs[m]
				if ref == flatJoinNullRef {
					dn[m] = true
					continue
				}
				sc := &chunks[ref>>16].Columns[ci]
				r := ref & 0xFFFF
				dn[m] = sc.Nulls[r]
				if !sc.Nulls[r] {
					df[m] = sc.Float64s[r]
				}
			}
		case catalog.TypeString, catalog.TypeJSON, catalog.TypeUUID, catalog.TypeNumeric:
			ds := d.Strings
			need := 0
			for m := 0; m < n; m++ {
				ref := refs[m]
				if ref == flatJoinNullRef {
					continue
				}
				sc := &chunks[ref>>16].Columns[ci]
				r := ref & 0xFFFF
				if !sc.Nulls[r] {
					need += len(sc.Strings[r])
				}
			}
			if need > 0 && len(d.StrArena) == 0 && cap(d.StrArena) < need {
				capNeed := max(need, DefaultBatchSize*24)
				d.StrArena = make([]byte, 0, capNeed)
			}
			for m := 0; m < n; m++ {
				ref := refs[m]
				if ref == flatJoinNullRef {
					dn[m] = true
					continue
				}
				sc := &chunks[ref>>16].Columns[ci]
				r := ref & 0xFFFF
				dn[m] = sc.Nulls[r]
				if !sc.Nulls[r] {
					sv := sc.Strings[r]
					if len(d.StrArena)+len(sv) > cap(d.StrArena) {
						copyArenaStringCell(d, m, sv)
					} else {
						ds[m] = appendArenaStr(d, sv)
					}
				}
			}
		default:
			for m := 0; m < n; m++ {
				ref := refs[m]
				if ref == flatJoinNullRef {
					dn[m] = true
					continue
				}
				sc := &chunks[ref>>16].Columns[ci]
				copyCellSlow(d, m, sc, int(ref&0xFFFF))
			}
		}
	}
}

func copyCellSlow(d *ColumnVector, dm int, s *ColumnVector, sr int) {
	if s.Nulls[sr] {
		d.Nulls[dm] = true
		return
	}
	d.Nulls[dm] = false
	switch d.Type {
	case catalog.TypeBytes:
		b := s.Bytes[sr]
		cp := make([]byte, len(b))
		copy(cp, b)
		d.Bytes[dm] = cp
	case catalog.TypeVector:
		v := s.Vectors[sr]
		cp := make([]float64, len(v))
		copy(cp, v)
		d.Vectors[dm] = cp
	}
}
