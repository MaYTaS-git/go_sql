package executor

import (
	"strings"

	"gosql/internal/catalog"
	"gosql/internal/sql/parser"
)

type isNullVectorKernel struct {
	colIdx int
	not    bool
}

func (k *isNullVectorKernel) EvalVector(chunk *BatchChunk, outSel []uint16) int {
	nulls := chunk.Columns[k.colIdx].Nulls
	n := chunk.Length
	count := 0
	if k.not {
		for i := range n {
			if !nulls[i] {
				outSel[count] = uint16(i)
				count++
			}
		}
		return count
	}
	for i := range n {
		if nulls[i] {
			outSel[count] = uint16(i)
			count++
		}
	}
	return count
}

type notVectorKernel struct {
	inner VectorPredicate
}

func (k *notVectorKernel) EvalVector(chunk *BatchChunk, outSel []uint16) int {
	var matched [DefaultBatchSize]uint16
	cnt := k.inner.EvalVector(chunk, matched[:])
	var bits [16]uint64
	for i := range cnt {
		idx := matched[i]
		bits[idx>>6] |= 1 << (idx & 63)
	}
	outCount := 0
	for i := range chunk.Length {
		if bits[i>>6]&(1<<(i&63)) == 0 {
			outSel[outCount] = uint16(i)
			outCount++
		}
	}
	return outCount
}

type inInt64VectorKernel struct {
	colIdx int
	set    map[int64]struct{}
	vals   []int64
}

func (k *inInt64VectorKernel) EvalVector(chunk *BatchChunk, outSel []uint16) int {
	col := &chunk.Columns[k.colIdx]
	slice, nulls := col.Int64s, col.Nulls
	n := chunk.Length
	count := 0
	if len(k.vals) <= 8 {
		vals := k.vals
		for i := range n {
			if nulls[i] {
				continue
			}
			v := slice[i]
			for _, t := range vals {
				if v == t {
					outSel[count] = uint16(i)
					count++
					break
				}
			}
		}
		return count
	}
	for i := range n {
		if !nulls[i] {
			if _, ok := k.set[slice[i]]; ok {
				outSel[count] = uint16(i)
				count++
			}
		}
	}
	return count
}

type inStringVectorKernel struct {
	colIdx int
	set    map[string]struct{}
}

func (k *inStringVectorKernel) EvalVector(chunk *BatchChunk, outSel []uint16) int {
	col := &chunk.Columns[k.colIdx]
	slice, nulls := col.Strings, col.Nulls
	count := 0
	for i := range chunk.Length {
		if !nulls[i] {
			if _, ok := k.set[slice[i]]; ok {
				outSel[count] = uint16(i)
				count++
			}
		}
	}
	return count
}

type stringLikeVectorKernel struct {
	colIdx int
	mode   int // 0=prefix, 1=suffix, 2=contains
	pat    string
	icase  bool
}

func (k *stringLikeVectorKernel) EvalVector(chunk *BatchChunk, outSel []uint16) int {
	col := &chunk.Columns[k.colIdx]
	slice, nulls := col.Strings, col.Nulls
	count := 0
	for i := range chunk.Length {
		if nulls[i] {
			continue
		}
		s := slice[i]
		if k.icase {
			s = strings.ToLower(s)
		}
		matched := false
		switch k.mode {
		case 0:
			matched = strings.HasPrefix(s, k.pat)
		case 1:
			matched = strings.HasSuffix(s, k.pat)
		case 2:
			matched = strings.Contains(s, k.pat)
		}
		if matched {
			outSel[count] = uint16(i)
			count++
		}
	}
	return count
}

func compileExtraVectorPredicate(expr parser.Expression, schema []catalog.Column) VectorPredicate {
	switch e := expr.(type) {
	case *parser.IsNullExpr:
		if cr, ok := e.Expr.(*parser.ColumnRefExpr); ok {
			if ci := findColIndex(schema, cr.Name); ci >= 0 {
				return &isNullVectorKernel{colIdx: ci, not: e.Not}
			}
		}
	case *parser.UnaryOpExpr:
		if strings.EqualFold(e.Op, "NOT") {
			if sub := CompileVectorPredicate(e.Expr, schema); sub != nil {
				return &notVectorKernel{inner: sub}
			}
		}
	case *parser.BetweenExpr:
		if !e.Not {
			if cr, ok := e.Expr.(*parser.ColumnRefExpr); ok {
				if l1, ok1 := e.Low.(*parser.LiteralExpr); ok1 {
					if l2, ok2 := e.High.(*parser.LiteralExpr); ok2 {
						if ci := findColIndex(schema, cr.Name); ci >= 0 {
							k1 := makeComparisonKernel(ci, ">=", l1, schema[ci].Type)
							k2 := makeComparisonKernel(ci, "<=", l2, schema[ci].Type)
							if k1 != nil && k2 != nil {
								return &andVectorKernel{left: k1, right: k2}
							}
						}
					}
				}
			}
		}
	case *parser.InExpr:
		if !e.Not && e.Subquery == nil && len(e.Values) > 0 && len(e.Values) <= 64 {
			if cr, ok := e.Expr.(*parser.ColumnRefExpr); ok {
				if ci := findColIndex(schema, cr.Name); ci >= 0 {
					return compileInKernel(ci, schema[ci].Type, e.Values)
				}
			}
		}
	}
	return nil
}

func compileInKernel(colIdx int, dt catalog.DataType, values []parser.Expression) VectorPredicate {
	switch dt {
	case catalog.TypeInt16, catalog.TypeInt32, catalog.TypeInt64, catalog.TypeTimestamp:
		vals := make([]int64, 0, len(values))
		set := make(map[int64]struct{}, len(values))
		for _, ve := range values {
			lit, ok := ve.(*parser.LiteralExpr)
			if !ok {
				return nil
			}
			var iv int64
			switch v := lit.Value.(type) {
			case int64:
				iv = v
			case int:
				iv = int64(v)
			case float64:
				iv = int64(v)
			default:
				return nil
			}
			vals = append(vals, iv)
			set[iv] = struct{}{}
		}
		return &inInt64VectorKernel{colIdx: colIdx, vals: vals, set: set}
	case catalog.TypeString, catalog.TypeJSON, catalog.TypeUUID:
		set := make(map[string]struct{}, len(values))
		for _, ve := range values {
			lit, ok := ve.(*parser.LiteralExpr)
			if !ok {
				return nil
			}
			s, ok := lit.Value.(string)
			if !ok {
				return nil
			}
			set[s] = struct{}{}
		}
		return &inStringVectorKernel{colIdx: colIdx, set: set}
	}
	return nil
}

func compileLikeKernel(colIdx int, op, pat string) VectorPredicate {
	if strings.ContainsRune(pat, '_') {
		return nil
	}
	icase := strings.EqualFold(op, "ILIKE")
	if icase {
		pat = strings.ToLower(pat)
	}
	if strings.Count(pat, "%") == 1 {
		if strings.HasSuffix(pat, "%") {
			return &stringLikeVectorKernel{colIdx: colIdx, mode: 0, pat: pat[:len(pat)-1], icase: icase}
		}
		if strings.HasPrefix(pat, "%") {
			return &stringLikeVectorKernel{colIdx: colIdx, mode: 1, pat: pat[1:], icase: icase}
		}
	} else if strings.Count(pat, "%") == 2 && strings.HasPrefix(pat, "%") && strings.HasSuffix(pat, "%") {
		return &stringLikeVectorKernel{colIdx: colIdx, mode: 2, pat: pat[1 : len(pat)-1], icase: icase}
	}
	return nil
}
