package planner

import (
	"bytes"
	"sort"
	"strings"

	"gosql/internal/catalog"
	"gosql/internal/sql/executor"
	"gosql/internal/sql/parser"
	"gosql/internal/storage"
)

func matchColRange(terms []parser.Expression, used []bool, col *catalog.Column, prefix []byte) ([]executor.IndexKeyRange, bool, bool) {
	for ti, t := range terms {
		if used[ti] {
			continue
		}
		if btw, ok := t.(*parser.BetweenExpr); ok && !btw.Not {
			if cr, ok := btw.Expr.(*parser.ColumnRefExpr); ok && strings.EqualFold(cr.Name, col.Name) {
				if l1, ok1 := btw.Low.(*parser.LiteralExpr); ok1 {
					if l2, ok2 := btw.High.(*parser.LiteralExpr); ok2 {
						b1 := encodeColLiteralKey(col.Type, l1.Value)
						b2 := encodeColLiteralKey(col.Type, l2.Value)
						if b1 != nil && b2 != nil {
							used[ti] = true
							lo := append(bytes.Clone(prefix), b1...)
							hiPrefix := append(bytes.Clone(prefix), b2...)
							hi := storage.PrefixUpperBound(hiPrefix)
							if hi == nil {
								hi = storage.PrefixUpperBound(prefix)
							}
							return []executor.IndexKeyRange{{Lower: lo, Upper: hi}}, true, true
						}
					}
				}
			}
		}
		if inEx, ok := t.(*parser.InExpr); ok && !inEx.Not && len(inEx.Values) > 0 && len(inEx.Values) <= 64 {
			if cr, ok := inEx.Expr.(*parser.ColumnRefExpr); ok && strings.EqualFold(cr.Name, col.Name) {
				ranges := buildInRanges(prefix, col, inEx.Values)
				if len(ranges) > 0 {
					used[ti] = true
					return ranges, true, true
				}
			}
		}
	}

	var lower []byte
	var upper []byte
	hasLow, hasHigh := false, false

	for ti, t := range terms {
		if used[ti] {
			continue
		}
		bin, ok := t.(*parser.BinaryOpExpr)
		if !ok {
			continue
		}
		cr, lit := extractColLitPair(bin)
		if cr == nil || lit == nil || !strings.EqualFold(cr.Name, col.Name) {
			continue
		}
		op := bin.Op
		if cr != bin.Left {
			op = flipCompareOp(op)
		}
		valB := encodeColLiteralKey(col.Type, lit.Value)
		if valB == nil {
			continue
		}
		kPrefix := append(bytes.Clone(prefix), valB...)
		switch op {
		case ">=":
			if !hasLow || bytes.Compare(kPrefix, lower) > 0 {
				lower = kPrefix
				hasLow = true
			}
			used[ti] = true
		case ">":
			hi := storage.PrefixUpperBound(kPrefix)
			if hi != nil && (!hasLow || bytes.Compare(hi, lower) > 0) {
				lower = hi
				hasLow = true
			}
			used[ti] = true
		case "<":
			if !hasHigh || bytes.Compare(kPrefix, upper) < 0 {
				upper = kPrefix
				hasHigh = true
			}
			used[ti] = true
		case "<=":
			hi := storage.PrefixUpperBound(kPrefix)
			if hi != nil && (!hasHigh || bytes.Compare(hi, upper) < 0) {
				upper = hi
				hasHigh = true
			}
			used[ti] = true
		}
	}

	if !hasLow && !hasHigh {
		return nil, false, false
	}
	if !hasLow {
		lower = bytes.Clone(prefix)
	}
	if !hasHigh {
		upper = storage.PrefixUpperBound(prefix)
	}
	return []executor.IndexKeyRange{{Lower: lower, Upper: upper}}, true, hasLow && hasHigh
}

func buildInRanges(prefix []byte, col *catalog.Column, vals []parser.Expression) []executor.IndexKeyRange {
	type kv struct{ b []byte }
	items := make([]kv, 0, len(vals))
	for _, ve := range vals {
		lit, ok := ve.(*parser.LiteralExpr)
		if !ok {
			return nil
		}
		b := encodeColLiteralKey(col.Type, lit.Value)
		if b == nil {
			return nil
		}
		items = append(items, kv{b: append(bytes.Clone(prefix), b...)})
	}
	sort.Slice(items, func(i, j int) bool { return bytes.Compare(items[i].b, items[j].b) < 0 })
	out := make([]executor.IndexKeyRange, 0, len(items))
	for i, it := range items {
		if i > 0 && bytes.Equal(items[i-1].b, it.b) {
			continue
		}
		up := storage.PrefixUpperBound(it.b)
		if up == nil {
			up = storage.PrefixUpperBound(prefix)
		}
		out = append(out, executor.IndexKeyRange{Lower: it.b, Upper: up})
	}
	return out
}

func flipCompareOp(op string) string {
	switch op {
	case ">":
		return "<"
	case ">=":
		return "<="
	case "<":
		return ">"
	case "<=":
		return ">="
	default:
		return op
	}
}
