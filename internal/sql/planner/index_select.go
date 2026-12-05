package planner

import (
	"strings"

	"gosql/internal/catalog"
	"gosql/internal/sql/executor"
	"gosql/internal/sql/parser"
	"gosql/internal/storage"
)

// IndexPlanSpec describes an index range/equality/IN seek plan and whether the filter was fully consumed.
type IndexPlanSpec struct {
	Index        catalog.Index
	Ranges       []executor.IndexKeyRange
	FullyCovered bool
	IsEquality   bool
	IsBounded    bool
}

// ExtractBestIndexPlan chooses the highest-selectivity composite/range/IN index plan under CBO thresholds.
func ExtractBestIndexPlan(table *catalog.Table, where parser.Expression, hasLimit bool, stats *StatsCatalog) *IndexPlanSpec {
	if table == nil || len(table.Indexes) == 0 || where == nil {
		return nil
	}

	var terms []parser.Expression
	splitAndTerms(where, &terms)

	var best *IndexPlanSpec
	bestScore := 1e9

	for _, idx := range table.Indexes {
		if idx.Method == "hnsw" {
			continue
		}
		spec := matchIndexTerms(table, idx, terms)
		if spec == nil {
			continue
		}
		score := 100.0
		if spec.IsEquality {
			score = 1.0
		} else if spec.IsBounded {
			score = 15.0
		} else {
			score = 40.0
		}
		if spec.FullyCovered {
			score -= 0.5
		}
		// Cost check: avoid unselective open range index scans when table row count is small or without LIMIT.
		if !spec.IsEquality && !spec.IsBounded && !hasLimit {
			if rc, ok := stats.GetRowCount(table.ID); ok && rc < 5000 {
				continue
			}
		}
		if score < bestScore {
			bestScore = score
			best = spec
		}
	}
	return best
}

func splitAndTerms(expr parser.Expression, out *[]parser.Expression) {
	if expr == nil {
		return
	}
	if bin, ok := expr.(*parser.BinaryOpExpr); ok && strings.EqualFold(bin.Op, "AND") {
		splitAndTerms(bin.Left, out)
		splitAndTerms(bin.Right, out)
		return
	}
	*out = append(*out, expr)
}

func matchIndexTerms(table *catalog.Table, idx catalog.Index, terms []parser.Expression) *IndexPlanSpec {
	if len(idx.Columns) == 0 {
		return nil
	}
	used := make([]bool, len(terms))
	basePrefix := storage.EncodeIndexPrefix(table.ID, idx.ID, nil)

	// Check single-column IN (...) on leading column if no equality match precedes it.
	var prefixBuf []byte
	prefixBuf = append(prefixBuf, basePrefix...)
	matchedCols := 0

	for ci, colName := range idx.Columns {
		col, _, ok := table.GetColumn(colName)
		if !ok {
			break
		}
		eqIdx := -1
		var eqBytes []byte
		for ti, t := range terms {
			if used[ti] {
				continue
			}
			if b := matchColEquality(t, col); b != nil {
				eqIdx = ti
				eqBytes = b
				break
			}
		}
		if eqIdx >= 0 {
			used[eqIdx] = true
			prefixBuf = append(prefixBuf, eqBytes...)
			matchedCols = ci + 1
			continue
		}

		// Trailing column can match range (>, >=, <, <=, BETWEEN) or IN (...) on leading col!
		rng, consumed, bounded := matchColRange(terms, used, col, prefixBuf)
		if rng != nil {
			allConsumed := true
			for _, u := range used {
				if !u {
					allConsumed = false
					break
				}
			}
			_ = consumed
			return &IndexPlanSpec{
				Index:        idx,
				Ranges:       rng,
				FullyCovered: allConsumed && ci == matchedCols,
				IsEquality:   false,
				IsBounded:    bounded,
			}
		}
		break
	}

	if matchedCols == 0 {
		return nil
	}
	upper := storage.PrefixUpperBound(prefixBuf)
	if upper == nil {
		upper = storage.EncodeIndexTableUpperBound(table.ID)
	}
	allUsed := true
	for _, u := range used {
		if !u {
			allUsed = false
			break
		}
	}
	return &IndexPlanSpec{
		Index:        idx,
		Ranges:       []executor.IndexKeyRange{{Lower: prefixBuf, Upper: upper}},
		FullyCovered: allUsed,
		IsEquality:   matchedCols == len(idx.Columns),
		IsBounded:    true,
	}
}

func matchColEquality(expr parser.Expression, col *catalog.Column) []byte {
	bin, ok := expr.(*parser.BinaryOpExpr)
	if !ok || (bin.Op != "=" && bin.Op != "==") {
		return nil
	}
	c, l := extractColLitPair(bin)
	if c == nil || l == nil || !strings.EqualFold(c.Name, col.Name) {
		return nil
	}
	return encodeColLiteralKey(col.Type, l.Value)
}
