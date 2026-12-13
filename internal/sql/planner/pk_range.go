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

type pkRangePlan struct {
	Ranges       []executor.IndexKeyRange
	FullyCovered bool
	IsBounded    bool
}

func extractPKRangePlan(table *catalog.Table, where parser.Expression) *pkRangePlan {
	if table == nil || where == nil {
		return nil
	}
	pkIdx := table.PKColIndex()
	if pkIdx < 0 {
		return nil
	}
	pkCol := &table.Columns[pkIdx]
	prefix := storage.EncodeTablePrefix(table.ID)

	if orTerms := splitOrTerms(where); len(orTerms) >= 2 && len(orTerms) <= 64 {
		allRanges := make([]executor.IndexKeyRange, 0, len(orTerms))
		allBounded := true
		for _, br := range orTerms {
			brRanges, cov, bnd := matchPKBranch(table, pkCol, prefix, br)
			if len(brRanges) == 0 || !cov {
				return nil
			}
			allRanges = append(allRanges, brRanges...)
			allBounded = allBounded && bnd
		}
		merged := mergeKeyRanges(allRanges)
		if len(merged) > 0 {
			return &pkRangePlan{Ranges: merged, FullyCovered: true, IsBounded: allBounded}
		}
		return nil
	}

	ranges, cov, bounded := matchPKBranch(table, pkCol, prefix, where)
	if len(ranges) == 0 {
		return nil
	}
	return &pkRangePlan{Ranges: ranges, FullyCovered: cov, IsBounded: bounded}
}

func matchPKBranch(table *catalog.Table, pkCol *catalog.Column, prefix []byte, expr parser.Expression) ([]executor.IndexKeyRange, bool, bool) {
	if pkBytes := ExtractSinglePKBytes(table, expr); pkBytes != nil {
		lo := append(bytes.Clone(prefix), pkBytes...)
		hi := storage.PrefixUpperBound(lo)
		if hi == nil {
			hi = storage.EncodeTableUpperBound(table.ID)
		}
		return []executor.IndexKeyRange{{Lower: lo, Upper: hi}}, true, true
	}
	var terms []parser.Expression
	splitAndTerms(expr, &terms)
	if len(terms) == 0 {
		return nil, false, false
	}
	used := make([]bool, len(terms))
	ranges, _, bounded := matchColRange(terms, used, pkCol, prefix)
	if len(ranges) == 0 {
		return nil, false, false
	}
	allUsed := true
	for _, u := range used {
		if !u {
			allUsed = false
			break
		}
	}
	return ranges, allUsed, bounded
}

func extractOrIndexPlan(table *catalog.Table, where parser.Expression) *IndexPlanSpec {
	if table == nil || len(table.Indexes) == 0 || where == nil {
		return nil
	}
	orTerms := splitOrTerms(where)
	if len(orTerms) < 2 || len(orTerms) > 64 {
		return nil
	}
	for _, idx := range table.Indexes {
		if idx.Method == "hnsw" || len(idx.Columns) == 0 {
			continue
		}
		var allRanges []executor.IndexKeyRange
		okAll := true
		allBounded := true
		for _, br := range orTerms {
			var terms []parser.Expression
			splitAndTerms(br, &terms)
			sp := matchIndexTerms(table, idx, terms)
			if sp == nil || !sp.FullyCovered || len(sp.Ranges) == 0 {
				okAll = false
				break
			}
			allRanges = append(allRanges, sp.Ranges...)
			allBounded = allBounded && sp.IsBounded
		}
		if okAll && len(allRanges) > 0 {
			merged := mergeKeyRanges(allRanges)
			return &IndexPlanSpec{
				Index:        idx,
				Ranges:       merged,
				FullyCovered: true,
				IsEquality:   false,
				IsBounded:    allBounded,
			}
		}
	}
	return nil
}

func splitOrTerms(expr parser.Expression) []parser.Expression {
	bin, ok := expr.(*parser.BinaryOpExpr)
	if !ok || !strings.EqualFold(bin.Op, "OR") {
		return nil
	}
	var out []parser.Expression
	var walk func(parser.Expression)
	walk = func(e parser.Expression) {
		if b, ok := e.(*parser.BinaryOpExpr); ok && strings.EqualFold(b.Op, "OR") {
			walk(b.Left)
			walk(b.Right)
			return
		}
		out = append(out, e)
	}
	walk(expr)
	return out
}

func mergeKeyRanges(ranges []executor.IndexKeyRange) []executor.IndexKeyRange {
	if len(ranges) <= 1 {
		return ranges
	}
	sort.Slice(ranges, func(i, j int) bool {
		if c := bytes.Compare(ranges[i].Lower, ranges[j].Lower); c != 0 {
			return c < 0
		}
		if len(ranges[i].Upper) == 0 {
			return false
		}
		if len(ranges[j].Upper) == 0 {
			return true
		}
		return bytes.Compare(ranges[i].Upper, ranges[j].Upper) < 0
	})
	out := ranges[:0]
	for _, r := range ranges {
		if len(out) == 0 {
			out = append(out, r)
			continue
		}
		last := &out[len(out)-1]
		if len(last.Upper) == 0 || bytes.Compare(r.Lower, last.Upper) <= 0 {
			if len(r.Upper) == 0 {
				last.Upper = nil
			} else if len(last.Upper) > 0 && bytes.Compare(r.Upper, last.Upper) > 0 {
				last.Upper = r.Upper
			}
			continue
		}
		out = append(out, r)
	}
	return out
}

func unwrapAliased(exec executor.Executor) executor.Executor {
	if ae, ok := exec.(*aliasedExecutor); ok {
		return ae.child
	}
	return exec
}

func isSinglePKOrderBy(tbl *catalog.Table, alias string, items []parser.OrderByItem) bool {
	if tbl == nil || len(items) != 1 {
		return false
	}
	pkIdx := tbl.PKColIndex()
	if pkIdx < 0 {
		return false
	}
	cr, ok := items[0].Expr.(*parser.ColumnRefExpr)
	if !ok {
		return false
	}
	if cr.Table != "" && !strings.EqualFold(cr.Table, tbl.Name) && (alias == "" || !strings.EqualFold(cr.Table, alias)) {
		return false
	}
	return strings.EqualFold(cr.Name, tbl.Columns[pkIdx].Name)
}

func canElideOrderBy(exec executor.Executor, tbl *catalog.Table, alias string, stmt *parser.SelectStmt, hasAgg bool, txn *storage.Txn) (elide bool, reverse bool) {
	if stmt.Distinct || len(stmt.Joins) > 0 || hasAgg || len(stmt.OrderBy) != 1 {
		return false, false
	}
	if txn == nil || txn.HasPendingWrites() {
		return false, false
	}
	inner := unwrapAliased(exec)
	if _, isPG := inner.(*executor.PointGetExecutor); isPG {
		return true, false
	}
	if sc, isScan := inner.(*executor.ScanExecutor); isScan {
		if len(sc.Ranges()) <= 1 && isSinglePKOrderBy(tbl, alias, stmt.OrderBy) {
			return true, stmt.OrderBy[0].Desc
		}
	}
	if ix, isIdx := inner.(*executor.IndexRangeScanExecutor); isIdx && !stmt.OrderBy[0].Desc && len(ix.Ranges()) == 1 {
		idx := ix.Index()
		if len(idx.Columns) == 1 {
			if cr, ok := stmt.OrderBy[0].Expr.(*parser.ColumnRefExpr); ok {
				if cr.Table == "" || strings.EqualFold(cr.Table, tbl.Name) || (alias != "" && strings.EqualFold(cr.Table, alias)) {
					return strings.EqualFold(cr.Name, idx.Columns[0]), false
				}
			}
		}
	}
	return false, false
}
