package planner

import (
	"gosql/internal/catalog"
	"gosql/internal/sql/executor"
	"gosql/internal/sql/parser"
	"gosql/internal/storage"
)

func (p *Planner) chooseBaseTableAccess(
	tbl *catalog.Table,
	stmt *parser.SelectStmt,
	whereExpr parser.Expression,
	hasLimit bool,
	txn *storage.Txn,
) (executor.Executor, bool) {
	if pkBytes := ExtractSinglePKBytes(tbl, whereExpr); pkBytes != nil {
		return executor.NewPointGetExecutor(tbl, txn, pkBytes), true
	}

	idxSpec := ExtractBestIndexPlan(tbl, whereExpr, hasLimit, GlobalStats)
	if idxSpec == nil {
		idxSpec = extractOrIndexPlan(tbl, whereExpr)
	}
	pkPlan := extractPKRangePlan(tbl, whereExpr)

	usePK := false
	if pkPlan != nil {
		pkScore := 30.0
		if pkPlan.IsBounded {
			pkScore = 12.0
		}
		if idxSpec == nil {
			if pkPlan.IsBounded || hasLimit {
				usePK = true
			} else if rc, ok := GlobalStats.GetRowCount(tbl.ID); !ok || rc >= 5000 {
				usePK = true
			}
		} else {
			idxScore := 40.0
			if idxSpec.IsEquality {
				idxScore = 1.0
			} else if idxSpec.IsBounded {
				idxScore = 15.0
			}
			usePK = pkScore < idxScore
		}
	}

	if usePK {
		sc := executor.NewScanExecutor(tbl, txn, p.engine)
		sc.SetKeyRanges(pkPlan.Ranges)
		return wrapAliasIfSet(sc, stmt.FromAlias), pkPlan.FullyCovered
	}
	if idxSpec != nil {
		ix := executor.NewIndexRangeScanExecutor(tbl, idxSpec.Index, txn, p.engine, idxSpec.Ranges)
		if needed, allCols := computeNeededCols(tbl, stmt); !allCols {
			ix.SetNeededCols(needed)
		}
		return wrapAliasIfSet(ix, stmt.FromAlias), idxSpec.FullyCovered
	}
	return nil, false
}

func wrapAliasIfSet(exec executor.Executor, alias string) executor.Executor {
	if alias != "" {
		return newAliasedExecutor(exec, alias)
	}
	return exec
}
