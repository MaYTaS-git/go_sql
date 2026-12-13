package planner

import (
	"fmt"
	"strings"

	"gosql/internal/catalog"
	"gosql/internal/sql/executor"
	"gosql/internal/sql/parser"
	"gosql/internal/storage"
)

// Planner converts parsed AST statements into physical execution operator pipelines.
type Planner struct {
	catalog *catalog.Catalog
	engine  *storage.Engine
	ctes    map[string]*catalog.VirtualTable
}

// NewPlanner creates a new Planner instance.
func NewPlanner(cat *catalog.Catalog, engine *storage.Engine) *Planner {
	return &Planner{
		catalog: cat,
		engine:  engine,
	}
}

// BuildPhysicalPlan converts an AST statement into an executable physical operator tree.
func (p *Planner) BuildPhysicalPlan(stmt parser.Statement, dbName string, txn *storage.Txn) (executor.Executor, error) {
	switch s := stmt.(type) {
	case *parser.SelectStmt:
		return p.buildSelectPlan(s, dbName, txn)
	default:
		return nil, fmt.Errorf("unsupported statement for plan building: %T", stmt)
	}
}

func (p *Planner) buildSelectPlan(stmt *parser.SelectStmt, dbName string, txn *storage.Txn) (executor.Executor, error) {
	// Materialize CTEs (WITH ...) into virtual relations scoped to this query
	if len(stmt.CTEs) > 0 {
		if p.ctes == nil {
			p.ctes = make(map[string]*catalog.VirtualTable, len(stmt.CTEs))
		}
		for _, cte := range stmt.CTEs {
			plan, err := p.buildSelectPlan(cte.Query, dbName, txn)
			if err != nil {
				return nil, err
			}
			cols, rows, err := materializePlan(plan)
			if err != nil {
				return nil, err
			}
			for i := range cte.Cols {
				if i < len(cols) {
					cols[i].Name = cte.Cols[i]
				}
			}
			p.ctes[strings.ToLower(cte.Name)] = &catalog.VirtualTable{Columns: cols, Rows: rows}
		}
	}

	// Dual/Scalar select (no FROM clause e.g. SELECT 1+1, version())
	if stmt.From == "" && stmt.FromSubquery == nil {
		dummySchema := []catalog.Column{{ID: 1, Name: "dummy", Type: catalog.TypeInt64}}
		base := executor.NewValuesExecutor(dummySchema, [][]any{{int64(1)}})
		proj := executor.NewProjectionExecutor(base, stmt.Items)
		return applyUnionIfAny(p, proj, stmt, dbName, txn)
	}

	var current executor.Executor
	var baseTable *catalog.Table
	var err error
	usedFastPointOrIndex := false
	aggHandled := false
	whereExpr := p.decorrelateWhere(stmt.Where, dbName, txn)
	hasLimit := stmt.Limit != nil || stmt.Offset != nil

	hasAgg := len(stmt.GroupBy) > 0 || stmt.Having != nil
	if !hasAgg {
		for _, item := range stmt.Items {
			if isAggregateExpr(item.Expr) {
				hasAgg = true
				break
			}
		}
	}

	if stmt.FromSubquery == nil && len(stmt.Joins) == 0 && p.ctes[strings.ToLower(stmt.From)] == nil &&
		(stmt.FromSchema == "" || strings.EqualFold(stmt.FromSchema, "public")) {
		if tbl, tblErr := p.catalog.GetTable(dbName, stmt.From); tblErr == nil {
			baseTable = tbl
			if whereExpr != nil {
				current, usedFastPointOrIndex = p.chooseBaseTableAccess(tbl, stmt, whereExpr, hasLimit, txn)
			}
			if current == nil && !hasAgg {
				if vecExec, ok := p.tryBuildVectorIndexPlan(tbl, stmt, whereExpr, dbName, txn); ok {
					return applyUnionIfAny(p, vecExec, stmt, dbName, txn)
				}
				if whereExpr == nil && !stmt.Distinct && txn != nil && !txn.HasPendingWrites() && isSinglePKOrderBy(tbl, stmt.FromAlias, stmt.OrderBy) {
					current = wrapAliasIfSet(executor.NewScanExecutor(tbl, txn, p.engine), stmt.FromAlias)
					usedFastPointOrIndex = true
				} else if topExec, ok := tryBuildParallelTopKSort(tbl, stmt, whereExpr, txn, p.engine); ok {
					return applyUnionIfAny(p, applyLimitOffset(topExec, stmt), stmt, dbName, txn)
				}
			}
			if current == nil && hasAgg {
				if aggExec, ok := tryBuildParallelScalarAgg(tbl, stmt, whereExpr, txn, p.engine); ok {
					return applyUnionIfAny(p, applyLimitOffset(aggExec, stmt), stmt, dbName, txn)
				}
				if grpExec, ok := tryBuildParallelGroupAgg(tbl, stmt, whereExpr, txn, p.engine); ok {
					current = grpExec
					usedFastPointOrIndex = true
					aggHandled = true
				}
			}
			if current == nil {
				if psExec, consumed := buildBaseScanOrParallel(tbl, stmt, whereExpr, hasAgg, txn, p.engine); psExec != nil {
					current = psExec
					usedFastPointOrIndex = consumed
				}
			}
		}
	}

	if current == nil {
		baseAlias := stmt.FromAlias
		if baseAlias == "" {
			baseAlias = stmt.From
		}
		current, baseTable, err = p.resolveRelation(stmt.FromSchema, stmt.From, baseAlias, stmt.FromSubquery, dbName, txn)
		if err != nil {
			return nil, err
		}

		for _, join := range stmt.Joins {
			jAlias := join.Alias
			if jAlias == "" {
				jAlias = join.Table
			}
			rightExec, _, err := p.resolveRelation(join.Schema, join.Table, jAlias, join.FromSubquery, dbName, txn)
			if err != nil {
				return nil, err
			}
			jType := join.Type
			onExpr := join.On
			if strings.EqualFold(jType, "CROSS") && onExpr == nil && whereExpr != nil {
				if lk, rk := extractCrossEquiJoin(whereExpr, current.Schema(), rightExec.Schema()); lk != nil {
					jType = "INNER"
					onExpr = &parser.BinaryOpExpr{Left: lk, Op: "=", Right: rk}
				}
			}
			leftKey, rightKey := extractJoinEquiPair(onExpr)
			var residual parser.Expression
			if binOp, ok := onExpr.(*parser.BinaryOpExpr); !ok || (binOp.Op != "=" && binOp.Op != "==") {
				residual = onExpr
			}
			current = executor.NewTypedHashJoinExecutorWithOn(current, rightExec, jType, leftKey, rightKey, residual)
		}
	}
	if scanExec, ok := unwrapAliased(current).(*executor.ScanExecutor); ok && baseTable != nil {
		pushProjectionDown(scanExec, baseTable, stmt)
	}

	if !usedFastPointOrIndex && whereExpr != nil {
		current = executor.NewFilterExecutor(current, whereExpr)
	}

	if !aggHandled {
		if hasAgg {
			current = executor.NewAggregateExecutorWithHaving(current, stmt.GroupBy, stmt.Items, stmt.Having)
		} else {
			current = executor.NewProjectionExecutor(current, stmt.Items)
		}
	}

	if stmt.Distinct {
		current = executor.NewDistinctExecutor(current)
	}

	var limitVal int64 = -1
	var offsetVal int64 = 0
	if stmt.Limit != nil {
		if lit, ok := stmt.Limit.(*parser.LiteralExpr); ok {
			if n, ok := lit.Value.(int64); ok {
				limitVal = n
			}
		}
	}
	if stmt.Offset != nil {
		if lit, ok := stmt.Offset.(*parser.LiteralExpr); ok {
			if n, ok := lit.Value.(int64); ok {
				offsetVal = n
			}
		}
	}

	if len(stmt.OrderBy) > 0 {
		if elide, rev := canElideOrderBy(current, baseTable, stmt.FromAlias, stmt, hasAgg, txn); elide {
			if rev {
				if sc, ok := unwrapAliased(current).(*executor.ScanExecutor); ok {
					sc.SetReverse(true)
				}
			}
		} else if limitVal >= 0 && offsetVal >= 0 {
			current = executor.NewTopKSortExecutor(current, stmt.OrderBy, int(limitVal+offsetVal))
		} else {
			current = executor.NewSortExecutor(current, stmt.OrderBy)
		}
	}

	if limitVal >= 0 || offsetVal > 0 {
		current = executor.NewLimitExecutor(current, limitVal, offsetVal)
	}

	return applyUnionIfAny(p, current, stmt, dbName, txn)
}

func applyLimitOffset(exec executor.Executor, stmt *parser.SelectStmt) executor.Executor {
	var limitVal int64 = -1
	var offsetVal int64
	if stmt.Limit != nil {
		if lit, ok := stmt.Limit.(*parser.LiteralExpr); ok {
			if n, ok := lit.Value.(int64); ok {
				limitVal = n
			}
		}
	}
	if stmt.Offset != nil {
		if lit, ok := stmt.Offset.(*parser.LiteralExpr); ok {
			if n, ok := lit.Value.(int64); ok {
				offsetVal = n
			}
		}
	}
	if limitVal >= 0 || offsetVal > 0 {
		return executor.NewLimitExecutor(exec, limitVal, offsetVal)
	}
	return exec
}

func (p *Planner) resolveRelation(schema, table, alias string, sub *parser.SelectStmt, dbName string, txn *storage.Txn) (executor.Executor, *catalog.Table, error) {
	var exec executor.Executor
	var tbl *catalog.Table

	if sub != nil {
		subPlan, err := p.buildSelectPlan(sub, dbName, txn)
		if err != nil {
			return nil, nil, err
		}
		cols, rows, err := materializePlan(subPlan)
		if err != nil {
			return nil, nil, err
		}
		exec = executor.NewValuesExecutor(cols, rows)
	} else if cte, ok := p.ctes[strings.ToLower(table)]; ok && schema == "" {
		exec = executor.NewValuesExecutor(cte.Columns, cte.Rows)
	} else if schema != "" {
		if vt, ok := p.catalog.LookupVirtualTable(dbName, schema, table); ok {
			exec = executor.NewValuesExecutor(vt.Columns, vt.Rows)
		} else if strings.EqualFold(schema, "public") {
			t, err := p.catalog.GetTable(dbName, table)
			if err != nil {
				return nil, nil, err
			}
			tbl = t
			exec = executor.NewScanExecutor(t, txn, p.engine)
		} else {
			return nil, nil, fmt.Errorf("table %q.%q does not exist", schema, table)
		}
	} else {
		if t, err := p.catalog.GetTable(dbName, table); err == nil {
			tbl = t
			exec = executor.NewScanExecutor(t, txn, p.engine)
		} else if vt, ok := p.catalog.LookupVirtualTable(dbName, "", table); ok {
			exec = executor.NewValuesExecutor(vt.Columns, vt.Rows)
		} else {
			return nil, nil, err
		}
	}

	if alias != "" {
		exec = newAliasedExecutor(exec, alias)
	}
	return exec, tbl, nil
}
