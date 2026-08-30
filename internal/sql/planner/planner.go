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
	// Dual/Scalar select (no FROM clause e.g. SELECT 1+1, version())
	if stmt.From == "" {
		dummySchema := []catalog.Column{{ID: 1, Name: "dummy", Type: catalog.TypeInt64}}
		base := executor.NewValuesExecutor(dummySchema, [][]any{{int64(1)}})
		return executor.NewProjectionExecutor(base, stmt.Items), nil
	}

	table, err := p.catalog.GetTable(dbName, stmt.From)
	if err != nil {
		return nil, err
	}

	var current executor.Executor

	// Fast-path: O(1) Point lookup by Primary Key
	if len(stmt.Joins) == 0 && stmt.Where != nil {
		if pkBytes := ExtractSinglePKBytes(table, stmt.Where); pkBytes != nil {
			current = executor.NewPointGetExecutor(table, txn, pkBytes)
		}
	}

	if current == nil {
		current = executor.NewScanExecutor(table, txn, p.engine)

		// Process JOIN clauses (INNER / LEFT JOIN)
		for _, join := range stmt.Joins {
			jTable, err := p.catalog.GetTable(dbName, join.Table)
			if err != nil {
				return nil, err
			}
			rightScan := executor.NewScanExecutor(jTable, txn, p.engine)

			// Extract equi-join keys from ON clause
			var leftKey, rightKey parser.Expression
			if binOp, ok := join.On.(*parser.BinaryOpExpr); ok && (binOp.Op == "=" || binOp.Op == "==") {
				leftKey = binOp.Left
				rightKey = binOp.Right
			} else {
				leftKey = &parser.LiteralExpr{Value: 1}
				rightKey = &parser.LiteralExpr{Value: 1}
			}

			current = executor.NewHashJoinExecutor(current, rightScan, leftKey, rightKey)
		}

		// Filter operator (WHERE)
		if stmt.Where != nil {
			current = executor.NewFilterExecutor(current, stmt.Where)
		}
	}

	// Check if aggregation needed (GROUP BY or aggregate function in select list)
	hasAgg := len(stmt.GroupBy) > 0
	if !hasAgg {
		for _, item := range stmt.Items {
			if _, ok := item.Expr.(*parser.FuncCallExpr); ok {
				hasAgg = true
				break
			}
		}
	}

	if hasAgg {
		current = executor.NewAggregateExecutor(current, stmt.GroupBy, stmt.Items)
	} else {
		current = executor.NewProjectionExecutor(current, stmt.Items)
	}

	// Sort operator (ORDER BY, including Vector embedding distances)
	if len(stmt.OrderBy) > 0 {
		current = executor.NewSortExecutor(current, stmt.OrderBy)
	}

	// Limit and Offset operator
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

	if limitVal >= 0 || offsetVal > 0 {
		current = executor.NewLimitExecutor(current, limitVal, offsetVal)
	}

	return current, nil
}

// ExtractSinglePKBytes inspects an expression to see if it specifies an equality predicate on the primary key.
func ExtractSinglePKBytes(table *catalog.Table, expr parser.Expression) []byte {
	if len(table.PrimaryKey) != 1 || expr == nil {
		return nil
	}
	pkColID := table.PrimaryKey[0]
	var pkCol *catalog.Column
	for i := range table.Columns {
		if table.Columns[i].ID == pkColID {
			pkCol = &table.Columns[i]
			break
		}
	}
	if pkCol == nil {
		return nil
	}

	binOp, ok := expr.(*parser.BinaryOpExpr)
	if !ok || (binOp.Op != "=" && binOp.Op != "==") {
		return nil
	}

	var colRef *parser.ColumnRefExpr
	var lit *parser.LiteralExpr

	if c, ok := binOp.Left.(*parser.ColumnRefExpr); ok {
		if l, ok := binOp.Right.(*parser.LiteralExpr); ok {
			colRef = c
			lit = l
		}
	} else if c, ok := binOp.Right.(*parser.ColumnRefExpr); ok {
		if l, ok := binOp.Left.(*parser.LiteralExpr); ok {
			colRef = c
			lit = l
		}
	}

	if colRef == nil || lit == nil {
		return nil
	}

	if !strings.EqualFold(colRef.Name, pkCol.Name) {
		return nil
	}

	switch pkCol.Type {
	case catalog.TypeInt64, catalog.TypeInt32:
		var n int64
		switch v := lit.Value.(type) {
		case int64:
			n = v
		case int:
			n = int64(v)
		case float64:
			n = int64(v)
		default:
			return nil
		}
		return storage.EncodeInt64(nil, n)

	case catalog.TypeString:
		if s, ok := lit.Value.(string); ok {
			return storage.EncodeString(nil, s)
		}

	case catalog.TypeBytes:
		if b, ok := lit.Value.([]byte); ok {
			return storage.EncodeString(nil, string(b))
		}
	}

	return nil
}

// SystemFunctionResult evaluates standard PostgreSQL system information functions.
func SystemFunctionResult(fnName string) (any, bool) {
	switch strings.ToLower(fnName) {
	case "version":
		return "PostgreSQL 16.0 (GoSQL High-Performance Engine 1.0.0)", true
	case "current_schema", "current_database":
		return "public", true
	default:
		return nil, false
	}
}
