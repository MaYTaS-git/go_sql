package planner

import (
	"strings"

	"gosql/internal/catalog"
	"gosql/internal/sql/executor"
	"gosql/internal/sql/parser"
	"gosql/internal/storage"
)

type aliasedExecutor struct {
	child  executor.Executor
	schema []catalog.Column
}

func newAliasedExecutor(child executor.Executor, alias string) executor.Executor {
	src := child.Schema()
	cols := make([]catalog.Column, len(src))
	copy(cols, src)
	for i := range cols {
		cols[i].TableName = alias
	}
	return &aliasedExecutor{child: child, schema: cols}
}

func (a *aliasedExecutor) Init() error              { return a.child.Init() }
func (a *aliasedExecutor) Next() (*executor.BatchChunk, error) { return a.child.Next() }
func (a *aliasedExecutor) Close() error             { return a.child.Close() }
func (a *aliasedExecutor) Schema() []catalog.Column { return a.schema }

func materializePlan(plan executor.Executor) ([]catalog.Column, [][]any, error) {
	if err := plan.Init(); err != nil {
		return nil, nil, err
	}
	defer plan.Close()
	cols := plan.Schema()
	var rows [][]any
	for {
		chunk, err := plan.Next()
		if err != nil {
			return nil, nil, err
		}
		if chunk == nil {
			break
		}
		for i := 0; i < chunk.Length; i++ {
			r := make([]any, len(cols))
			chunk.GetRow(i, r)
			executor.CloneRowStrings(r)
			rows = append(rows, r)
		}
	}
	return cols, rows, nil
}

func applyUnionIfAny(p *Planner, left executor.Executor, stmt *parser.SelectStmt, dbName string, txn *storage.Txn) (executor.Executor, error) {
	if stmt.Union == nil {
		return left, nil
	}
	right, err := p.buildSelectPlan(stmt.Union, dbName, txn)
	if err != nil {
		return nil, err
	}
	lCols, lRows, err := materializePlan(left)
	if err != nil {
		return nil, err
	}
	_, rRows, err := materializePlan(right)
	if err != nil {
		return nil, err
	}
	combined := append(lRows, rRows...)
	var out executor.Executor = executor.NewValuesExecutor(lCols, combined)
	if !stmt.UnionAll {
		out = executor.NewDistinctExecutor(out)
	}
	return out, nil
}

func isAggregateExpr(expr parser.Expression) bool {
	if expr == nil {
		return false
	}
	switch e := expr.(type) {
	case *parser.FuncCallExpr:
		switch strings.ToUpper(e.Name) {
		case "COUNT", "SUM", "AVG", "MIN", "MAX", "ARRAY_AGG":
			return true
		}
		for _, a := range e.Args {
			if isAggregateExpr(a) {
				return true
			}
		}
	case *parser.BinaryOpExpr:
		return isAggregateExpr(e.Left) || isAggregateExpr(e.Right)
	case *parser.UnaryOpExpr:
		return isAggregateExpr(e.Expr)
	case *parser.CastExpr:
		return isAggregateExpr(e.Expr)
	}
	return false
}

// ExtractSinglePKBytes inspects an expression to see if it specifies an equality predicate on the primary key.
func ExtractSinglePKBytes(table *catalog.Table, expr parser.Expression) []byte {
	return ExtractSinglePKBytesParamsInto(nil, table, expr, nil)
}

// ExtractSinglePKBytesInto encodes the primary key lookup value into dst without allocating if cap suffices.
func ExtractSinglePKBytesInto(dst []byte, table *catalog.Table, expr parser.Expression) []byte {
	return ExtractSinglePKBytesParamsInto(dst, table, expr, nil)
}

// ExtractSinglePKBytesParamsInto resolves an equality predicate (literal or $N ParamExpr) into dst.
func ExtractSinglePKBytesParamsInto(dst []byte, table *catalog.Table, expr parser.Expression, params []any) []byte {
	pkIdx := table.PKColIndex()
	if pkIdx < 0 || expr == nil {
		return nil
	}
	pkCol := &table.Columns[pkIdx]
	binOp, ok := expr.(*parser.BinaryOpExpr)
	if !ok || (binOp.Op != "=" && binOp.Op != "==") {
		return nil
	}
	colRef, val, ok := extractColValOrParam(binOp, params)
	if !ok || !strings.EqualFold(colRef.Name, pkCol.Name) {
		return nil
	}
	return encodeColLiteralKeyInto(dst, pkCol.Type, val)
}

// ExtractIndexLookup checks if a WHERE predicate can use a registered secondary index.
func ExtractIndexLookup(table *catalog.Table, expr parser.Expression) (catalog.Index, []byte) {
	if len(table.Indexes) == 0 || expr == nil {
		return catalog.Index{}, nil
	}
	var pairs []*parser.BinaryOpExpr
	collectAndEqs(expr, &pairs)
	for _, binOp := range pairs {
		colRef, lit := extractColLitPair(binOp)
		if colRef == nil || lit == nil {
			continue
		}
		for _, idx := range table.Indexes {
			if len(idx.Columns) == 1 && strings.EqualFold(idx.Columns[0], colRef.Name) {
				col, _, ok := table.GetColumn(colRef.Name)
				if !ok {
					continue
				}
				if b := encodeColLiteralKey(col.Type, lit.Value); b != nil {
					return idx, b
				}
			}
		}
	}
	return catalog.Index{}, nil
}

func collectAndEqs(expr parser.Expression, out *[]*parser.BinaryOpExpr) {
	binOp, ok := expr.(*parser.BinaryOpExpr)
	if !ok {
		return
	}
	if strings.EqualFold(binOp.Op, "AND") {
		collectAndEqs(binOp.Left, out)
		collectAndEqs(binOp.Right, out)
		return
	}
	if binOp.Op == "=" || binOp.Op == "==" {
		*out = append(*out, binOp)
	}
}

func extractColLitPair(binOp *parser.BinaryOpExpr) (*parser.ColumnRefExpr, *parser.LiteralExpr) {
	if c, ok := binOp.Left.(*parser.ColumnRefExpr); ok {
		if l, ok := binOp.Right.(*parser.LiteralExpr); ok {
			return c, l
		}
	} else if c, ok := binOp.Right.(*parser.ColumnRefExpr); ok {
		if l, ok := binOp.Left.(*parser.LiteralExpr); ok {
			return c, l
		}
	}
	return nil, nil
}

func extractColValOrParam(binOp *parser.BinaryOpExpr, params []any) (*parser.ColumnRefExpr, any, bool) {
	if c, ok := binOp.Left.(*parser.ColumnRefExpr); ok {
		if v, ok := resolveLitOrParam(binOp.Right, params); ok {
			return c, v, true
		}
	} else if c, ok := binOp.Right.(*parser.ColumnRefExpr); ok {
		if v, ok := resolveLitOrParam(binOp.Left, params); ok {
			return c, v, true
		}
	}
	return nil, nil, false
}

func resolveLitOrParam(ex parser.Expression, params []any) (any, bool) {
	switch e := ex.(type) {
	case *parser.LiteralExpr:
		return e.Value, true
	case *parser.ParamExpr:
		if e.Index >= 1 && e.Index <= len(params) {
			return params[e.Index-1], true
		}
	}
	return nil, false
}

func encodeColLiteralKey(dt catalog.DataType, val any) []byte {
	return encodeColLiteralKeyInto(nil, dt, val)
}

func encodeColLiteralKeyInto(dst []byte, dt catalog.DataType, val any) []byte {
	switch dt {
	case catalog.TypeInt64, catalog.TypeInt32, catalog.TypeInt16, catalog.TypeTimestamp:
		switch v := val.(type) {
		case int64:
			return storage.EncodeInt64(dst, v)
		case int:
			return storage.EncodeInt64(dst, int64(v))
		case float64:
			return storage.EncodeInt64(dst, int64(v))
		}
	case catalog.TypeFloat64, catalog.TypeFloat32:
		switch v := val.(type) {
		case float64:
			return storage.EncodeFloat64(dst, v)
		case int64:
			return storage.EncodeFloat64(dst, float64(v))
		}
	case catalog.TypeBool:
		if b, ok := val.(bool); ok {
			return storage.EncodeBool(dst, b)
		}
	case catalog.TypeString, catalog.TypeJSON, catalog.TypeUUID:
		if s, ok := val.(string); ok {
			return storage.EncodeString(dst, s)
		}
	case catalog.TypeBytes:
		if b, ok := val.([]byte); ok {
			return storage.EncodeString(dst, string(b))
		}
	}
	return nil
}
