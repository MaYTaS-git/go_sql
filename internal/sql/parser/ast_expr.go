package parser

// Expression represents a SQL expression.
type Expression interface {
	expressionNode()
}

// LiteralExpr represents scalar literals (int, float, string, bool, null).
type LiteralExpr struct {
	Value any
}

func (e *LiteralExpr) expressionNode() {}

// ParamExpr represents positional parameter placeholder $1, $2...
type ParamExpr struct {
	Index int
}

func (e *ParamExpr) expressionNode() {}

// VectorLiteralExpr represents vector embedding literal '[0.1, 0.2, 0.3]'.
type VectorLiteralExpr struct {
	Values []float64
}

func (e *VectorLiteralExpr) expressionNode() {}

// ArrayExpr represents ARRAY[...] expressions.
type ArrayExpr struct {
	Elements []Expression
}

func (e *ArrayExpr) expressionNode() {}

// ColumnRefExpr represents a reference to a table column (e.g. `users.id` or `id`).
type ColumnRefExpr struct {
	Schema string
	Table  string
	Name   string
}

func (e *ColumnRefExpr) expressionNode() {}

// CastExpr represents expr::type or CAST(expr AS type).
type CastExpr struct {
	Expr       Expression
	TargetType string
}

func (e *CastExpr) expressionNode() {}

// CaseWhen represents WHEN cond THEN result.
type CaseWhen struct {
	Cond Expression
	Then Expression
}

// CaseExpr represents CASE [arg] WHEN ... THEN ... [ELSE ...] END.
type CaseExpr struct {
	Arg   Expression
	Whens []CaseWhen
	Else  Expression
}

func (e *CaseExpr) expressionNode() {}

// SubqueryExpr represents (SELECT ...) or EXISTS (SELECT ...).
type SubqueryExpr struct {
	Query  *SelectStmt
	Exists bool
}

func (e *SubqueryExpr) expressionNode() {}

// AnyAllExpr represents left op ANY(right) / ALL(right).
type AnyAllExpr struct {
	Left  Expression
	Op    string
	Right Expression
	IsAll bool
}

func (e *AnyAllExpr) expressionNode() {}

// BinaryOpExpr represents binary operations.
type BinaryOpExpr struct {
	Left  Expression
	Op    string
	Right Expression
}

func (e *BinaryOpExpr) expressionNode() {}

// UnaryOpExpr represents unary operations (NOT, -, +).
type UnaryOpExpr struct {
	Op   string
	Expr Expression
}

func (e *UnaryOpExpr) expressionNode() {}

// InExpr represents col [NOT] IN (val1, val2, ...) or col [NOT] IN (SELECT ...).
type InExpr struct {
	Expr     Expression
	Values   []Expression
	Subquery *SelectStmt
	Not      bool
}

func (e *InExpr) expressionNode() {}

// BetweenExpr represents col [NOT] BETWEEN low AND high.
type BetweenExpr struct {
	Expr Expression
	Low  Expression
	High Expression
	Not  bool
}

func (e *BetweenExpr) expressionNode() {}

// IsNullExpr represents col IS [NOT] NULL.
type IsNullExpr struct {
	Expr Expression
	Not  bool
}

func (e *IsNullExpr) expressionNode() {}

// FuncCallExpr represents function call like COUNT(*), SUM(x), pg_catalog.format_type(a, b).
type FuncCallExpr struct {
	Schema   string
	Name     string
	Distinct bool
	Args     []Expression
	IsStar   bool
}

func (e *FuncCallExpr) expressionNode() {}
