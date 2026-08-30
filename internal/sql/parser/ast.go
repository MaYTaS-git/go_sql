package parser

// Statement represents a parsed SQL statement.
type Statement interface {
	statementNode()
}

// Expression represents a SQL expression (literal, column ref, binary op, func call).
type Expression interface {
	expressionNode()
}

// CreateTableStmt represents CREATE TABLE statement.
type CreateTableStmt struct {
	TableName   string
	IfNotExists bool
	Columns     []ColumnDef
}

func (s *CreateTableStmt) statementNode() {}

// ColumnDef represents a column definition in CREATE TABLE.
type ColumnDef struct {
	Name         string
	Type         string
	IsPrimaryKey bool
	Nullable     bool
	DefaultValue Expression
}

// DropTableStmt represents DROP TABLE statement.
type DropTableStmt struct {
	TableName string
	IfExists  bool
}

func (s *DropTableStmt) statementNode() {}

// InsertStmt represents INSERT INTO table VALUES (...)
type InsertStmt struct {
	TableName string
	Columns   []string
	Values    [][]Expression
}

func (s *InsertStmt) statementNode() {}

// SelectItem represents an item in the SELECT list (e.g., column, expr AS alias, *).
type SelectItem struct {
	Expr  Expression
	Alias string
	IsAll bool // true for '*'
}

// OrderByItem represents an expression in ORDER BY clause.
type OrderByItem struct {
	Expr Expression
	Desc bool
}

// SelectStmt represents SELECT ... FROM ... WHERE ... GROUP BY ... ORDER BY ... LIMIT ...
type SelectStmt struct {
	Distinct bool
	Items    []SelectItem
	From     string // Table name (can be extended for joins)
	Where    Expression
	GroupBy  []Expression
	OrderBy  []OrderByItem
	Limit    Expression
	Offset   Expression
}

func (s *SelectStmt) statementNode() {}

// UpdateStmt represents UPDATE table SET col = expr WHERE expr.
type UpdateStmt struct {
	TableName string
	SetList   map[string]Expression
	Where     Expression
}

func (s *UpdateStmt) statementNode() {}

// DeleteStmt represents DELETE FROM table WHERE expr.
type DeleteStmt struct {
	TableName string
	Where     Expression
}

func (s *DeleteStmt) statementNode() {}

// TxnStmt represents BEGIN, COMMIT, or ROLLBACK.
type TxnStmt struct {
	Action string // "BEGIN", "COMMIT", "ROLLBACK"
}

func (s *TxnStmt) statementNode() {}

// SetStmt represents SET variable = value.
type SetStmt struct {
	Name  string
	Value string
}

func (s *SetStmt) statementNode() {}

// ShowStmt represents SHOW variable or SHOW TABLES.
type ShowStmt struct {
	Target string
}

func (s *ShowStmt) statementNode() {}

// LiteralExpr represents a literal value (int, float, string, bool, null).
type LiteralExpr struct {
	Value any
}

func (e *LiteralExpr) expressionNode() {}

// ColumnRefExpr represents a reference to a column name.
type ColumnRefExpr struct {
	Name string
}

func (e *ColumnRefExpr) expressionNode() {}

// BinaryOpExpr represents binary operations (e.g., col > 5, a + b, x AND y).
type BinaryOpExpr struct {
	Left  Expression
	Op    string // "=", "!=", "<", "<=", ">", ">=", "+", "-", "*", "/", "AND", "OR", "LIKE", "IS", "IS NOT"
	Right Expression
}

func (e *BinaryOpExpr) expressionNode() {}

// UnaryOpExpr represents unary operations (e.g. NOT x, -x).
type UnaryOpExpr struct {
	Op    string // "NOT", "-"
	Expr  Expression
}

func (e *UnaryOpExpr) expressionNode() {}

// FuncCallExpr represents a function call like COUNT(*), SUM(x), version().
type FuncCallExpr struct {
	Name     string
	Distinct bool
	Args     []Expression
	IsStar   bool // e.g. COUNT(*)
}

func (e *FuncCallExpr) expressionNode() {}
