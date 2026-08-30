package parser

// Statement represents a parsed SQL statement.
type Statement interface {
	statementNode()
}

// Expression represents a SQL expression.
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

// ColumnDef represents a column definition in CREATE TABLE or ALTER TABLE.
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

// CreateIndexStmt represents CREATE [UNIQUE] INDEX ... ON table (cols).
type CreateIndexStmt struct {
	IndexName string
	TableName string
	Columns   []string
	IsUnique  bool
}

func (s *CreateIndexStmt) statementNode() {}

// DropIndexStmt represents DROP INDEX index_name.
type DropIndexStmt struct {
	IndexName string
	IfExists  bool
}

func (s *DropIndexStmt) statementNode() {}

// AlterTableStmt represents ALTER TABLE table [ADD COLUMN | DROP COLUMN].
type AlterTableStmt struct {
	TableName      string
	Action         string // "ADD_COLUMN", "DROP_COLUMN"
	Column         ColumnDef
	DropColumnName string
}

func (s *AlterTableStmt) statementNode() {}

// InsertStmt represents INSERT INTO table VALUES (...)
type InsertStmt struct {
	TableName string
	Columns   []string
	Values    [][]Expression
}

func (s *InsertStmt) statementNode() {}

// UpdateStmt represents UPDATE table SET col = expr WHERE condition.
type UpdateStmt struct {
	TableName   string
	Assignments []Assignment
	Where       Expression
}

func (s *UpdateStmt) statementNode() {}

// Assignment represents col = expr in UPDATE.
type Assignment struct {
	Column string
	Value  Expression
}

// DeleteStmt represents DELETE FROM table WHERE condition.
type DeleteStmt struct {
	TableName string
	Where     Expression
}

func (s *DeleteStmt) statementNode() {}

// JoinClause represents JOIN table ON condition.
type JoinClause struct {
	Type  string // "INNER", "LEFT", "RIGHT", "CROSS"
	Table string
	Alias string
	On    Expression
}

// SelectItem represents an item in the SELECT projection list.
type SelectItem struct {
	Expr  Expression
	Alias string
	IsAll bool
}

// OrderByItem represents an expression in ORDER BY clause.
type OrderByItem struct {
	Expr Expression
	Desc bool
}

// SelectStmt represents SELECT ... FROM table JOIN ... WHERE ... GROUP BY ... ORDER BY ... LIMIT ...
type SelectStmt struct {
	Distinct bool
	Items    []SelectItem
	From     string
	FromAlias string
	Joins    []JoinClause
	Where    Expression
	GroupBy  []Expression
	Having   Expression
	OrderBy  []OrderByItem
	Limit    Expression
	Offset   Expression
}

func (s *SelectStmt) statementNode() {}

// TxnStmt represents BEGIN, COMMIT, ROLLBACK, or SAVEPOINT.
type TxnStmt struct {
	Action string // "BEGIN", "COMMIT", "ROLLBACK", "SAVEPOINT", "ROLLBACK_TO", "RELEASE"
	Name   string // for savepoints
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

// LiteralExpr represents scalar literals (int, float, string, bool, null).
type LiteralExpr struct {
	Value any
}

func (e *LiteralExpr) expressionNode() {}

// VectorLiteralExpr represents vector embedding literal '[0.1, 0.2, 0.3]'.
type VectorLiteralExpr struct {
	Values []float64
}

func (e *VectorLiteralExpr) expressionNode() {}

// ColumnRefExpr represents a reference to a table column (e.g. `users.id` or `id`).
type ColumnRefExpr struct {
	Table string
	Name  string
}

func (e *ColumnRefExpr) expressionNode() {}

// BinaryOpExpr represents binary operations (e.g. =, !=, <, <=, >, >=, AND, OR, <=>, <->, <#>).
type BinaryOpExpr struct {
	Left  Expression
	Op    string
	Right Expression
}

func (e *BinaryOpExpr) expressionNode() {}

// UnaryOpExpr represents unary operations (NOT, -).
type UnaryOpExpr struct {
	Op   string
	Expr Expression
}

func (e *UnaryOpExpr) expressionNode() {}

// InExpr represents col [NOT] IN (val1, val2, ...).
type InExpr struct {
	Expr   Expression
	Values []Expression
	Not    bool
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

// FuncCallExpr represents function call like COUNT(*), SUM(x), cosine_distance(a, b).
type FuncCallExpr struct {
	Name     string
	Distinct bool
	Args     []Expression
	IsStar   bool
}

func (e *FuncCallExpr) expressionNode() {}
