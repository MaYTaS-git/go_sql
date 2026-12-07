package parser

// Statement represents a parsed SQL statement.
type Statement interface {
	statementNode()
}

// CreateTableStmt represents CREATE TABLE statement.
type CreateTableStmt struct {
	Schema      string
	TableName   string
	IfNotExists bool
	Columns     []ColumnDef
	PrimaryKeys []string
	ShardBy     []string
}

func (s *CreateTableStmt) statementNode() {}

// ColumnDef represents a column definition in CREATE TABLE or ALTER TABLE.
type ColumnDef struct {
	Name         string
	Type         string
	IsPrimaryKey bool
	IsUnique     bool
	IsSerial     bool
	Nullable     bool
	DefaultValue Expression
}

// DropTableStmt represents DROP TABLE statement.
type DropTableStmt struct {
	Schema    string
	TableName string
	IfExists  bool
}

func (s *DropTableStmt) statementNode() {}

// TruncateStmt represents TRUNCATE TABLE statement.
type TruncateStmt struct {
	Schema    string
	TableName string
}

func (s *TruncateStmt) statementNode() {}

// CreateDatabaseStmt represents CREATE DATABASE statement.
type CreateDatabaseStmt struct {
	DatabaseName string
	IfNotExists  bool
}

func (s *CreateDatabaseStmt) statementNode() {}

// DropDatabaseStmt represents DROP DATABASE statement.
type DropDatabaseStmt struct {
	DatabaseName string
	IfExists     bool
}

func (s *DropDatabaseStmt) statementNode() {}

// CreateIndexStmt represents CREATE [UNIQUE] INDEX ... ON table (cols).
type CreateIndexStmt struct {
	IndexName   string
	TableName   string
	Columns     []string
	IsUnique    bool
	IfNotExists bool
	Using       string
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
	Action         string
	Column         ColumnDef
	DropColumnName string
}

func (s *AlterTableStmt) statementNode() {}

// UpsertClause represents ON CONFLICT (...) DO NOTHING | DO UPDATE SET ...
type UpsertClause struct {
	TargetCols  []string
	DoNothing   bool
	Assignments []Assignment
}

// InsertStmt represents INSERT INTO table ... VALUES (...) [ON CONFLICT ...] [RETURNING ...]
type InsertStmt struct {
	Schema     string
	TableName  string
	Columns    []string
	Values     [][]Expression
	RawTuples  [][]any
	OnConflict *UpsertClause
	Returning  []SelectItem
}

func (s *InsertStmt) statementNode() {}

// UpdateStmt represents UPDATE table SET col = expr WHERE condition [RETURNING ...].
type UpdateStmt struct {
	Schema      string
	TableName   string
	Assignments []Assignment
	Where       Expression
	Returning   []SelectItem
}

func (s *UpdateStmt) statementNode() {}

// Assignment represents col = expr in UPDATE.
type Assignment struct {
	Column string
	Value  Expression
}

// DeleteStmt represents DELETE FROM table WHERE condition [RETURNING ...].
type DeleteStmt struct {
	Schema    string
	TableName string
	Where     Expression
	Returning []SelectItem
}

func (s *DeleteStmt) statementNode() {}

// JoinClause represents JOIN table ON condition.
type JoinClause struct {
	Type         string // "INNER", "LEFT", "RIGHT", "FULL", "CROSS"
	Schema       string
	Table        string
	FromSubquery *SelectStmt
	Alias        string
	On           Expression
}

// SelectItem represents an item in the SELECT projection list.
type SelectItem struct {
	Expr  Expression
	Alias string
	IsAll bool
	Table string
}

// OrderByItem represents an expression in ORDER BY clause.
type OrderByItem struct {
	Expr Expression
	Desc bool
}

// CTE represents a WITH Common Table Expression.
type CTE struct {
	Name  string
	Cols  []string
	Query *SelectStmt
}

// SelectStmt represents SELECT ... FROM ... JOIN ... WHERE ... GROUP BY ... ORDER BY ... LIMIT ...
type SelectStmt struct {
	CTEs         []CTE
	Distinct     bool
	Items        []SelectItem
	FromSchema   string
	From         string
	FromSubquery *SelectStmt
	FromAlias    string
	Joins        []JoinClause
	Where        Expression
	GroupBy      []Expression
	Having       Expression
	OrderBy      []OrderByItem
	Limit        Expression
	Offset       Expression
	Union        *SelectStmt
	UnionAll     bool
}

func (s *SelectStmt) statementNode() {}

// TxnStmt represents BEGIN, COMMIT, ROLLBACK, or SAVEPOINT.
type TxnStmt struct {
	Action string
	Name   string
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

// ExplainStmt represents EXPLAIN [ANALYZE] <stmt>.
type ExplainStmt struct {
	Analyze bool
	Inner   Statement
}

func (s *ExplainStmt) statementNode() {}

// NoOpStmt represents harmless session commands like DISCARD ALL.
type NoOpStmt struct {
	Tag string
}

func (s *NoOpStmt) statementNode() {}

// DeallocateStmt represents DEALLOCATE [PREPARE] { name | ALL }.
type DeallocateStmt struct {
	Name string
	All  bool
}

func (s *DeallocateStmt) statementNode() {}

// CopyStmt represents COPY table [(cols)] FROM STDIN / TO STDOUT.
type CopyStmt struct {
	TableName string
	Columns   []string
	FromStdin bool
	Delimiter string
}

func (s *CopyStmt) statementNode() {}

// AnalyzeStmt represents ANALYZE [table].
type AnalyzeStmt struct {
	Schema    string
	TableName string
}

func (s *AnalyzeStmt) statementNode() {}
