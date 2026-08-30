package parser

import (
	"testing"
)

func TestParseCreateTable(t *testing.T) {
	sql := "CREATE TABLE IF NOT EXISTS users (id INT PRIMARY KEY NOT NULL, name VARCHAR(100) NOT NULL, embedding VECTOR(1536));"
	stmt, err := ParseSQL(sql)
	if err != nil {
		t.Fatalf("ParseSQL failed: %v", err)
	}

	create, ok := stmt.(*CreateTableStmt)
	if !ok {
		t.Fatalf("expected CreateTableStmt, got %T", stmt)
	}
	if create.TableName != "users" || !create.IfNotExists || len(create.Columns) != 3 {
		t.Fatalf("unexpected create table struct: %+v", create)
	}
}

func TestParseCreateIndexAndAlter(t *testing.T) {
	sql := "CREATE UNIQUE INDEX idx_users_email ON users (email);"
	stmt, err := ParseSQL(sql)
	if err != nil {
		t.Fatalf("ParseSQL CreateIndex failed: %v", err)
	}
	idx, ok := stmt.(*CreateIndexStmt)
	if !ok || idx.IndexName != "idx_users_email" || !idx.IsUnique || len(idx.Columns) != 1 {
		t.Fatalf("unexpected create index: %+v", idx)
	}

	alterSQL := "ALTER TABLE users ADD COLUMN bio VARCHAR;"
	alterStmt, err := ParseSQL(alterSQL)
	if err != nil {
		t.Fatalf("ParseSQL AlterTable failed: %v", err)
	}
	alt, ok := alterStmt.(*AlterTableStmt)
	if !ok || alt.Action != "ADD_COLUMN" || alt.Column.Name != "bio" {
		t.Fatalf("unexpected alter table: %+v", alt)
	}
}

func TestParseUpdate(t *testing.T) {
	sql := "UPDATE users SET salary = 105000.0, active = true WHERE id = 10;"
	stmt, err := ParseSQL(sql)
	if err != nil {
		t.Fatalf("ParseSQL Update failed: %v", err)
	}
	upd, ok := stmt.(*UpdateStmt)
	if !ok || upd.TableName != "users" || len(upd.Assignments) != 2 || upd.Where == nil {
		t.Fatalf("unexpected update stmt: %+v", upd)
	}
}

func TestParseJoin(t *testing.T) {
	sql := "SELECT u.name, o.total FROM users AS u LEFT JOIN orders AS o ON u.id = o.user_id WHERE o.total > 100;"
	stmt, err := ParseSQL(sql)
	if err != nil {
		t.Fatalf("ParseSQL Join failed: %v", err)
	}
	sel, ok := stmt.(*SelectStmt)
	if !ok || sel.From != "users" || len(sel.Joins) != 1 || sel.Joins[0].Type != "LEFT" {
		t.Fatalf("unexpected join stmt: %+v", sel)
	}
}

func TestParseInBetweenVector(t *testing.T) {
	sql := "SELECT * FROM items WHERE id IN (1, 2, 3) AND price BETWEEN 10.0 AND 50.0 ORDER BY embedding <=> '[0.1, 0.2, 0.3]' LIMIT 5;"
	stmt, err := ParseSQL(sql)
	if err != nil {
		t.Fatalf("ParseSQL In/Between/Vector failed: %v", err)
	}
	sel, ok := stmt.(*SelectStmt)
	if !ok || sel.From != "items" || len(sel.OrderBy) != 1 {
		t.Fatalf("unexpected select with vector order: %+v", sel)
	}
}

func TestParseSavepoint(t *testing.T) {
	sqls := []string{"SAVEPOINT sp1", "ROLLBACK TO SAVEPOINT sp1", "RELEASE SAVEPOINT sp1"}
	for _, s := range sqls {
		stmt, err := ParseSQL(s)
		if err != nil {
			t.Fatalf("ParseSQL(%q) failed: %v", s, err)
		}
		if _, ok := stmt.(*TxnStmt); !ok {
			t.Fatalf("expected TxnStmt for %q", s)
		}
	}
}
