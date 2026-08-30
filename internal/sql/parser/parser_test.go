package parser

import (
	"testing"
)

func TestParseCreateTable(t *testing.T) {
	sql := "CREATE TABLE IF NOT EXISTS users (id INT PRIMARY KEY NOT NULL, name VARCHAR(100) NOT NULL, age INT);"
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
	if !create.Columns[0].IsPrimaryKey || create.Columns[0].Nullable {
		t.Fatalf("primary key flags incorrect")
	}
}

func TestParseInsert(t *testing.T) {
	sql := "INSERT INTO users (id, name, age) VALUES (1, 'Alice', 30), (2, 'Bob', 25);"
	stmt, err := ParseSQL(sql)
	if err != nil {
		t.Fatalf("ParseSQL failed: %v", err)
	}

	ins, ok := stmt.(*InsertStmt)
	if !ok {
		t.Fatalf("expected InsertStmt, got %T", stmt)
	}
	if ins.TableName != "users" || len(ins.Columns) != 3 || len(ins.Values) != 2 {
		t.Fatalf("unexpected insert stmt: %+v", ins)
	}
}

func TestParseSelect(t *testing.T) {
	sql := "SELECT id, name AS user_name, age * 2 FROM users WHERE age >= 18 AND name LIKE 'A%' ORDER BY id DESC LIMIT 10 OFFSET 5;"
	stmt, err := ParseSQL(sql)
	if err != nil {
		t.Fatalf("ParseSQL failed: %v", err)
	}

	sel, ok := stmt.(*SelectStmt)
	if !ok {
		t.Fatalf("expected SelectStmt, got %T", stmt)
	}
	if sel.From != "users" || len(sel.Items) != 3 {
		t.Fatalf("unexpected select items: %+v", sel)
	}
	if len(sel.OrderBy) != 1 || !sel.OrderBy[0].Desc {
		t.Fatalf("expected order by desc")
	}
	if sel.Limit == nil || sel.Offset == nil {
		t.Fatalf("expected limit and offset")
	}
}

func TestParseTxn(t *testing.T) {
	sqls := []string{"BEGIN", "START TRANSACTION", "COMMIT", "ROLLBACK"}
	for _, sql := range sqls {
		stmt, err := ParseSQL(sql)
		if err != nil {
			t.Fatalf("ParseSQL(%q) failed: %v", sql, err)
		}
		if _, ok := stmt.(*TxnStmt); !ok {
			t.Fatalf("expected TxnStmt for %q, got %T", sql, stmt)
		}
	}
}
