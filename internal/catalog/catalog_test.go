package catalog

import (
	"testing"
)

func TestCatalogOperations(t *testing.T) {
	cat := NewCatalog()

	tbl := &Table{
		Name: "users",
		Columns: []Column{
			{ID: 1, Name: "id", Type: TypeInt64, IsPrimaryKey: true},
			{ID: 2, Name: "username", Type: TypeString, Nullable: false},
			{ID: 3, Name: "email", Type: TypeString, Nullable: true},
		},
		PrimaryKey: []uint32{1},
	}

	if err := cat.CreateTable("postgres", tbl); err != nil {
		t.Fatalf("CreateTable failed: %v", err)
	}

	// Duplicate create should fail
	if err := cat.CreateTable("postgres", tbl); err == nil {
		t.Fatalf("expected error on duplicate table create")
	}

	// Fetch table
	fetched, err := cat.GetTable("postgres", "USERS")
	if err != nil {
		t.Fatalf("GetTable failed: %v", err)
	}
	if fetched.ID != 1000 {
		t.Fatalf("expected table ID 1000, got %d", fetched.ID)
	}

	col, idx, ok := fetched.GetColumn("Username")
	if !ok || idx != 1 || col.Name != "username" {
		t.Fatalf("GetColumn failed")
	}

	// List tables
	tables, err := cat.ListTables("postgres")
	if err != nil || len(tables) != 1 || tables[0] != "users" {
		t.Fatalf("ListTables mismatch: %v", tables)
	}

	// Drop table
	if err := cat.DropTable("postgres", "users"); err != nil {
		t.Fatalf("DropTable failed: %v", err)
	}
	if _, err := cat.GetTable("postgres", "users"); err == nil {
		t.Fatalf("expected error after drop")
	}
}

func TestDataTypeParsing(t *testing.T) {
	cases := []struct {
		in  string
		exp DataType
	}{
		{"INT", TypeInt32},
		{"BIGINT", TypeInt64},
		{"VARCHAR(255)", TypeString},
		{"TEXT", TypeString},
		{"BOOLEAN", TypeBool},
		{"DOUBLE PRECISION", TypeFloat64},
		{"BYTEA", TypeBytes},
		{"TIMESTAMP", TypeTimestamp},
	}

	for _, c := range cases {
		dt, err := ParseDataType(c.in)
		if err != nil {
			t.Fatalf("ParseDataType(%s) failed: %v", c.in, err)
		}
		if dt != c.exp {
			t.Fatalf("ParseDataType(%s) = %v; want %v", c.in, dt, c.exp)
		}
	}
}
