package planner

import (
	"os"
	"testing"

	"gosql/internal/catalog"
	"gosql/internal/sql/parser"
	"gosql/internal/storage"
)

func TestPlannerSelectDual(t *testing.T) {
	stmt, err := parser.ParseSQL("SELECT 1 + 2 AS sum_val, 'GoSQL' AS engine;")
	if err != nil {
		t.Fatalf("ParseSQL failed: %v", err)
	}

	p := NewPlanner(catalog.NewCatalog(), nil)
	plan, err := p.BuildPhysicalPlan(stmt, "postgres", nil)
	if err != nil {
		t.Fatalf("BuildPhysicalPlan failed: %v", err)
	}

	if err := plan.Init(); err != nil {
		t.Fatalf("Init failed: %v", err)
	}

	chunk, err := plan.Next()
	if err != nil || chunk == nil || chunk.Length != 1 {
		t.Fatalf("unexpected plan execution: %v", chunk)
	}

	row := make([]any, 2)
	chunk.GetRow(0, row)
	if row[0] != int64(3) || row[1] != "GoSQL" {
		t.Fatalf("unexpected dual result: %v", row)
	}
}

func TestPlannerSelectTable(t *testing.T) {
	tmpDir, err := os.MkdirTemp("", "gosql_planner_*")
	if err != nil {
		t.Fatalf("failed to create temp dir: %v", err)
	}
	defer os.RemoveAll(tmpDir)

	engine, err := storage.OpenEngine(tmpDir, 64, 100, true)
	if err != nil {
		t.Fatalf("OpenEngine failed: %v", err)
	}
	defer engine.Close()

	clock := storage.NewClock()
	cat := catalog.NewCatalog()

	tbl := &catalog.Table{
		Name: "items",
		Columns: []catalog.Column{
			{ID: 1, Name: "id", Type: catalog.TypeInt64, IsPrimaryKey: true},
			{ID: 2, Name: "name", Type: catalog.TypeString},
			{ID: 3, Name: "price", Type: catalog.TypeFloat64},
		},
		PrimaryKey: []uint32{1},
	}
	_ = cat.CreateTable("postgres", tbl)

	tx := storage.NewTxn(engine, clock, false)
	_ = tx.PutRow(tbl.ID, storage.EncodeInt64(nil, 1), []any{int64(1), "Book", 29.99})
	_ = tx.PutRow(tbl.ID, storage.EncodeInt64(nil, 2), []any{int64(2), "Pen", 4.99})
	_ = tx.Commit()

	stmt, err := parser.ParseSQL("SELECT name, price FROM items WHERE price < 10.0 ORDER BY price DESC;")
	if err != nil {
		t.Fatalf("ParseSQL failed: %v", err)
	}

	readTx := storage.NewTxn(engine, clock, true)
	defer readTx.Rollback()

	p := NewPlanner(cat, engine)
	plan, err := p.BuildPhysicalPlan(stmt, "postgres", readTx)
	if err != nil {
		t.Fatalf("BuildPhysicalPlan failed: %v", err)
	}

	if err := plan.Init(); err != nil {
		t.Fatalf("Init failed: %v", err)
	}

	chunk, err := plan.Next()
	if err != nil || chunk == nil || chunk.Length != 1 {
		t.Fatalf("expected 1 result item, got %v", chunk)
	}

	row := make([]any, 2)
	chunk.GetRow(0, row)
	if row[0] != "Pen" || row[1] != 4.99 {
		t.Fatalf("unexpected item row: %v", row)
	}
}
