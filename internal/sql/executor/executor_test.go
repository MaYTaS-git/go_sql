package executor

import (
	"os"
	"testing"

	"gosql/internal/catalog"
	"gosql/internal/sql/parser"
	"gosql/internal/storage"
)

func TestVectorizedPipeline(t *testing.T) {
	tmpDir, err := os.MkdirTemp("", "gosql_exec_*")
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
		Name: "employees",
		Columns: []catalog.Column{
			{ID: 1, Name: "id", Type: catalog.TypeInt64, IsPrimaryKey: true},
			{ID: 2, Name: "name", Type: catalog.TypeString},
			{ID: 3, Name: "salary", Type: catalog.TypeFloat64},
			{ID: 4, Name: "active", Type: catalog.TypeBool},
		},
		PrimaryKey: []uint32{1},
	}
	_ = cat.CreateTable("postgres", tbl)

	// Populate test data
	tx := storage.NewTxn(engine, clock, false)
	empData := [][]any{
		{int64(1), "Alice", 90000.0, true},
		{int64(2), "Bob", 60000.0, true},
		{int64(3), "Charlie", 120000.0, false},
		{int64(4), "David", 85000.0, true},
	}
	for _, row := range empData {
		pk := storage.EncodeInt64(nil, row[0].(int64))
		if err := tx.PutRow(tbl.ID, pk, row); err != nil {
			t.Fatalf("PutRow failed: %v", err)
		}
	}
	if err := tx.Commit(); err != nil {
		t.Fatalf("Commit failed: %v", err)
	}

	// Test Scan + Filter + Projection + OrderBy + Limit
	readTx := storage.NewTxn(engine, clock, true)
	defer readTx.Rollback()

	scan := NewScanExecutor(tbl, readTx, engine)
	// Filter: active = true AND salary >= 80000
	whereExpr := &parser.BinaryOpExpr{
		Left: &parser.BinaryOpExpr{
			Left:  &parser.ColumnRefExpr{Name: "active"},
			Op:    "=",
			Right: &parser.LiteralExpr{Value: true},
		},
		Op: "AND",
		Right: &parser.BinaryOpExpr{
			Left:  &parser.ColumnRefExpr{Name: "salary"},
			Op:    ">=",
			Right: &parser.LiteralExpr{Value: float64(80000)},
		},
	}
	filter := NewFilterExecutor(scan, whereExpr)

	projItems := []parser.SelectItem{
		{Expr: &parser.ColumnRefExpr{Name: "name"}, Alias: "emp_name"},
		{Expr: &parser.ColumnRefExpr{Name: "salary"}, Alias: "emp_salary"},
	}
	proj := NewProjectionExecutor(filter, projItems)

	sortExec := NewSortExecutor(proj, []parser.OrderByItem{
		{Expr: &parser.ColumnRefExpr{Name: "salary"}, Desc: true},
	})

	if err := sortExec.Init(); err != nil {
		t.Fatalf("Init failed: %v", err)
	}

	chunk, err := sortExec.Next()
	if err != nil {
		t.Fatalf("Next failed: %v", err)
	}
	if chunk == nil || chunk.Length != 2 {
		t.Fatalf("expected 2 matching rows, got %v", chunk)
	}

	// Check sorted order (Alice 90000, then David 85000)
	var row1, row2 [2]any
	chunk.GetRow(0, row1[:])
	chunk.GetRow(1, row2[:])

	if row1[0] != "Alice" || row2[0] != "David" {
		t.Fatalf("unexpected sorted rows: %v, %v", row1, row2)
	}
}

func TestAggregation(t *testing.T) {
	schema := []catalog.Column{
		{ID: 1, Name: "dept", Type: catalog.TypeString},
		{ID: 2, Name: "salary", Type: catalog.TypeFloat64},
	}
	rows := [][]any{
		{"Engineering", 100.0},
		{"Engineering", 200.0},
		{"Sales", 50.0},
	}
	values := NewValuesExecutor(schema, rows)

	aggItems := []parser.SelectItem{
		{Expr: &parser.ColumnRefExpr{Name: "dept"}, Alias: "dept"},
		{Expr: &parser.FuncCallExpr{Name: "COUNT", IsStar: true}, Alias: "cnt"},
		{Expr: &parser.FuncCallExpr{Name: "SUM", Args: []parser.Expression{&parser.ColumnRefExpr{Name: "salary"}}}, Alias: "total"},
	}

	agg := NewAggregateExecutor(values, []parser.Expression{&parser.ColumnRefExpr{Name: "dept"}}, aggItems)
	if err := agg.Init(); err != nil {
		t.Fatalf("Agg Init failed: %v", err)
	}

	chunk, err := agg.Next()
	if err != nil || chunk == nil || chunk.Length != 2 {
		t.Fatalf("expected 2 aggregate groups, got %v", chunk)
	}
}
