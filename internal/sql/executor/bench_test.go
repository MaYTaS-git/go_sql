package executor

import (
	"os"
	"testing"

	"gosql/internal/catalog"
	"gosql/internal/sql/parser"
	"gosql/internal/storage"
)

func BenchmarkVectorizedScanFilter(b *testing.B) {
	tmpDir, err := os.MkdirTemp("", "gosql_bench_exec_*")
	if err != nil {
		b.Fatal(err)
	}
	defer os.RemoveAll(tmpDir)

	engine, err := storage.OpenEngine(tmpDir, 256, 200, false)
	if err != nil {
		b.Fatal(err)
	}
	defer engine.Close()

	clock := storage.NewClock()
	cat := catalog.NewCatalog()

	tbl := &catalog.Table{
		Name: "sales",
		Columns: []catalog.Column{
			{ID: 1, Name: "id", Type: catalog.TypeInt64, IsPrimaryKey: true},
			{ID: 2, Name: "amount", Type: catalog.TypeFloat64},
			{ID: 3, Name: "status", Type: catalog.TypeString},
		},
		PrimaryKey: []uint32{1},
	}
	_ = cat.CreateTable("postgres", tbl)

	// Pre-insert 10,000 rows
	tx := storage.NewTxn(engine, clock, false)
	for i := 0; i < 10000; i++ {
		pk := storage.EncodeInt64(nil, int64(i))
		status := "pending"
		if i%2 == 0 {
			status = "completed"
		}
		_ = tx.PutRow(tbl.ID, pk, []any{int64(i), float64(i) * 1.5, status})
	}
	_ = tx.Commit()

	whereExpr := &parser.BinaryOpExpr{
		Left:  &parser.ColumnRefExpr{Name: "status"},
		Op:    "=",
		Right: &parser.LiteralExpr{Value: "completed"},
	}

	b.ResetTimer()
	b.ReportAllocs()

	for i := 0; i < b.N; i++ {
		readTx := storage.NewTxn(engine, clock, true)
		scan := NewScanExecutor(tbl, readTx, engine)
		filter := NewFilterExecutor(scan, whereExpr)
		_ = filter.Init()

		for {
			chunk, err := filter.Next()
			if err != nil || chunk == nil {
				break
			}
		}
		_ = filter.Close()
		_ = readTx.Rollback()
	}
}
