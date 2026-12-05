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

func BenchmarkVectorizedGroupBy100K(b *testing.B) {
	eng, err := storage.OpenMemEngine(256)
	if err != nil {
		b.Fatal(err)
	}
	defer eng.Close()
	clock := storage.NewClock()
	tbl := &catalog.Table{
		ID: 10, Name: "events",
		Columns: []catalog.Column{
			{ID: 1, Name: "id", Type: catalog.TypeInt64, IsPrimaryKey: true},
			{ID: 2, Name: "dept", Type: catalog.TypeInt64},
			{ID: 3, Name: "amount", Type: catalog.TypeFloat64},
		},
		PrimaryKey: []uint32{1},
	}
	tbl.InitRuntime()
	tx := storage.NewTxn(eng, clock, false)
	for i := int64(1); i <= 100000; i++ {
		_ = tx.PutRow(tbl.ID, storage.EncodeInt64(nil, i), []any{i, (i % 20) + 1, float64(i) * 1.25})
	}
	_ = tx.Commit()

	grpBy := []parser.Expression{&parser.ColumnRefExpr{Name: "dept"}}
	items := []parser.SelectItem{
		{Expr: &parser.ColumnRefExpr{Name: "dept"}},
		{Expr: &parser.FuncCallExpr{Name: "COUNT", IsStar: true}, Alias: "cnt"},
		{Expr: &parser.FuncCallExpr{Name: "SUM", Args: []parser.Expression{&parser.ColumnRefExpr{Name: "amount"}}}, Alias: "tot"},
	}

	b.ResetTimer()
	b.ReportAllocs()
	for i := 0; i < b.N; i++ {
		rtx := storage.NewTxn(eng, clock, true)
		pg, _ := NewParallelGroupAggExecutor(tbl, rtx, eng, grpBy, items, nil, nil, nil)
		_ = pg.Init()
		for {
			ch, err := pg.Next()
			if err != nil || ch == nil {
				break
			}
		}
		_ = pg.Close()
		_ = rtx.Rollback()
	}
}

func BenchmarkTopK100K(b *testing.B) {
	eng, err := storage.OpenMemEngine(256)
	if err != nil {
		b.Fatal(err)
	}
	defer eng.Close()
	clock := storage.NewClock()
	tbl := &catalog.Table{
		ID: 11, Name: "scores",
		Columns: []catalog.Column{
			{ID: 1, Name: "id", Type: catalog.TypeInt64, IsPrimaryKey: true},
			{ID: 2, Name: "score", Type: catalog.TypeFloat64},
		},
		PrimaryKey: []uint32{1},
	}
	tbl.InitRuntime()
	tx := storage.NewTxn(eng, clock, false)
	for i := int64(1); i <= 100000; i++ {
		_ = tx.PutRow(tbl.ID, storage.EncodeInt64(nil, i), []any{i, float64((i*37)%100000) * 0.5})
	}
	_ = tx.Commit()

	ord := []parser.OrderByItem{{Expr: &parser.ColumnRefExpr{Name: "score"}, Desc: true}}
	b.ResetTimer()
	b.ReportAllocs()
	for i := 0; i < b.N; i++ {
		rtx := storage.NewTxn(eng, clock, true)
		ps := NewParallelScanExecutor(tbl, rtx, eng)
		top := NewTopKSortExecutor(ps, ord, 10)
		_ = top.Init()
		for {
			ch, err := top.Next()
			if err != nil || ch == nil {
				break
			}
		}
		_ = top.Close()
		_ = rtx.Rollback()
	}
}

func BenchmarkVectorCosineDist128D(b *testing.B) {
	a := make([]float64, 128)
	c := make([]float64, 128)
	for i := range a {
		a[i] = float64(i+1) * 0.01
		c[i] = float64(128-i) * 0.01
	}
	b.ResetTimer()
	b.ReportAllocs()
	var sink float64
	for i := 0; i < b.N; i++ {
		sink += CosineDistance(a, c)
	}
	_ = sink
}
