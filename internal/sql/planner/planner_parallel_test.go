package planner_test

import (
	"testing"

	"gosql/internal/catalog"
	"gosql/internal/sql/executor"
	"gosql/internal/sql/parser"
	"gosql/internal/sql/planner"
	"gosql/internal/storage"
)

func TestCompositeCoveringIndexAndParallelAgg(t *testing.T) {
	eng, err := storage.OpenMemEngine(64)
	if err != nil {
		t.Fatal(err)
	}
	defer eng.Close()
	clock := storage.NewClock()
	cat := catalog.NewCatalog()

	tbl := &catalog.Table{
		Name: "orders",
		Columns: []catalog.Column{
			{ID: 1, Name: "id", Type: catalog.TypeInt64, IsPrimaryKey: true},
			{ID: 2, Name: "dept", Type: catalog.TypeInt64},
			{ID: 3, Name: "amount", Type: catalog.TypeFloat64},
			{ID: 4, Name: "note", Type: catalog.TypeString},
		},
		PrimaryKey: []uint32{1},
	}
	if err := cat.CreateTable("postgres", tbl); err != nil {
		t.Fatal(err)
	}
	idx, err := cat.CreateIndexReturning("postgres", "orders", "idx_dept_amt", []string{"dept", "amount"}, false)
	if err != nil {
		t.Fatal(err)
	}

	tx := storage.NewTxn(eng, clock, false)
	for i := int64(1); i <= 2500; i++ {
		dept := (i % 5) + 1
		amt := float64(i) * 1.5
		pk := storage.EncodeInt64(nil, i)
		_ = tx.PutRow(tbl.ID, pk, []any{i, dept, amt, "note"})
		idxB := storage.EncodeFloat64(storage.EncodeInt64(nil, dept), amt)
		_ = tx.PutIndexEntry(tbl.ID, idx.ID, idxB, pk)
	}
	if err := tx.Commit(); err != nil {
		t.Fatal(err)
	}

	p := planner.NewPlanner(cat, eng)
	rtx := storage.NewTxn(eng, clock, true)
	defer rtx.Rollback()

	// 1. Composite covering index scan: dept = 2 AND amount BETWEEN 30 AND 150
	st1, err := parser.ParseSQL("SELECT id, amount FROM orders WHERE dept = 2 AND amount BETWEEN 30.0 AND 150.0")
	if err != nil {
		t.Fatal(err)
	}
	plan1, err := p.BuildPhysicalPlan(st1, "postgres", rtx)
	if err != nil {
		t.Fatal(err)
	}
	if err := plan1.Init(); err != nil {
		t.Fatal(err)
	}
	cnt := 0
	for {
		ch, err := plan1.Next()
		if err != nil {
			t.Fatal(err)
		}
		if ch == nil {
			break
		}
		cnt += ch.Length
	}
	_ = plan1.Close()
	if cnt == 0 {
		t.Fatalf("expected matching rows from composite covering index scan")
	}

	// 2. Index IN + LIKE plan and Parallel Scalar Aggregate + GlobalColumnCache invalidation
	st2, _ := parser.ParseSQL("SELECT COUNT(*), SUM(amount) FROM orders WHERE dept IN (1, 2) AND note LIKE 'no%'")
	stAgg, _ := parser.ParseSQL("SELECT COUNT(*), SUM(amount) FROM orders WHERE note LIKE 'no%' AND amount > 0.0")
	for _, stmt := range []parser.Statement{st2, stAgg} {
		want := int64(1000)
		if stmt == stAgg {
			want = 2500
		}
		for pass := 0; pass < 2; pass++ {
			pl, err := p.BuildPhysicalPlan(stmt, "postgres", rtx)
			if err != nil {
				t.Fatal(err)
			}
			if err := pl.Init(); err != nil {
				t.Fatal(err)
			}
			ch, err := pl.Next()
			if err != nil || ch == nil || ch.Length != 1 {
				t.Fatalf("pass %d agg failed: ch=%v err=%v", pass, ch, err)
			}
			gotCnt, _ := ch.GetValue(0, 0).(int64)
			if gotCnt != want {
				t.Fatalf("pass %d expected count=%d, got %d", pass, want, gotCnt)
			}
			_ = pl.Close()
		}
	}

	// 3. Verify MVCC invalidation of both IndexScan and ColumnCache after write
	wtx := storage.NewTxn(eng, clock, false)
	pkNew := storage.EncodeInt64(nil, 9999)
	_ = wtx.PutRow(tbl.ID, pkNew, []any{int64(9999), int64(1), 10.0, "note"})
	_ = wtx.PutIndexEntry(tbl.ID, idx.ID, storage.EncodeFloat64(storage.EncodeInt64(nil, 1), 10.0), pkNew)
	if err := wtx.Commit(); err != nil {
		t.Fatal(err)
	}
	rtx2 := storage.NewTxn(eng, clock, true)
	defer rtx2.Rollback()
	for _, tc := range []struct {
		st   parser.Statement
		want int64
	}{{st2, 1001}, {stAgg, 2501}} {
		pl3, _ := p.BuildPhysicalPlan(tc.st, "postgres", rtx2)
		_ = pl3.Init()
		ch3, _ := pl3.Next()
		gotCnt3, _ := ch3.GetValue(0, 0).(int64)
		if gotCnt3 != tc.want {
			t.Fatalf("expected invalidated count=%d after insert, got %d", tc.want, gotCnt3)
		}
		_ = pl3.Close()
	}
	_ = executor.DefaultBatchSize
}
