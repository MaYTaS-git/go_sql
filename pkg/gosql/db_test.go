package gosql

import (
	"context"
	"testing"
)

func TestEmbeddedGoSQLCRUDAndAnalytics(t *testing.T) {
	db, err := OpenInMemory()
	if err != nil {
		t.Fatal(err)
	}
	defer db.Close()
	ctx := context.Background()

	if _, err := db.Exec(ctx, "CREATE TABLE users (id INT PRIMARY KEY, name VARCHAR, balance DOUBLE)"); err != nil {
		t.Fatal(err)
	}
	for i := int64(1); i <= 100; i++ {
		if _, err := db.Exec(ctx, "INSERT INTO users (id, name, balance) VALUES ($1, $2, $3)", i, "User", float64(i)*10.0); err != nil {
			t.Fatal(err)
		}
	}

	rows, err := db.Query(ctx, "SELECT name, balance FROM users WHERE id = $1", int64(42))
	if err != nil {
		t.Fatal(err)
	}
	defer rows.Close()
	if !rows.Next() {
		t.Fatal("expected row for id=42")
	}
	var name string
	var bal float64
	if err := rows.Scan(&name, &bal); err != nil {
		t.Fatal(err)
	}
	if name != "User" || bal != 420.0 {
		t.Fatalf("unexpected row values: name=%q bal=%v", name, bal)
	}

	aggRows, err := db.Query(ctx, "SELECT COUNT(*), SUM(balance) FROM users")
	if err != nil {
		t.Fatal(err)
	}
	defer aggRows.Close()
	if !aggRows.Next() {
		t.Fatal("expected aggregate result row")
	}
	var cnt int64
	var sum float64
	if err := aggRows.Scan(&cnt, &sum); err != nil {
		t.Fatal(err)
	}
	if cnt != 100 || sum != 50500.0 {
		t.Fatalf("unexpected aggregate: cnt=%d sum=%v", cnt, sum)
	}
}

func BenchmarkEmbeddedPointSelect(b *testing.B) {
	db, err := OpenInMemory()
	if err != nil {
		b.Fatal(err)
	}
	defer db.Close()
	ctx := context.Background()

	_, _ = db.Exec(ctx, "CREATE TABLE bench_emb (id INT PRIMARY KEY, name VARCHAR, val DOUBLE)")
	for i := int64(1); i <= 1000; i++ {
		_, _ = db.Exec(ctx, "INSERT INTO bench_emb (id, name, val) VALUES ($1, $2, $3)", i, "alice", float64(i)*1.5)
	}

	b.ResetTimer()
	b.ReportAllocs()
	for i := 0; i < b.N; i++ {
		id := int64(i%1000 + 1)
		rows, err := db.Query(ctx, "SELECT name, val FROM bench_emb WHERE id = $1", id)
		if err != nil {
			b.Fatal(err)
		}
		if rows.Next() {
			var name string
			var val float64
			_ = rows.Scan(&name, &val)
		}
		_ = rows.Close()
	}
}

func BenchmarkEmbeddedPointInsert(b *testing.B) {
	db, err := OpenInMemory()
	if err != nil {
		b.Fatal(err)
	}
	defer db.Close()
	ctx := context.Background()
	_, _ = db.Exec(ctx, "CREATE TABLE bench_emb_ins (id INT PRIMARY KEY, name VARCHAR, val DOUBLE)")

	b.ResetTimer()
	b.ReportAllocs()
	for i := 0; i < b.N; i++ {
		if _, err := db.Exec(ctx, "INSERT INTO bench_emb_ins (id, name, val) VALUES ($1, $2, $3)", int64(i+1), "alice", 42.5); err != nil {
			b.Fatal(err)
		}
	}
}
