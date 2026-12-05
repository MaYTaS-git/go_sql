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

func TestPreparedAndAnalyticalPaths(t *testing.T) {
	db, err := OpenInMemory()
	if err != nil {
		t.Fatal(err)
	}
	defer db.Close()
	ctx := context.Background()

	_, err = db.Exec(ctx, "CREATE TABLE depts (id INT PRIMARY KEY, dname VARCHAR)")
	if err != nil {
		t.Fatal(err)
	}
	_, err = db.Exec(ctx, "CREATE TABLE emp (id INT PRIMARY KEY, dept_id INT, name VARCHAR, salary DOUBLE)")
	if err != nil {
		t.Fatal(err)
	}
	_, _ = db.Exec(ctx, "INSERT INTO depts VALUES (1, 'Eng'), (2, 'Sales')")
	_, _ = db.Exec(ctx, "INSERT INTO emp VALUES (1, 1, 'Alice', 100.0), (2, 1, 'Bob', 200.0), (3, 2, 'Cara', 150.0), (4, 2, 'Dan', 50.0)")

	stmt, err := db.Prepare(ctx, "SELECT name, salary FROM emp WHERE id = $1")
	if err != nil {
		t.Fatal(err)
	}
	var name string
	var sal float64
	found, err := stmt.QueryRowScan([]any{int64(2)}, &name, &sal)
	if err != nil || !found || name != "Bob" || sal != 200.0 {
		t.Fatalf("prepared QueryRowScan failed: found=%v name=%q sal=%v err=%v", found, name, sal, err)
	}

	// Parallel/Vectorized GROUP BY + HAVING + ORDER BY
	gRows, err := db.Query(ctx, "SELECT dept_id, COUNT(*), SUM(salary) FROM emp WHERE salary >= 50.0 GROUP BY dept_id HAVING SUM(salary) > 100.0 ORDER BY dept_id ASC")
	if err != nil {
		t.Fatal(err)
	}
	defer gRows.Close()
	var groups int
	for gRows.Next() {
		var did, c int64
		var s float64
		if err := gRows.Scan(&did, &c, &s); err != nil {
			t.Fatal(err)
		}
		groups++
		if (did == 1 && (c != 2 || s != 300.0)) || (did == 2 && (c != 2 || s != 200.0)) {
			t.Fatalf("unexpected group row: did=%d c=%d s=%v", did, c, s)
		}
	}
	if groups != 2 {
		t.Fatalf("expected 2 groups, got %d", groups)
	}

	// Columnar Hash Join + Top-K ORDER BY LIMIT + Vectorized Projection
	jRows, err := db.Query(ctx, "SELECT emp.name, depts.dname, emp.salary * 1.1 AS adj FROM emp INNER JOIN depts ON emp.dept_id = depts.id ORDER BY adj DESC LIMIT 2")
	if err != nil {
		t.Fatal(err)
	}
	defer jRows.Close()
	if !jRows.Next() {
		t.Fatal("expected first join row")
	}
	var en, dn string
	var adj float64
	if err := jRows.Scan(&en, &dn, &adj); err != nil {
		t.Fatal(err)
	}
	if en != "Bob" || dn != "Eng" || adj < 219.9 || adj > 220.1 {
		t.Fatalf("unexpected top join row: en=%q dn=%q adj=%v", en, dn, adj)
	}

	// DISTINCT
	dRows, err := db.Query(ctx, "SELECT DISTINCT dept_id FROM emp")
	if err != nil {
		t.Fatal(err)
	}
	defer dRows.Close()
	distCnt := 0
	for dRows.Next() {
		var d int64
		_ = dRows.Scan(&d)
		distCnt++
	}
	if distCnt != 2 {
		t.Fatalf("expected 2 distinct dept_ids, got %d", distCnt)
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

func BenchmarkPreparedPointSelect(b *testing.B) {
	db, err := OpenInMemory()
	if err != nil {
		b.Fatal(err)
	}
	defer db.Close()
	ctx := context.Background()

	_, _ = db.Exec(ctx, "CREATE TABLE bench_prep (id INT PRIMARY KEY, name VARCHAR, val DOUBLE)")
	for i := int64(1); i <= 1000; i++ {
		_, _ = db.Exec(ctx, "INSERT INTO bench_prep (id, name, val) VALUES ($1, $2, $3)", i, "alice", float64(i)*1.5)
	}
	stmt, err := db.Prepare(ctx, "SELECT name, val FROM bench_prep WHERE id = $1")
	if err != nil {
		b.Fatal(err)
	}
	var args = []any{int64(1)}
	var name string
	var val float64

	b.ResetTimer()
	b.ReportAllocs()
	for i := 0; i < b.N; i++ {
		args[0] = int64(i%1000 + 1)
		_, _ = stmt.QueryRowScan(args, &name, &val)
	}
}

func BenchmarkPreparedPointInsert(b *testing.B) {
	db, err := OpenInMemory()
	if err != nil {
		b.Fatal(err)
	}
	defer db.Close()
	ctx := context.Background()
	_, _ = db.Exec(ctx, "CREATE TABLE bench_prep_ins (id INT PRIMARY KEY, name VARCHAR, val DOUBLE)")
	stmt, err := db.Prepare(ctx, "INSERT INTO bench_prep_ins (id, name, val) VALUES ($1, $2, $3)")
	if err != nil {
		b.Fatal(err)
	}

	b.ResetTimer()
	b.ReportAllocs()
	for i := 0; i < b.N; i++ {
		if _, err := stmt.Exec(ctx, int64(i+1), "alice", 42.5); err != nil {
			b.Fatal(err)
		}
	}
}

func TestExecBatch(t *testing.T) {
	db, err := OpenInMemory()
	if err != nil {
		t.Fatal(err)
	}
	defer db.Close()
	ctx := context.Background()
	_, _ = db.Exec(ctx, "CREATE TABLE batch_t (id INT PRIMARY KEY, name VARCHAR, val DOUBLE)")
	stmt, err := db.Prepare(ctx, "INSERT INTO batch_t (id, name, val) VALUES ($1, $2, $3)")
	if err != nil {
		t.Fatal(err)
	}
	batch := [][]any{
		{int64(1), "a", 1.5},
		{int64(2), "b", 2.5},
		{int64(3), "c", 3.5},
	}
	n, err := stmt.ExecBatch(ctx, batch)
	if err != nil || n != 3 {
		t.Fatalf("ExecBatch failed: n=%d err=%v", n, err)
	}
	// Duplicate key must reject atomically.
	if _, err := stmt.ExecBatch(ctx, [][]any{{int64(4), "d", 4.5}, {int64(2), "dup", 0.0}}); err == nil {
		t.Fatalf("expected duplicate key error in ExecBatch")
	}
	rows, err := db.Query(ctx, "SELECT COUNT(*) FROM batch_t")
	if err != nil {
		t.Fatal(err)
	}
	defer rows.Close()
	var cnt int64
	if !rows.Next() || rows.Scan(&cnt) != nil || cnt != 3 {
		t.Fatalf("expected 3 committed rows after rollback, got %d", cnt)
	}
}
