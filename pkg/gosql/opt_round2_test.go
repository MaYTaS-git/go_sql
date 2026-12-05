package gosql

import (
	"context"
	"math"
	"testing"
)

func queryOne(t *testing.T, db *DB, q string, args []any, dest ...any) {
	t.Helper()
	rows, err := db.Query(context.Background(), q, args...)
	if err != nil {
		t.Fatal(err)
	}
	defer rows.Close()
	if !rows.Next() {
		t.Fatalf("no rows for query %q", q)
	}
	if err := rows.Scan(dest...); err != nil {
		t.Fatal(err)
	}
}

func TestZeroASTMultiRowAndExecColumns(t *testing.T) {
	db, err := OpenInMemory()
	if err != nil {
		t.Fatal(err)
	}
	defer db.Close()
	ctx := context.Background()

	_, err = db.Exec(ctx, "CREATE TABLE items (id INT PRIMARY KEY, name VARCHAR, price DOUBLE)")
	if err != nil {
		t.Fatal(err)
	}

	// Pure-literal multi-row (Zero-AST RawTuples path), including negative floats.
	n, err := db.Exec(ctx, "INSERT INTO items VALUES (1, 'a', 10.5), (2, 'b', -2.5), (3, 'c', 3.0)")
	if err != nil || n != 3 {
		t.Fatalf("multi-row literal insert failed: n=%d err=%v", n, err)
	}
	// Mixed expression row fallback to normal AST parsing.
	n, err = db.Exec(ctx, "INSERT INTO items VALUES (4, 'd', 2 + 2), (5, 'e', 5.0)")
	if err != nil || n != 2 {
		t.Fatalf("mixed multi-row insert failed: n=%d err=%v", n, err)
	}
	// Conflict handling preserves fallback cleanly.
	n, err = db.Exec(ctx, "INSERT INTO items VALUES (5, 'dup', 99.0), (6, 'f', 6.0) ON CONFLICT DO NOTHING")
	if err != nil || n != 1 {
		t.Fatalf("on conflict insert failed: n=%d err=%v", n, err)
	}

	stmt, err := db.Prepare(ctx, "INSERT INTO items (id, name, price) VALUES ($1, $2, $3)")
	if err != nil {
		t.Fatal(err)
	}
	const bulk = 2500
	ids := make([]int64, bulk)
	names := make([]string, bulk)
	prices := make([]float64, bulk)
	for i := 0; i < bulk; i++ {
		ids[i] = int64(100 + i)
		names[i] = "bulk"
		prices[i] = float64(i%50) + 1.25
	}
	n, err = stmt.ExecColumns(ctx, bulk, ids, names, prices)
	if err != nil || n != bulk {
		t.Fatalf("ExecColumns failed: n=%d err=%v", n, err)
	}

	var cnt int64
	queryOne(t, db, "SELECT COUNT(*) FROM items", nil, &cnt)
	if cnt != 6+bulk {
		t.Fatalf("unexpected row count: got %d", cnt)
	}
}

func TestZoneMapAndFusedAggAccuracy(t *testing.T) {
	db, err := OpenInMemory()
	if err != nil {
		t.Fatal(err)
	}
	defer db.Close()
	ctx := context.Background()

	_, _ = db.Exec(ctx, "CREATE TABLE metrics (id INT PRIMARY KEY, grp INT, val DOUBLE)")
	stmt, _ := db.Prepare(ctx, "INSERT INTO metrics (id, grp, val) VALUES ($1, $2, $3)")

	const total = 3200
	ids := make([]int64, total)
	grps := make([]int64, total)
	vals := make([]float64, total)
	expSumAll := 0.0
	expSumGt1500 := 0.0
	expCntGt1500 := int64(0)
	expSumValGt200 := 0.0
	expCntValGt200 := int64(0)
	for i := 0; i < total; i++ {
		id := int64(i + 1)
		v := float64((i * 13) % 500)
		ids[i] = id
		grps[i] = int64(i % 4)
		vals[i] = v
		expSumAll += v
		if id > 1500 {
			expSumGt1500 += v
			expCntGt1500++
		}
		if v > 200.0 {
			expSumValGt200 += v
			expCntValGt200++
		}
	}
	if _, err := stmt.ExecColumns(ctx, total, ids, grps, vals); err != nil {
		t.Fatal(err)
	}
	// Add 1 NULL row in trailing chunk to test mixed NULL / no-NULL chunks together.
	if _, err := stmt.Exec(ctx, int64(9999), int64(0), nil); err != nil {
		t.Fatal(err)
	}

	var cnt, cntV int64
	var sumV, avgV, minV, maxV float64
	queryOne(t, db, "SELECT COUNT(*), COUNT(val), SUM(val), AVG(val), MIN(val), MAX(val) FROM metrics", nil,
		&cnt, &cntV, &sumV, &avgV, &minV, &maxV)
	if cnt != total+1 || cntV != total || math.Abs(sumV-expSumAll) > 1e-6 || minV != 0 || maxV != 499 {
		t.Fatalf("unfiltered mismatch: cnt=%d cntV=%d sum=%.2f min=%.2f max=%.2f", cnt, cntV, sumV, minV, maxV)
	}

	// Range predicate triggers ZoneSkipAll + ZoneMatchAll.
	queryOne(t, db, "SELECT COUNT(val), SUM(val) FROM metrics WHERE id > 1500 AND id < 9000", nil, &cnt, &sumV)
	if cnt != expCntGt1500 || math.Abs(sumV-expSumGt1500) > 1e-6 {
		t.Fatalf("id>1500 mismatch: cnt=%d want %d sum=%.2f want %.2f", cnt, expCntGt1500, sumV, expSumGt1500)
	}

	// Mixed fused predicate (branchless in clean chunks + fallback in null tail chunk).
	queryOne(t, db, "SELECT COUNT(*), SUM(val) FROM metrics WHERE val > 200.0", nil, &cnt, &sumV)
	if cnt != expCntValGt200 || math.Abs(sumV-expSumValGt200) > 1e-6 {
		t.Fatalf("val>200 mismatch: cnt=%d want %d sum=%.2f want %.2f", cnt, expCntValGt200, sumV, expSumValGt200)
	}

	// ZoneSkipAll across entire table.
	queryOne(t, db, "SELECT COUNT(*) FROM metrics WHERE id > 99999", nil, &cnt)
	if cnt != 0 {
		t.Fatalf("empty range mismatch: cnt=%d", cnt)
	}
}

func TestParallelTopKSortAndFlatJoin(t *testing.T) {
	db, err := OpenInMemory()
	if err != nil {
		t.Fatal(err)
	}
	defer db.Close()
	ctx := context.Background()

	_, _ = db.Exec(ctx, "CREATE TABLE orders (id INT PRIMARY KEY, cid INT, label VARCHAR, score DOUBLE)")
	_, _ = db.Exec(ctx, "CREATE TABLE customers (id INT PRIMARY KEY, cname VARCHAR)")
	_, _ = db.Exec(ctx, "CREATE TABLE empty_tbl (id INT PRIMARY KEY, tag VARCHAR)")

	const n = 2600
	stmt, _ := db.Prepare(ctx, "INSERT INTO orders (id, cid, label, score) VALUES ($1, $2, $3, $4)")
	ids := make([]int64, n)
	cids := make([]int64, n)
	labels := make([]string, n)
	scores := make([]float64, n)
	for i := 0; i < n; i++ {
		ids[i] = int64(i + 1)
		cids[i] = int64((i % 5) + 1)
		labels[i] = "ord"
		scores[i] = float64((i * 37) % 1000)
	}
	if _, err := stmt.ExecColumns(ctx, n, ids, cids, labels, scores); err != nil {
		t.Fatal(err)
	}
	for c := int64(1); c <= 5; c++ {
		_, _ = db.Exec(ctx, "INSERT INTO customers VALUES ($1, $2)", c, "cust")
	}

	rows, err := db.Query(ctx, "SELECT id AS oid, score FROM orders ORDER BY score DESC, oid ASC LIMIT 5")
	if err != nil {
		t.Fatal(err)
	}
	var got []float64
	for rows.Next() {
		var oid int64
		var sc float64
		if err := rows.Scan(&oid, &sc); err != nil {
			t.Fatal(err)
		}
		got = append(got, sc)
	}
	_ = rows.Close()
	if len(got) != 5 || got[0] != 999 {
		t.Fatalf("unexpected multi-col topK: %v", got)
	}

	// Single-column parallel Top-K with offset & reordered projection.
	rows, err = db.Query(ctx, "SELECT label, id AS oid FROM orders WHERE score >= 990 ORDER BY score DESC LIMIT 3 OFFSET 1")
	if err != nil {
		t.Fatal(err)
	}
	cnt := 0
	for rows.Next() {
		var lbl string
		var oid int64
		if err := rows.Scan(&lbl, &oid); err != nil || lbl != "ord" {
			t.Fatalf("parallel Top-K scan err=%v lbl=%q", err, lbl)
		}
		cnt++
	}
	_ = rows.Close()
	if cnt != 3 {
		t.Fatalf("expected 3 parallel Top-K rows, got %d", cnt)
	}

	// Multi-chunk flat int32 INNER JOIN (>1024 output rows crossing chunk boundaries).
	var joinCnt int64
	queryOne(t, db, "SELECT COUNT(*) FROM orders INNER JOIN customers ON orders.cid = customers.id", nil, &joinCnt)
	if joinCnt != n {
		t.Fatalf("INNER JOIN count mismatch: got %d want %d", joinCnt, n)
	}

	// LEFT JOIN against empty right table must preserve all left rows with NULL right columns.
	var leftCnt int64
	queryOne(t, db, "SELECT COUNT(*) FROM orders LEFT JOIN empty_tbl ON orders.cid = empty_tbl.id", nil, &leftCnt)
	if leftCnt != n {
		t.Fatalf("LEFT JOIN empty mismatch: got %d want %d", leftCnt, n)
	}
}

func TestParallelFloat32HNSWAndDiskReload(t *testing.T) {
	dir := t.TempDir()
	opts := DefaultOptions()
	opts.SyncWAL = false
	db, err := Open(dir, opts)
	if err != nil {
		t.Fatal(err)
	}
	ctx := context.Background()

	_, _ = db.Exec(ctx, "CREATE TABLE docs (id INT PRIMARY KEY, score DOUBLE)")
	stmt, _ := db.Prepare(ctx, "INSERT INTO docs (id, score) VALUES ($1, $2)")
	const rows = 4500
	ids := make([]int64, rows)
	scores := make([]float64, rows)
	for i := 0; i < rows; i++ {
		ids[i] = int64(i + 1)
		scores[i] = float64(i) * 0.5
	}
	if _, err := stmt.ExecColumns(ctx, rows, ids, scores); err != nil {
		t.Fatal(err)
	}

	_, _ = db.Exec(ctx, "CREATE TABLE embs (id INT PRIMARY KEY, v VECTOR)")
	vs, _ := db.Prepare(ctx, "INSERT INTO embs (id, v) VALUES ($1, $2)")
	for i := int64(1); i <= 400; i++ {
		vec := make([]float64, 32)
		for d := range vec {
			vec[d] = float64((int(i)+d)%13+1) * 0.1
		}
		if _, err := vs.Exec(ctx, i, vec); err != nil {
			t.Fatal(err)
		}
	}
	if _, err := db.Exec(ctx, "CREATE INDEX idx_embs_v ON embs USING hnsw (v)"); err != nil {
		t.Fatal(err)
	}
	_ = db.Close()

	// Reopen and verify parallel LE V2 columnar snapshot + HNS3 index reload.
	db2, err := Open(dir, opts)
	if err != nil {
		t.Fatal(err)
	}
	defer db2.Close()

	var sum float64
	queryOne(t, db2, "SELECT SUM(score) FROM docs WHERE id > 1000", nil, &sum)
	wantSum := float64(rows-1000) * (float64(1000*0.5+float64(rows-1)*0.5) / 2.0)
	if math.Abs(sum-wantSum) > 1e-3 {
		t.Fatalf("disk reload sum mismatch: got %.2f want %.2f", sum, wantSum)
	}

	qVec := make([]float64, 32)
	for d := range qVec {
		qVec[d] = float64((10+d)%13+1) * 0.1
	}
	var topID int64
	queryOne(t, db2, "SELECT id FROM embs ORDER BY v <=> $1 LIMIT 1", []any{qVec}, &topID)
	if topID != 10 && topID%13 != 10 {
		t.Fatalf("unexpected HNSW reload top1 id=%d", topID)
	}
}
