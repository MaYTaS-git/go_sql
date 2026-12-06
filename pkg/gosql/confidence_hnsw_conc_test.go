package gosql

import (
	"context"
	"fmt"
	"math"
	"slices"
	"sync"
	"testing"
)

func topVecIDs(t *testing.T, db *DB, op string, q []float64, k int) []int64 {
	t.Helper()
	rows, err := db.Query(context.Background(), fmt.Sprintf("SELECT id FROM hv ORDER BY v %s $1 LIMIT %d", op, k), q)
	if err != nil {
		t.Fatalf("vector query %s failed: %v", op, err)
	}
	defer rows.Close()
	out := make([]int64, 0, k)
	for rows.Next() {
		var id int64
		if err := rows.Scan(&id); err != nil {
			t.Fatalf("vector scan %s failed: %v", op, err)
		}
		out = append(out, id)
	}
	if err := rows.Err(); err != nil {
		t.Fatalf("vector rows err %s: %v", op, err)
	}
	return out
}

func TestMultiMetricHNSWEquivalenceAndConcurrency(t *testing.T) {
	opts := DefaultOptions()
	opts.SyncWAL = false
	db, err := Open(t.TempDir(), opts)
	if err != nil {
		t.Fatal(err)
	}
	defer db.Close()
	ctx := context.Background()

	if _, err := db.Exec(ctx, "CREATE TABLE hv (id INT PRIMARY KEY, v VECTOR(4))"); err != nil {
		t.Fatal(err)
	}
	seeds := []struct {
		id  int64
		vec string
	}{
		{1, "[1.0, 0.2, 0.0, 0.0]"},
		{2, "[5.0, 1.5, 0.0, 0.0]"},
		{3, "[0.9, 0.25, 0.0, 0.0]"},
		{4, "[0.0, 1.0, 0.0, 0.0]"},
		{5, "[0.0, 0.0, 1.0, 0.0]"},
		{6, "[0.0, 0.0, 0.0, 1.0]"},
		{7, "[-1.0, 0.0, 0.0, 0.0]"},
		{8, "[0.5, 0.5, 0.5, 0.5]"},
		{9, "[0.2, 0.8, 0.1, 0.1]"},
		{10, "[0.1, 0.1, 0.9, 0.2]"},
		{11, "[0.3, 0.4, 0.2, 0.7]"},
		{12, "[0.7, -0.2, 0.1, 0.0]"},
	}
	for _, s := range seeds {
		if _, err := db.Exec(ctx, fmt.Sprintf("INSERT INTO hv VALUES (%d, '%s')", s.id, s.vec)); err != nil {
			t.Fatal(err)
		}
	}

	q := []float64{1.0, 0.2, 0.0, 0.0}
	exactCos := topVecIDs(t, db, "<=>", q, 3)
	exactL2 := topVecIDs(t, db, "<->", q, 3)
	exactIP := topVecIDs(t, db, "<#>", q, 3)
	if exactCos[0] != 1 || exactL2[0] != 1 || exactIP[0] != 2 {
		t.Fatalf("unexpected exact tops: cos=%v l2=%v ip=%v", exactCos, exactL2, exactIP)
	}

	if _, err := db.Exec(ctx, "CREATE INDEX idx_hv ON hv USING hnsw (v)"); err != nil {
		t.Fatal(err)
	}
	for _, tc := range []struct {
		op   string
		want []int64
	}{
		{"<=>", exactCos},
		{"<->", exactL2},
		{"<#>", exactIP},
	} {
		got := topVecIDs(t, db, tc.op, q, 3)
		if !slices.Equal(got, tc.want) {
			t.Fatalf("HNSW %s mismatch: got %v, exact %v", tc.op, got, tc.want)
		}
	}

	// Verify live DML updates keep all 3 metrics accurate with HNSW active.
	if _, err := db.Exec(ctx, "UPDATE hv SET v = '[50.0, 0.0, 0.0, 0.0]' WHERE id = 4"); err != nil {
		t.Fatal(err)
	}
	if gotIP := topVecIDs(t, db, "<#>", q, 1); gotIP[0] != 4 {
		t.Fatalf("post-UPDATE IP top1: got %v want [4]", gotIP)
	}
	if _, err := db.Exec(ctx, "DELETE FROM hv WHERE id = 1"); err != nil {
		t.Fatal(err)
	}
	if slices.Contains(topVecIDs(t, db, "<=>", q, 5), 1) || slices.Contains(topVecIDs(t, db, "<->", q, 5), 1) {
		t.Fatalf("deleted vector id=1 returned after HNSW DELETE")
	}
	if _, err := db.Exec(ctx, "INSERT INTO hv VALUES (100, '[1.0, 0.2, 0.0, 0.0]')"); err != nil {
		t.Fatal(err)
	}
	if topVecIDs(t, db, "<=>", q, 1)[0] != 100 || topVecIDs(t, db, "<->", q, 1)[0] != 100 {
		t.Fatalf("post-INSERT exact match id=100 not ranked #1")
	}

	// Concurrent reads + disjoint writes + duplicate-PK errors under shared DB.
	if _, err := db.Exec(ctx, "CREATE TABLE conc_t (id INT PRIMARY KEY, grp INT, v INT)"); err != nil {
		t.Fatal(err)
	}
	for i := 1; i <= 40; i++ {
		if _, err := db.Exec(ctx, "INSERT INTO conc_t VALUES ($1, $2, $3)", int64(i), int64(i%4), int64(i*10)); err != nil {
			t.Fatal(err)
		}
	}

	var wg sync.WaitGroup
	errCh := make(chan error, 8)
	for g := 0; g < 2; g++ {
		wg.Add(1)
		go func(wid int) {
			defer wg.Done()
			for it := 0; it < 25; it++ {
				id := int64(1000 + wid*100 + it)
				if _, err := db.Exec(ctx, "INSERT INTO conc_t VALUES ($1, $2, $3)", id, int64(wid), int64(it)); err != nil {
					errCh <- fmt.Errorf("writer %d insert: %w", wid, err)
					return
				}
				if it%3 == 0 {
					if _, err := db.Exec(ctx, "INSERT INTO conc_t VALUES (1, 0, 999)"); err == nil {
						errCh <- fmt.Errorf("writer %d: duplicate PK insert succeeded", wid)
						return
					}
				}
				if _, err := db.Exec(ctx, "UPDATE conc_t SET v = v + 1 WHERE id = $1", int64(wid+1)); err != nil {
					errCh <- fmt.Errorf("writer %d update: %w", wid, err)
					return
				}
			}
		}(g)
	}
	for r := 0; r < 2; r++ {
		wg.Add(1)
		go func(rid int) {
			defer wg.Done()
			for it := 0; it < 25; it++ {
				rows, err := db.Query(ctx, "SELECT grp, SUM(v) FROM conc_t GROUP BY grp HAVING SUM(v) >= 0")
				if err != nil {
					errCh <- fmt.Errorf("reader %d query: %w", rid, err)
					return
				}
				for rows.Next() {
					var grp, sum int64
					if err := rows.Scan(&grp, &sum); err != nil {
						_ = rows.Close()
						errCh <- fmt.Errorf("reader %d scan: %w", rid, err)
						return
					}
				}
				if err := rows.Err(); err != nil {
					_ = rows.Close()
					errCh <- fmt.Errorf("reader %d err: %w", rid, err)
					return
				}
				_ = rows.Close()
			}
		}(r)
	}
	wg.Wait()
	close(errCh)
	for err := range errCh {
		t.Fatal(err)
	}

	var cnt, id1Val int64
	queryOne(t, db, "SELECT COUNT(*) FROM conc_t", nil, &cnt)
	queryOne(t, db, "SELECT v FROM conc_t WHERE id = 1", nil, &id1Val)
	if cnt != 90 || id1Val != 35 {
		t.Fatalf("unexpected concurrent final state: cnt=%d (want 90), id1.v=%d (want 35)", cnt, id1Val)
	}
}

func TestHNSWRebuildOutlierReachability(t *testing.T) {
	dir := t.TempDir()
	opts := DefaultOptions()
	opts.SyncWAL = false
	db, err := Open(dir, opts)
	if err != nil {
		t.Fatal(err)
	}
	defer func() { _ = db.Close() }()
	ctx := context.Background()

	_, _ = db.Exec(ctx, "CREATE TABLE hv2 (id INT PRIMARY KEY, emb VECTOR(4))")
	for i := 1; i <= 400; i++ {
		ang := float64(i) * 0.03
		v := []float64{math.Abs(math.Cos(ang))*0.2 + 0.01, math.Abs(math.Sin(ang))*0.2 + 0.01, 0.8, 0.01}
		if _, err := db.Exec(ctx, "INSERT INTO hv2 VALUES ($1, $2)", int64(i), v); err != nil {
			t.Fatal(err)
		}
	}
	if _, err := db.Exec(ctx, "CREATE INDEX idx_hv2 ON hv2 USING hnsw (emb)"); err != nil {
		t.Fatal(err)
	}
	if _, err := db.Exec(ctx, "UPDATE hv2 SET emb = '[1.0, 0.0, 0.0, 0.0]' WHERE id = 5"); err != nil {
		t.Fatal(err)
	}
	if _, err := db.Exec(ctx, "DELETE FROM hv2 WHERE id = 6"); err != nil {
		t.Fatal(err)
	}
	_ = db.Close()

	db2, err := Open(dir, opts)
	if err != nil {
		t.Fatal(err)
	}
	defer func() { _ = db2.Close() }()
	var topX int64
	queryOne(t, db2, "SELECT id FROM hv2 ORDER BY emb <=> '[1.0, 0.0, 0.0, 0.0]' LIMIT 1", nil, &topX)
	if _, err := db2.Exec(ctx, "UPDATE hv2 SET emb = '[0.0, 1.0, 0.0, 0.0]' WHERE id = 7"); err != nil {
		t.Fatal(err)
	}
	if _, err := db2.Exec(ctx, "INSERT INTO hv2 VALUES (1001, '[0.0, 0.0, 1.0, 0.0]')"); err != nil {
		t.Fatal(err)
	}
	// Simulate crash before PersistEngineIndexes by closing engine directly, then reopen cleanly.
	_ = db2.engine.Close()
	db2.engine = nil
	db3, err := Open(dir, opts)
	if err != nil {
		t.Fatal(err)
	}
	defer func() { _ = db3.Close() }()
	var raw7 string
	queryOne(t, db3, "SELECT emb FROM hv2 WHERE id = 7", nil, &raw7)
	t.Logf("id=7 emb after crash: %s", raw7)
	var topYCrash int64
	queryOne(t, db3, "SELECT id FROM hv2 ORDER BY emb <=> '[0.0, 1.0, 0.0, 0.0]' LIMIT 1", nil, &topYCrash)
	if topYCrash != 7 {
		t.Fatalf("post-crash HNSW rebuild topY=%d want 7 (id7=%s)", topYCrash, raw7)
	}
}
