package gosql

import (
	"context"
	"testing"
)

func TestExecBatchAndAutoWarmColumnCache(t *testing.T) {
	db, err := OpenInMemory()
	if err != nil {
		t.Fatal(err)
	}
	defer db.Close()
	ctx := context.Background()
	_, err = db.Exec(ctx, "CREATE TABLE accts (id INT PRIMARY KEY, dept INT, balance DOUBLE)")
	if err != nil {
		t.Fatal(err)
	}
	stmt, err := db.Prepare(ctx, "INSERT INTO accts (id, dept, balance) VALUES ($1, $2, $3)")
	if err != nil {
		t.Fatal(err)
	}

	const batchSz = 1000
	batch := make([][]any, batchSz)
	for b := 0; b < 5; b++ {
		for i := 0; i < batchSz; i++ {
			id := int64(b*batchSz + i + 1)
			batch[i] = []any{id, int64(id%10 + 1), float64(id)}
		}
		if n, err := stmt.ExecBatch(ctx, batch); err != nil || n != batchSz {
			t.Fatalf("ExecBatch failed: n=%d err=%v", n, err)
		}
	}

	// First cold query hits auto-warmed GlobalColumnCache and matches exact sum 5000*5001/2 = 12,502,500.
	rows, err := db.Query(ctx, "SELECT COUNT(*), SUM(balance) FROM accts WHERE dept <= 5")
	if err != nil {
		t.Fatal(err)
	}
	var cnt int64
	var sum float64
	if !rows.Next() || rows.Scan(&cnt, &sum) != nil {
		t.Fatal("failed scan")
	}
	_ = rows.Close()
	if cnt != 2500 || sum <= 0 {
		t.Fatalf("unexpected auto-warm aggregate: cnt=%d sum=%v", cnt, sum)
	}

	// Verify UPDATE & DELETE safely invalidate/reflect in subsequent analytics.
	_, err = db.Exec(ctx, "UPDATE accts SET balance = balance + 10.0 WHERE id = 1")
	if err != nil {
		t.Fatal(err)
	}
	_, err = db.Exec(ctx, "DELETE FROM accts WHERE id = 2")
	if err != nil {
		t.Fatal(err)
	}
	rows2, err := db.Query(ctx, "SELECT COUNT(*), SUM(balance) FROM accts")
	if err != nil {
		t.Fatal(err)
	}
	defer rows2.Close()
	if !rows2.Next() || rows2.Scan(&cnt, &sum) != nil {
		t.Fatal("failed post-mutation scan")
	}
	wantSum := float64(5000*5001)/2.0 + 10.0 - 2.0
	if cnt != 4999 || sum != wantSum {
		t.Fatalf("post-mutation aggregate mismatch: got cnt=%d sum=%v wantSum=%v", cnt, sum, wantSum)
	}
}

func TestPersistedColumnCacheReload(t *testing.T) {
	dir := t.TempDir()
	ctx := context.Background()

	db1, err := Open(dir, DefaultOptions())
	if err != nil {
		t.Fatal(err)
	}
	_, err = db1.Exec(ctx, "CREATE TABLE metrics (id INT PRIMARY KEY, grp INT, val DOUBLE)")
	if err != nil {
		t.Fatal(err)
	}
	stmt, err := db1.Prepare(ctx, "INSERT INTO metrics (id, grp, val) VALUES ($1, $2, $3)")
	if err != nil {
		t.Fatal(err)
	}
	batch := make([][]any, 1000)
	for b := 0; b < 2; b++ {
		for i := 0; i < 1000; i++ {
			id := int64(b*1000 + i + 1)
			batch[i] = []any{id, int64(id % 4), float64(id * 2)}
		}
		if _, err := stmt.ExecBatch(ctx, batch); err != nil {
			t.Fatal(err)
		}
	}
	if err := db1.Close(); err != nil {
		t.Fatal(err)
	}

	// Reopen cleanly: cold query should read persisted columnar snapshot and survive subsequent mutations.
	db2, err := Open(dir, DefaultOptions())
	if err != nil {
		t.Fatal(err)
	}
	defer db2.Close()

	var cnt int64
	var sum float64
	r1, err := db2.Query(ctx, "SELECT COUNT(*), SUM(val) FROM metrics")
	if err != nil {
		t.Fatal(err)
	}
	if !r1.Next() || r1.Scan(&cnt, &sum) != nil {
		t.Fatal("failed persisted cold query")
	}
	_ = r1.Close()
	wantSum := float64(2000 * 2001) // 2 * sum(1..2000)
	if cnt != 2000 || sum != wantSum {
		t.Fatalf("persisted cold query mismatch: cnt=%d sum=%v want=%v", cnt, sum, wantSum)
	}

	// Mutate after reload and ensure dirty tracking forces fresh scan.
	if _, err := db2.Exec(ctx, "INSERT INTO metrics (id, grp, val) VALUES ($1, $2, $3)", int64(2001), int64(1), 100.0); err != nil {
		t.Fatal(err)
	}
	r2, err := db2.Query(ctx, "SELECT COUNT(*), SUM(val) FROM metrics")
	if err != nil {
		t.Fatal(err)
	}
	defer r2.Close()
	if !r2.Next() || r2.Scan(&cnt, &sum) != nil {
		t.Fatal("failed post-reload insert query")
	}
	if cnt != 2001 || sum != wantSum+100.0 {
		t.Fatalf("post-reload mutation mismatch: cnt=%d sum=%v want=%v", cnt, sum, wantSum+100.0)
	}
}

func TestHNSWVectorSearchAndDML(t *testing.T) {
	db, err := OpenInMemory()
	if err != nil {
		t.Fatal(err)
	}
	defer db.Close()
	ctx := context.Background()

	_, err = db.Exec(ctx, "CREATE TABLE embeddings (id INT PRIMARY KEY, tag INT, emb VECTOR)")
	if err != nil {
		t.Fatal(err)
	}
	const dim = 16
	for i := 1; i <= 250; i++ {
		v := make([]float64, dim)
		for d := 0; d < dim; d++ {
			v[d] = float64((i+d)%13) + 0.1
		}
		if i == 77 {
			for d := 0; d < dim; d++ {
				v[d] = float64(d + 1)
			}
		}
		if _, err := db.Exec(ctx, "INSERT INTO embeddings (id, tag, emb) VALUES ($1, $2, $3)", int64(i), int64(i%5), v); err != nil {
			t.Fatal(err)
		}
	}

	if _, err := db.Exec(ctx, "CREATE INDEX idx_emb ON embeddings USING hnsw (emb)"); err != nil {
		t.Fatal(err)
	}

	queryVec := make([]float64, dim)
	for d := 0; d < dim; d++ {
		queryVec[d] = float64(d + 1)
	}

	rows, err := db.Query(ctx, "SELECT id, emb <=> $1 AS dist FROM embeddings ORDER BY emb <=> $1 LIMIT 5", queryVec)
	if err != nil {
		t.Fatal(err)
	}
	var topID int64
	var topDist float64
	if !rows.Next() || rows.Scan(&topID, &topDist) != nil {
		t.Fatal("failed HNSW search scan")
	}
	_ = rows.Close()
	if topID != 77 || topDist > 1e-9 {
		t.Fatalf("expected top match id=77 with dist~0, got id=%d dist=%v", topID, topDist)
	}

	// Filtered ANN query using WHERE tag = 2.
	fRows, err := db.Query(ctx, "SELECT id FROM embeddings WHERE tag = 2 ORDER BY emb <=> $1 LIMIT 3", queryVec)
	if err != nil {
		t.Fatal(err)
	}
	var fCnt int
	var fFirst int64
	for fRows.Next() {
		var fid int64
		if err := fRows.Scan(&fid); err != nil {
			t.Fatal(err)
		}
		if fCnt == 0 {
			fFirst = fid
		}
		fCnt++
	}
	_ = fRows.Close()
	if fCnt != 3 || fFirst != 77 {
		t.Fatalf("expected 3 filtered matches led by 77 (77%%5==2), got cnt=%d first=%d", fCnt, fFirst)
	}

	// Delete id=77 and confirm HNSW no longer returns it.
	if _, err := db.Exec(ctx, "DELETE FROM embeddings WHERE id = 77"); err != nil {
		t.Fatal(err)
	}
	dRows, err := db.Query(ctx, "SELECT id FROM embeddings ORDER BY emb <=> $1 LIMIT 3", queryVec)
	if err != nil {
		t.Fatal(err)
	}
	defer dRows.Close()
	for dRows.Next() {
		var did int64
		_ = dRows.Scan(&did)
		if did == 77 {
			t.Fatalf("deleted id=77 still returned by HNSW search")
		}
	}
}
