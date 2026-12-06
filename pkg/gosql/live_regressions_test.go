package gosql

import (
	"context"
	"testing"
)

func TestLiveBugFixRegressions(t *testing.T) {
	db, err := OpenInMemory()
	if err != nil {
		t.Fatal(err)
	}
	defer db.Close()
	ctx := context.Background()

	// 1. Compound aggregate expressions (CASE WHEN SUM(x) = ...).
	var sum float64
	var label string
	queryOne(t, db, "WITH cte AS (SELECT 10 AS x UNION ALL SELECT 20) SELECT SUM(x), CASE WHEN SUM(x) = 30 THEN 'ok'::VARCHAR ELSE 'no' END FROM cte", nil, &sum, &label)
	if sum != 30 || label != "ok" {
		t.Fatalf("compound agg mismatch: sum=%v label=%q", sum, label)
	}

	// 2. Missing column error even on empty/non-empty tables.
	_, _ = db.Exec(ctx, "CREATE TABLE reg_t (id INT PRIMARY KEY, cid INT, cname VARCHAR)")
	if _, err := db.Query(ctx, "SELECT nope_col FROM reg_t"); err == nil {
		t.Fatalf("expected error selecting nonexistent column")
	}

	// 3. Qualified duplicate column lookup across comma implicit join WHERE predicate.
	_, _ = db.Exec(ctx, "CREATE TABLE reg_c (id INT PRIMARY KEY, tag VARCHAR)")
	_, _ = db.Exec(ctx, "INSERT INTO reg_c VALUES (3, 'Gamma')")
	_, _ = db.Exec(ctx, "INSERT INTO reg_t VALUES (10, 3, 'row10')")
	var gotID int64
	var gotTag string
	queryOne(t, db, "SELECT reg_t.id, reg_c.tag FROM reg_t, reg_c WHERE reg_t.cid = reg_c.id AND reg_t.id = 10", nil, &gotID, &gotTag)
	if gotID != 10 || gotTag != "Gamma" {
		t.Fatalf("comma join qualified predicate mismatch: id=%d tag=%q", gotID, gotTag)
	}

	// 4. Vector literal '[...]' in ORDER BY vec <=> '[...]' LIMIT K.
	_, _ = db.Exec(ctx, "CREATE TABLE reg_v (id INT PRIMARY KEY, emb VECTOR)")
	_, _ = db.Exec(ctx, "INSERT INTO reg_v VALUES (1, '[1.0, 9.0, 0.5]'), (2, '[9.0, 1.0, 0.5]')")
	var topVID int64
	queryOne(t, db, "SELECT id FROM reg_v ORDER BY emb <=> '[9.0, 1.0, 0.5]' LIMIT 1", nil, &topVID)
	if topVID != 2 {
		t.Fatalf("vector literal Top-K mismatch: got %d want 2", topVID)
	}
}
