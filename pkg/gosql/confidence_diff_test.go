package gosql

import (
	"context"
	"math"
	"slices"
	"testing"
)

type oracleRow struct {
	id   int64
	grp  int64
	val  float64
	null bool
	flag bool
	tag  string
}

func TestDifferentialSQLVsReferenceOracle(t *testing.T) {
	db, err := OpenInMemory()
	if err != nil {
		t.Fatal(err)
	}
	defer db.Close()
	ctx := context.Background()

	_, err = db.Exec(ctx, "CREATE TABLE df_main (id INT PRIMARY KEY, grp INT, val DOUBLE, flag BOOLEAN, tag VARCHAR)")
	if err != nil {
		t.Fatal(err)
	}
	_, _ = db.Exec(ctx, "CREATE TABLE df_dim (id INT PRIMARY KEY, gname VARCHAR)")
	_, _ = db.Exec(ctx, "CREATE TABLE df_empty (id INT PRIMARY KEY, note VARCHAR)")
	_, _ = db.Exec(ctx, "INSERT INTO df_dim VALUES (1, 'G1'), (2, 'G2'), (3, 'G3'), (4, 'G4')")

	const bulkN = 1280
	ids := make([]int64, bulkN)
	grps := make([]int64, bulkN)
	vals := make([]float64, bulkN)
	flags := make([]bool, bulkN)
	tags := make([]string, bulkN)

	oracle := make(map[int64]oracleRow, bulkN+64)
	for i := 0; i < bulkN; i++ {
		id := int64(i + 1)
		grp := int64((i % 4) + 1)
		v := float64(((i*73+19)%500)-200) * 0.5
		fl := i%3 == 0
		tg := "tag"
		ids[i], grps[i], vals[i], flags[i], tags[i] = id, grp, v, fl, tg
		oracle[id] = oracleRow{id: id, grp: grp, val: v, flag: fl, tag: tg}
	}

	insStmt, err := db.Prepare(ctx, "INSERT INTO df_main (id, grp, val, flag, tag) VALUES ($1, $2, $3, $4, $5)")
	if err != nil {
		t.Fatal(err)
	}
	if _, err := insStmt.ExecColumns(ctx, bulkN, ids, grps, vals, flags, tags); err != nil {
		t.Fatal(err)
	}

	// Add NULLs, negative edges, and Zero-AST multi-row inserts + update/delete mutations.
	_, err = db.Exec(ctx, "INSERT INTO df_main VALUES (2001, 1, NULL, true, 'n1'), (2002, 2, -999.5, false, 'n2'), (2003, 4, 888.5, true, 'n3')")
	if err != nil {
		t.Fatal(err)
	}
	oracle[2001] = oracleRow{id: 2001, grp: 1, null: true, flag: true, tag: "n1"}
	oracle[2002] = oracleRow{id: 2002, grp: 2, val: -999.5, flag: false, tag: "n2"}
	oracle[2003] = oracleRow{id: 2003, grp: 4, val: 888.5, flag: true, tag: "n3"}

	if _, err := db.Exec(ctx, "DELETE FROM df_main WHERE id = 500"); err != nil {
		t.Fatal(err)
	}
	delete(oracle, 500)
	if _, err := db.Exec(ctx, "UPDATE df_main SET val = 777.25 WHERE id = 100"); err != nil {
		t.Fatal(err)
	}
	r100 := oracle[100]
	r100.val = 777.25
	oracle[100] = r100

	// Stateless Exec must reject BEGIN cleanly, while explicit Tx Rollback must not leak into oracle state.
	if _, err := db.Exec(ctx, "BEGIN"); err == nil {
		t.Fatal("expected stateless db.Exec(BEGIN) to return explicit error")
	}
	tx, err := db.Begin(ctx)
	if err != nil {
		t.Fatal(err)
	}
	if _, err := tx.Exec(ctx, "INSERT INTO df_main VALUES (3000, 1, 5000.0, true, 'ghost')"); err != nil {
		t.Fatal(err)
	}
	if err := tx.Rollback(ctx); err != nil {
		t.Fatal(err)
	}

	// Compute oracle ground truth across filtered/unfiltered/TopK queries.
	var allRows []oracleRow
	var expSumAll, expSumGt50, expRangeSum float64
	var expCntGt50, expRangeCnt, expNonNull int64
	expMin, expMax := math.MaxFloat64, -math.MaxFloat64
	for _, r := range oracle {
		allRows = append(allRows, r)
		if !r.null {
			expNonNull++
			expSumAll += r.val
			if r.val < expMin {
				expMin = r.val
			}
			if r.val > expMax {
				expMax = r.val
			}
			if r.val > 50.0 {
				expSumGt50 += r.val
				expCntGt50++
			}
			if r.id > 600 && r.id <= 1200 {
				expRangeSum += r.val
				expRangeCnt++
			}
		}
	}

	var gotCnt, gotNonNull int64
	var gotSum, gotMin, gotMax float64
	queryOne(t, db, "SELECT COUNT(*), COUNT(val), SUM(val), MIN(val), MAX(val) FROM df_main", nil, &gotCnt, &gotNonNull, &gotSum, &gotMin, &gotMax)
	if gotCnt != int64(len(oracle)) || gotNonNull != expNonNull || math.Abs(gotSum-expSumAll) > 1e-4 || gotMin != expMin || gotMax != expMax {
		t.Fatalf("agg oracle mismatch: got=(%d,%d,%.2f,%.2f,%.2f) exp=(%d,%d,%.2f,%.2f,%.2f)",
			gotCnt, gotNonNull, gotSum, gotMin, gotMax, len(oracle), expNonNull, expSumAll, expMin, expMax)
	}

	queryOne(t, db, "SELECT COUNT(*), SUM(val) FROM df_main WHERE val > 50.0", nil, &gotCnt, &gotSum)
	if gotCnt != expCntGt50 || math.Abs(gotSum-expSumGt50) > 1e-4 {
		t.Fatalf("val>50 oracle mismatch: got=(%d,%.2f) exp=(%d,%.2f)", gotCnt, gotSum, expCntGt50, expSumGt50)
	}

	queryOne(t, db, "SELECT COUNT(val), SUM(val) FROM df_main WHERE id > 600 AND id <= 1200", nil, &gotCnt, &gotSum)
	if gotCnt != expRangeCnt || math.Abs(gotSum-expRangeSum) > 1e-4 {
		t.Fatalf("range oracle mismatch: got=(%d,%.2f) exp=(%d,%.2f)", gotCnt, gotSum, expRangeCnt, expRangeSum)
	}

	// Unselected aggregate inside HAVING (SUM not selected).
	hRows, err := db.Query(ctx, "SELECT grp FROM df_main GROUP BY grp HAVING SUM(val) > -1000000 ORDER BY grp ASC")
	if err != nil {
		t.Fatal(err)
	}
	var gotGrps []int64
	for hRows.Next() {
		var g int64
		_ = hRows.Scan(&g)
		gotGrps = append(gotGrps, g)
	}
	if err := hRows.Err(); err != nil {
		_ = hRows.Close()
		t.Fatalf("HAVING unselected aggregate err: %v", err)
	}
	_ = hRows.Close()
	if len(gotGrps) != 4 {
		t.Fatalf("HAVING unselected aggregate mismatch: gotGrps=%v", gotGrps)
	}

	// Differential Top-K DESC vs sorted Go oracle.
	slices.SortFunc(allRows, func(a, b oracleRow) int {
		if a.null != b.null {
			if a.null {
				return 1
			}
			return -1
		}
		if a.val != b.val {
			if a.val > b.val {
				return -1
			}
			return 1
		}
		if a.id < b.id {
			return -1
		}
		return 1
	})
	tRows, err := db.Query(ctx, "SELECT id, val FROM df_main WHERE val IS NOT NULL ORDER BY val DESC LIMIT 5 OFFSET 2")
	if err != nil {
		t.Fatal(err)
	}
	idx := 2
	for tRows.Next() {
		var gid int64
		var gval float64
		_ = tRows.Scan(&gid, &gval)
		if gval != allRows[idx].val {
			_ = tRows.Close()
			t.Fatalf("Top-K diff[%d]: got val=%v, oracle=%v", idx, gval, allRows[idx].val)
		}
		idx++
	}
	_ = tRows.Close()
	if idx != 7 {
		t.Fatalf("expected 5 Top-K rows, got %d", idx-2)
	}
}

func TestErrorPropagationAndSerialPersistence(t *testing.T) {
	dir := t.TempDir()
	opts := DefaultOptions()
	opts.SyncWAL = false
	db, err := Open(dir, opts)
	if err != nil {
		t.Fatal(err)
	}
	defer db.Close()
	ctx := context.Background()

	_, _ = db.Exec(ctx, "CREATE TABLE ep_t (id SERIAL PRIMARY KEY, v INT, d INT)")
	// Errors on 0-row table must still reject missing columns in SELECT and WHERE.
	for _, badQ := range []string{
		"SELECT missing_c FROM ep_t",
		"SELECT missing_c + 1 FROM ep_t",
		"SELECT v FROM ep_t WHERE missing_w = 1",
	} {
		if _, err := db.Query(ctx, badQ); err == nil {
			t.Fatalf("expected missing column error for empty table query %q", badQ)
		}
	}

	_, _ = db.Exec(ctx, "INSERT INTO ep_t (v, d) VALUES (10, 0), (20, 2)")
	_, _ = db.Exec(ctx, "INSERT INTO ep_t (id, v, d) VALUES (50, 30, 3)")
	if _, err := db.Exec(ctx, "INSERT INTO ep_t (v, d) VALUES (35, 5)"); err != nil {
		t.Fatalf("in-process SERIAL after explicit id=50 failed: %v", err)
	}
	var preReopenMax int64
	queryOne(t, db, "SELECT MAX(id) FROM ep_t", nil, &preReopenMax)
	if preReopenMax != 51 {
		t.Fatalf("expected immediate SERIAL=51 after explicit id=50, got %d", preReopenMax)
	}

	// Division by zero inside ProjectionExecutor must return error, not silent NULL.
	rows, err := db.Query(ctx, "SELECT v / d FROM ep_t")
	if err == nil {
		divErr := false
		for rows.Next() {
			var res int64
			if err := rows.Scan(&res); err != nil {
				divErr = true
			}
		}
		if rows.Err() != nil {
			divErr = true
		}
		_ = rows.Close()
		if !divErr {
			t.Fatalf("expected division by zero error during Scan/Next")
		}
	}

	// Reopen DB and confirm SERIAL auto-ID resumes past max explicit id=50 without collision.
	_ = db.Close()
	db2, err := Open(dir, opts)
	if err != nil {
		t.Fatal(err)
	}
	defer db2.Close()

	if _, err := db2.Exec(ctx, "INSERT INTO ep_t (v, d) VALUES (40, 4)"); err != nil {
		t.Fatalf("post-reopen SERIAL insert failed: %v", err)
	}
	var maxID int64
	queryOne(t, db2, "SELECT MAX(id) FROM ep_t", nil, &maxID)
	if maxID <= 50 {
		t.Fatalf("expected resumed SERIAL id > 50, got %d", maxID)
	}
}
