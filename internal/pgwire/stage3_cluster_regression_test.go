package pgwire

import (
	"bytes"
	"encoding/binary"
	"fmt"
	"io"
	"strings"
	"testing"

	"gosql/internal/catalog"
	"gosql/internal/cluster"
	"gosql/internal/config"
	"gosql/internal/storage"
)

func TestStage3DiskHNSWJoinsAndSubqueries(t *testing.T) {
	nodes := make([]*testShardNode, 2)
	addrs := make([]string, 2)
	for i := 0; i < 2; i++ {
		eng, err := storage.OpenEngine(t.TempDir(), 32, 100, false)
		if err != nil {
			t.Fatal(err)
		}
		clk := storage.NewClock()
		clk.EnableHLC()
		cat := catalog.NewCatalog()
		srv := cluster.NewShardServer("127.0.0.1:0", NewFullShardBackend(eng, cat, clk), clk)
		if err := srv.Start(); err != nil {
			t.Fatal(err)
		}
		nodes[i] = &testShardNode{eng: eng, cat: cat, clk: clk, srv: srv, addr: srv.Addr()}
		addrs[i] = srv.Addr()
	}

	coordCat := catalog.NewCatalog()
	coordClk := storage.NewClock()
	coord := cluster.NewCoordinator(addrs, coordCat, coordClk)
	defer coord.Close()

	cfg := config.DefaultConfig()
	cfg.Host, cfg.Port = "127.0.0.1", 0
	pgSrv := NewServer(cfg, coordCat, nodes[0].eng, coordClk)
	pgSrv.SetCoordinator(coord)
	if err := pgSrv.Start(); err != nil {
		t.Fatal(err)
	}
	defer func() {
		_ = pgSrv.Stop()
		for _, nd := range nodes {
			_ = nd.srv.Stop()
			_ = nd.eng.Close()
		}
	}()

	c, br, _, _ := dialTestClient(t, pgSrv.Addr().String())
	defer c.Close()
	exec := func(sql string) [][]string {
		_, rows, err := pgExecOnConn(t, c, br, sql)
		if err != "" {
			t.Fatalf("SQL %q failed: %s", sql, err)
		}
		return rows
	}

	// 1. CROSS JOIN (subquery) and FULL OUTER JOIN (subquery UNION ALL) across shards.
	exec("CREATE TABLE lt_cats (id INT PRIMARY KEY, cname TEXT)")
	exec("INSERT INTO lt_cats VALUES (1, 'Alpha'), (2, 'Beta'), (3, 'Gamma'), (4, 'Delta')")
	exec("CREATE TABLE lt_items (id INT PRIMARY KEY, cid INT, price DOUBLE PRECISION)")
	exec("INSERT INTO lt_items VALUES (10, 1, 5.0), (11, 1, 7.0), (12, 2, 9.0), (13, 3, 11.0)")

	if got := exec("SELECT COUNT(*) FROM (SELECT id FROM lt_cats WHERE id <= 2) a CROSS JOIN (SELECT id FROM lt_cats WHERE id <= 3) b"); len(got) != 1 || got[0][0] != "6" {
		t.Fatalf("CROSS JOIN subquery mismatch: got %v, want [[6]]", got)
	}
	if got := exec("SELECT COUNT(*) FROM lt_cats FULL OUTER JOIN (SELECT id FROM lt_cats WHERE id <= 2 UNION ALL SELECT 99 AS id) b ON lt_cats.id = b.id"); len(got) != 1 || got[0][0] != "5" {
		t.Fatalf("FULL OUTER JOIN union subquery mismatch: got %v, want [[5]]", got)
	}
	if got := exec("SELECT COUNT(*) FROM lt_items WHERE cid IN (SELECT id FROM lt_cats WHERE cname = 'Alpha')"); len(got) != 1 || got[0][0] != "2" {
		t.Fatalf("IN (SELECT ...) mismatch: got %v, want [[2]]", got)
	}
	if got := exec("SELECT COUNT(*) FROM lt_items WHERE cid IN (SELECT id FROM lt_cats WHERE cname = 'Missing')"); len(got) != 1 || got[0][0] != "0" {
		t.Fatalf("empty IN (SELECT ...) mismatch: got %v, want [[0]]", got)
	}

	// 2. Post-CREATE INDEX HNSW live INSERT + DELETE + BEGIN/COMMIT sync on disk shards.
	exec("CREATE TABLE lt_vecs (id INT PRIMARY KEY, label TEXT, emb VECTOR(4))")
	var vals []string
	for i := 1; i <= 400; i++ {
		vals = append(vals, fmt.Sprintf("(%d, 'v%d', '[%d.0, %d.0, 0.50, 0.10]')", i, i, i, 400-i))
	}
	exec("INSERT INTO lt_vecs VALUES " + strings.Join(vals, ", "))
	exec("CREATE INDEX idx_lt_vecs ON lt_vecs USING hnsw (emb)")
	exec("INSERT INTO lt_vecs VALUES (900, 'new_best', '[10.0, 391.0, 0.50, 0.10]')")
	exec("DELETE FROM lt_vecs WHERE id = 10")

	top := exec("SELECT id FROM lt_vecs ORDER BY emb <=> '[10.0, 391.0, 0.50, 0.10]' LIMIT 5")
	if len(top) != 5 || top[0][0] != "900" {
		t.Fatalf("HNSW live INSERT/DELETE sync mismatch: got %v", top)
	}
	for _, r := range top {
		if r[0] == "10" {
			t.Fatalf("deleted id=10 returned by HNSW top-k: %v", top)
		}
	}

	// 3. Multi-statement explicit 2PC txn INSERT/DELETE sync against persisted HNSW graph.
	exec("BEGIN")
	exec("INSERT INTO lt_vecs VALUES (901, 'exact_tx', '[1.0, 399.0, 0.50, 0.10]')")
	exec("DELETE FROM lt_vecs WHERE id = 1")
	exec("COMMIT")
	topTx := exec("SELECT id FROM lt_vecs ORDER BY emb <=> '[1.0, 399.0, 0.50, 0.10]' LIMIT 3")
	if len(topTx) == 0 || topTx[0][0] != "901" {
		t.Fatalf("explicit 2PC HNSW sync mismatch: got %v", topTx)
	}

	// 4. Extended protocol cursor with maxRows=2 returns PortalSuspended pages cleanly across shards.
	exec("INSERT INTO lt_cats VALUES (5, 'Epsilon')")
	var pb, bb bytes.Buffer
	pb.WriteString("s_cur\x00SELECT id, cname FROM lt_cats ORDER BY id\x00")
	_ = binary.Write(&pb, binary.BigEndian, uint16(0))
	bb.WriteString("p_cur\x00s_cur\x00\x00\x00\x00\x00\x00\x00")
	_ = writeFrame(c, TypeParse, pb.Bytes())
	_ = writeFrame(c, TypeBind, bb.Bytes())
	_ = writeFrame(c, TypeDescribe, []byte("Pp_cur\x00"))
	eb := append([]byte("p_cur\x00"), 0, 0, 0, 2)
	for page := 1; page <= 3; page++ {
		_ = writeFrame(c, TypeExecute, eb)
		_ = writeFrame(c, TypeSync, nil)
		rowsPage, gotSusp, gotDone := 0, false, false
		for {
			mt, l, rerr := ReadMessageHeader(c)
			if rerr != nil {
				t.Fatal(rerr)
			}
			pay := make([]byte, l-4)
			_, _ = io.ReadFull(c, pay)
			switch mt {
			case TypeDataRow:
				rowsPage++
			case TypePortalSuspended:
				gotSusp = true
			case TypeCommandComplete:
				gotDone = true
			case TypeErrorResponse:
				t.Fatalf("cursor page %d error: %s", page, string(pay))
			case TypeReadyForQuery:
				goto pageDone
			}
		}
	pageDone:
		if page < 3 && (rowsPage != 2 || !gotSusp || gotDone) {
			t.Fatalf("cursor page %d mismatch: rows=%d susp=%v done=%v", page, rowsPage, gotSusp, gotDone)
		}
		if page == 3 && (rowsPage != 1 || gotSusp || !gotDone) {
			t.Fatalf("cursor page 3 mismatch: rows=%d susp=%v done=%v", rowsPage, gotSusp, gotDone)
		}
	}
}

func TestStandaloneExplicitTxnHNSWSync(t *testing.T) {
	eng, err := storage.OpenEngine(t.TempDir(), 32, 100, false)
	if err != nil {
		t.Fatal(err)
	}
	defer eng.Close()
	clk := storage.NewClock()
	cat := catalog.NewCatalog()
	cfg := config.DefaultConfig()
	cfg.Host, cfg.Port = "127.0.0.1", 0
	pgSrv := NewServer(cfg, cat, eng, clk)
	if err := pgSrv.Start(); err != nil {
		t.Fatal(err)
	}
	defer pgSrv.Stop()

	c, br, _, _ := dialTestClient(t, pgSrv.Addr().String())
	defer c.Close()
	exec := func(sql string) [][]string {
		_, rows, err := pgExecOnConn(t, c, br, sql)
		if err != "" {
			t.Fatalf("SQL %q failed: %s", sql, err)
		}
		return rows
	}

	exec("CREATE TABLE vec_tx (id INT PRIMARY KEY, emb VECTOR(2))")
	exec("INSERT INTO vec_tx VALUES (1, '[1.0, 0.0]'), (2, '[0.0, 1.0]')")
	exec("CREATE INDEX idx_vec_tx ON vec_tx USING hnsw (emb)")

	exec("BEGIN")
	exec("INSERT INTO vec_tx VALUES (99, '[0.0, 1.0]')")
	exec("DELETE FROM vec_tx WHERE id = 2")
	exec("COMMIT")

	got := exec("SELECT id FROM vec_tx ORDER BY emb <=> '[0.0, 1.0]' LIMIT 2")
	if len(got) != 2 || got[0][0] != "99" || got[1][0] != "1" {
		t.Fatalf("standalone explicit txn HNSW sync mismatch: got %v", got)
	}
}
