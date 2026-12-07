package pgwire

import (
	"fmt"
	"math"
	"strings"
	"testing"
	"time"

	"gosql/internal/catalog"
	"gosql/internal/cluster"
	"gosql/internal/config"
	"gosql/internal/storage"
)

type testShardNode struct {
	eng  *storage.Engine
	cat  *catalog.Catalog
	clk  *storage.Clock
	srv  *cluster.ShardServer
	addr string
}

func startTestShardCluster(t *testing.T, nShards int) ([]*testShardNode, *cluster.Coordinator, *Server, *storage.Engine, *cluster.ReplicaFollower) {
	t.Helper()
	nodes := make([]*testShardNode, nShards)
	addrs := make([]string, nShards)
	for i := 0; i < nShards; i++ {
		eng, err := storage.OpenMemEngine(32)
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

	// Also attach Stage 2 HA replica follower onto Shard 0 to prove Stage 2 + Stage 3 composition.
	rs0 := cluster.NewReplicationServer("127.0.0.1:0", nodes[0].eng)
	if err := rs0.Start(); err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { _ = rs0.Stop() })
	rep0Eng, err := storage.OpenMemEngine(32)
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { _ = rep0Eng.Close() })
	rep0Clk := storage.NewClock()
	rf0 := cluster.StartReplicaFollower(rs0.Addr(), rep0Eng, rep0Clk)
	t.Cleanup(func() { rf0.Stop() })

	coordCat := catalog.NewCatalog()
	coordClk := storage.NewClock()
	coord := cluster.NewCoordinator(addrs, coordCat, coordClk)
	t.Cleanup(func() { coord.Close() })

	priCfg := config.DefaultConfig()
	priCfg.Host, priCfg.Port = "127.0.0.1", 0
	pgSrv := NewServer(priCfg, coordCat, nodes[0].eng, coordClk)
	pgSrv.SetCoordinator(coord)
	if err := pgSrv.Start(); err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() {
		_ = pgSrv.Stop()
		for _, nd := range nodes {
			_ = nd.srv.Stop()
			_ = nd.eng.Close()
		}
	})
	return nodes, coord, pgSrv, rep0Eng, rf0
}

func TestStage3DistributedSharding2PCScatterAndHNSW(t *testing.T) {
	nodes, coord, pgSrv, rep0Eng, rf0 := startTestShardCluster(t, 3)
	c, br, _, _ := dialTestClient(t, pgSrv.Addr().String())
	defer c.Close()

	exec := func(sql string) [][]string {
		_, rows, err := pgExecOnConn(t, c, br, sql)
		if err != "" {
			t.Fatalf("SQL %q failed: %s", sql, err)
		}
		return rows
	}

	exec("CREATE TABLE orders (id INT PRIMARY KEY, grp INT, amount DOUBLE, tag VARCHAR)")
	exec("CREATE TABLE tenants (tid INT PRIMARY KEY, name VARCHAR) SHARD BY (tid)")
	exec("CREATE TABLE logs (id INT PRIMARY KEY, tid INT, msg VARCHAR) SHARD BY (tid)")
	exec("CREATE TABLE vecs (id INT PRIMARY KEY, emb VECTOR)")
	exec("CREATE INDEX idx_vecs_hnsw ON vecs USING hnsw (emb)")

	// 1. Multi-row INSERT auto-splits via HLC 2PC across all 3 physical shard nodes.
	var vals []string
	oracleGrpCnt := make(map[int]int)
	oracleGrpSum := make(map[int]float64)
	for i := 1; i <= 60; i++ {
		g := (i - 1) % 5
		amt := float64(i * 10)
		vals = append(vals, fmt.Sprintf("(%d, %d, %.1f, 'ord_%02d')", i, g, amt, i))
		if amt >= 100 {
			oracleGrpCnt[g]++
			oracleGrpSum[g] += amt
		}
	}
	exec("INSERT INTO orders VALUES " + strings.Join(vals, ", "))

	// Verify data physically distributed across all 3 shards (not dumped onto one shard).
	counts := make([]int, len(nodes))
	totalPhysical := 0
	for si, nd := range nodes {
		res, err := cluster.NewDefaultShardBackend(nd.eng, nd.cat, nd.clk).ExecuteSQL("postgres", "SELECT COUNT(*) FROM orders", nd.clk.Last())
		if err != nil || len(res.Rows) == 0 {
			t.Fatalf("shard %d count failed: %v", si, err)
		}
		counts[si] = int(res.Rows[0][0].(int64))
		totalPhysical += counts[si]
	}
	for si, cnt := range counts {
		if cnt == 0 {
			t.Fatalf("shard counts=%v (total=%d): shard %d received 0 rows; sharding failed to distribute", counts, totalPhysical, si)
		}
	}
	if totalPhysical != 60 {
		t.Fatalf("sum across physical shards=%d want 60", totalPhysical)
	}

	// Verify Shard 0 HA Replica received Shard 0 writes via WAL CDC.
	deadline := time.Now().Add(3 * time.Second)
	for rf0.LastAppliedSeq() < nodes[0].eng.CDCNextSeq() && time.Now().Before(deadline) {
		time.Sleep(5 * time.Millisecond)
	}
	if rf0.LastAppliedSeq() < nodes[0].eng.CDCNextSeq() || rep0Eng.ReplicaAppliedSeq() == 0 {
		t.Fatalf("Shard 0 HA replica missed replicated 2PC commits: rf=%d s0=%d", rf0.LastAppliedSeq(), nodes[0].eng.CDCNextSeq())
	}

	// 2. 1-hop Single-Shard Point SELECT (Simple & Named Extended Prepared) increments SingleShardOps cleanly.
	beforeSingle := coord.SingleShardOps.Load()
	r1 := exec("SELECT tag, amount FROM orders WHERE id = 17")
	if len(r1) != 1 || r1[0][0] != "ord_17" {
		t.Fatalf("single-shard SELECT failed: %v", r1)
	}
	prepTag, perr := pgExecNamedPrepared(t, c, br, "get_ord", "SELECT tag FROM orders WHERE id = $1", "42")
	if perr != "" || prepTag != "ord_42" {
		t.Fatalf("prepared single-shard SELECT failed: got=%q err=%q", prepTag, perr)
	}
	if coord.SingleShardOps.Load()-beforeSingle < 2 {
		t.Fatalf("expected >=2 1-hop SingleShardOps")
	}

	// 3. Cross-Shard 2PC Atomic Abort when second statement conflicts on duplicate PK.
	// Pick two keys landing on distinct shards or verify id=777 (new) never persists when id=1 (existing) fails.
	exec("BEGIN")
	exec("INSERT INTO orders VALUES (777, 1, 50.0, 'should_abort')")
	exec("INSERT INTO orders VALUES (1, 1, 50.0, 'dup_pk')")
	_, _, commitErr := pgExecOnConn(t, c, br, "COMMIT")
	if commitErr == "" {
		t.Fatalf("expected COMMIT error on cross-shard duplicate PK conflict")
	}
	exec("ROLLBACK")
	if got := exec("SELECT id FROM orders WHERE id = 777"); len(got) != 0 {
		t.Fatalf("2PC abort leaked id=777 across shards: %v", got)
	}

	// 4. Scatter Partial Aggregate + GROUP BY + HAVING + ORDER BY across shards.
	aggRows := exec("SELECT grp, COUNT(*), SUM(amount), AVG(amount) FROM orders WHERE amount >= 100 GROUP BY grp HAVING COUNT(*) >= 10 ORDER BY SUM(amount) DESC")
	if len(aggRows) != 5 {
		t.Fatalf("expected 5 groups, got %d (%v)", len(aggRows), aggRows)
	}
	topGrp := aggRows[0][0]
	var gotSum float64
	fmt.Sscanf(aggRows[0][2], "%f", &gotSum)
	wantGrp := 4 // (5..60 with grp=4 has highest amounts)
	if topGrp != fmt.Sprintf("%d", wantGrp) || math.Abs(gotSum-oracleGrpSum[wantGrp]) > 1e-6 {
		t.Fatalf("scatter partial agg mismatch: got grp=%s sum=%f want grp=%d sum=%f", topGrp, gotSum, wantGrp, oracleGrpSum[wantGrp])
	}

	// 5. Distributed Top-K with projection excluding sort column.
	topRows := exec("SELECT id FROM orders ORDER BY amount DESC LIMIT 3 OFFSET 2")
	if len(topRows) != 3 || topRows[0][0] != "58" || topRows[1][0] != "57" || topRows[2][0] != "56" {
		t.Fatalf("distributed Top-K mismatch: %v", topRows)
	}

	// 6. Distributed Co-Located Join + Cross-Shard Hash Join.
	exec("INSERT INTO tenants VALUES (0, 'Acme'), (1, 'Beta'), (2, 'Gamma')")
	exec("INSERT INTO logs VALUES (101, 0, 'l0'), (102, 1, 'l1'), (103, 2, 'l2')")
	coRows := exec("SELECT t.tid, t.name, l.msg FROM tenants t INNER JOIN logs l ON t.tid = l.tid ORDER BY t.tid")
	if len(coRows) != 3 || coRows[1][1] != "Beta" || coRows[1][2] != "l1" {
		t.Fatalf("co-located shard join failed: %v", coRows)
	}
	joinRows := exec("SELECT o.id, t.name FROM orders o INNER JOIN tenants t ON o.grp = t.tid WHERE o.id <= 3 ORDER BY o.id")
	if len(joinRows) != 3 || joinRows[0][1] != "Acme" || joinRows[1][1] != "Beta" {
		t.Fatalf("cross-shard hash join failed: %v", joinRows)
	}

	// 7. Distributed HNSW Vector Top-K across shards.
	var vVals []string
	for i := 1; i <= 30; i++ {
		ang := float64(i) * 0.1
		vVals = append(vVals, fmt.Sprintf("(%d, '[%.4f, %.4f]')", i, math.Cos(ang), math.Sin(ang)))
	}
	exec("INSERT INTO vecs VALUES " + strings.Join(vVals, ", "))
	vecRows := exec("SELECT id FROM vecs ORDER BY emb <-> '[0.9950, 0.0998]' LIMIT 3")
	if len(vecRows) != 3 || vecRows[0][0] != "1" {
		t.Fatalf("distributed HNSW vector Top-K mismatch: %v", vecRows)
	}
}
