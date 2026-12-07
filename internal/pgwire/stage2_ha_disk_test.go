package pgwire

import (
	"fmt"
	"strings"
	"testing"
	"time"

	"gosql/internal/catalog"
	"gosql/internal/cluster"
	"gosql/internal/config"
	"gosql/internal/storage"
)

func TestStage2DiskReplicaBulkAndDDLCatchup(t *testing.T) {
	priEng, err := storage.OpenEngine(t.TempDir(), 32, 100, true)
	if err != nil {
		t.Fatal(err)
	}
	defer priEng.Close()
	priClk := storage.NewClock()
	priCat := catalog.NewCatalog()

	rs := cluster.NewReplicationServer("127.0.0.1:0", priEng)
	if err := rs.Start(); err != nil {
		t.Fatal(err)
	}
	defer rs.Stop()

	repEng, err := storage.OpenEngine(t.TempDir(), 32, 100, true)
	if err != nil {
		t.Fatal(err)
	}
	defer repEng.Close()
	repClk := storage.NewClock()
	repCat := catalog.NewCatalog()
	RegisterReplicaHooks(repEng, repCat)
	rf := cluster.StartReplicaFollower(rs.Addr(), repEng, repClk)
	defer rf.Stop()

	priCfg := config.DefaultConfig()
	priCfg.Host, priCfg.Port = "127.0.0.1", 0
	priSrv := NewServer(priCfg, priCat, priEng, priClk)
	if err := priSrv.Start(); err != nil {
		t.Fatal(err)
	}
	defer priSrv.Stop()

	repCfg := config.DefaultConfig()
	repCfg.Host, repCfg.Port = "127.0.0.1", 0
	repSrv := NewServer(repCfg, repCat, repEng, repClk)
	if err := repSrv.Start(); err != nil {
		t.Fatal(err)
	}
	defer repSrv.Stop()

	c, br, _, _ := dialTestClient(t, priSrv.Addr().String())
	defer c.Close()
	exec := func(sql string) {
		if _, _, e := pgExecOnConn(t, c, br, sql); e != "" {
			t.Fatalf("primary %q failed: %s", sql, e)
		}
	}

	exec("CREATE TABLE lt_ddl (id SERIAL PRIMARY KEY, code INT UNIQUE, title VARCHAR NOT NULL DEFAULT 'u', flag BOOLEAN DEFAULT true)")
	exec("ALTER TABLE lt_ddl ADD COLUMN score DOUBLE DEFAULT 1.5")
	exec("INSERT INTO lt_ddl (code, title, score) VALUES (200, 'second', 9.5)")
	exec("ALTER TABLE lt_ddl DROP COLUMN flag")

	// Simulate OLAP 5,000-row batch load before creating lt_stress.
	exec("CREATE TABLE lt_olap (id INT PRIMARY KEY, v INT)")
	var sb strings.Builder
	sb.WriteString("INSERT INTO lt_olap VALUES ")
	for i := 1; i <= 5000; i++ {
		if i > 1 {
			sb.WriteByte(',')
		}
		fmt.Fprintf(&sb, "(%d, %d)", i, i*2)
	}
	exec(sb.String())
	exec("CREATE TABLE lt_stress (id INT PRIMARY KEY, val DOUBLE)")
	exec("INSERT INTO lt_stress VALUES (1, 10.5), (2, 20.5)")

	t0 := time.Now()
	priSeq := priEng.CDCNextSeq()
	deadline := time.Now().Add(15 * time.Second)
	for rf.LastAppliedSeq() < priSeq && time.Now().Before(deadline) {
		time.Sleep(10 * time.Millisecond)
	}
	t.Logf("priSeq=%d repSeq=%d catchup=%v", priSeq, rf.LastAppliedSeq(), time.Since(t0))
	if rf.LastAppliedSeq() < priSeq {
		t.Fatalf("replica lagged: rep=%d pri=%d", rf.LastAppliedSeq(), priSeq)
	}

	rc, rbr, _, _ := dialTestClient(t, repSrv.Addr().String())
	defer rc.Close()
	if _, rows, e := pgExecOnConn(t, rc, rbr, "SELECT id, code, title, score FROM lt_ddl WHERE code = 200"); e != "" || len(rows) != 1 || rows[0][2] != "second" {
		t.Fatalf("replica lt_ddl mismatch: err=%q rows=%v", e, rows)
	}
	if _, rows, e := pgExecOnConn(t, rc, rbr, "SELECT COUNT(*) FROM lt_olap"); e != "" || len(rows) != 1 || rows[0][0] != "5000" {
		t.Fatalf("replica lt_olap mismatch: err=%q rows=%v", e, rows)
	}
	if _, rows, e := pgExecOnConn(t, rc, rbr, "SELECT COUNT(*) FROM lt_stress"); e != "" || len(rows) != 1 || rows[0][0] != "2" {
		t.Fatalf("replica lt_stress mismatch: err=%q rows=%v", e, rows)
	}
}
