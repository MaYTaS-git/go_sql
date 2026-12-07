package pgwire

import (
	"bufio"
	"bytes"
	"encoding/binary"
	"fmt"
	"testing"
	"time"

	"gosql/internal/catalog"
	"gosql/internal/cluster"
	"gosql/internal/config"
	"gosql/internal/storage"
)

func pgExecSimple(t *testing.T, addr string, sql string) ([]string, [][]string, string) {
	t.Helper()
	c, br, _, _ := dialTestClient(t, addr)
	defer c.Close()
	return pgExecOnConn(t, c, br, sql)
}

func pgExecOnConn(t *testing.T, c interface{ Write([]byte) (int, error) }, br *bufio.Reader, sql string) ([]string, [][]string, string) {
	t.Helper()
	var q []byte
	q = append(q, TypeQuery, 0, 0, 0, 0)
	q = append(q, sql...)
	q = append(q, 0)
	binary.BigEndian.PutUint32(q[1:5], uint32(len(q)-1))
	if _, err := c.Write(q); err != nil {
		t.Fatal(err)
	}
	var cols []string
	var rows [][]string
	var sqlErr string
	for {
		mt, pay := readPGFrame(t, br)
		switch mt {
		case TypeRowDescription:
			n := int(binary.BigEndian.Uint16(pay[:2]))
			off := 2
			for i := 0; i < n; i++ {
				end := bytes.IndexByte(pay[off:], 0)
				cols = append(cols, string(pay[off:off+end]))
				off += end + 1 + 18
			}
		case TypeDataRow:
			n := int(binary.BigEndian.Uint16(pay[:2]))
			off := 2
			r := make([]string, n)
			for i := 0; i < n; i++ {
				ln := int(int32(binary.BigEndian.Uint32(pay[off : off+4])))
				off += 4
				if ln >= 0 {
					r[i] = string(pay[off : off+ln])
					off += ln
				}
			}
			rows = append(rows, r)
		case TypeErrorResponse:
			sqlErr = string(pay)
		case TypeReadyForQuery:
			return cols, rows, sqlErr
		}
	}
}

func pgExecNamedPrepared(t *testing.T, c interface{ Write([]byte) (int, error) }, br *bufio.Reader, stmtName, sql string, arg string) (string, string) {
	t.Helper()
	var buf bytes.Buffer
	// Parse
	var p bytes.Buffer
	p.WriteString(stmtName)
	p.WriteByte(0)
	p.WriteString(sql)
	p.WriteByte(0)
	binary.Write(&p, binary.BigEndian, uint16(0))
	buf.WriteByte(TypeParse)
	binary.Write(&buf, binary.BigEndian, uint32(4+p.Len()))
	buf.Write(p.Bytes())

	// Bind
	var b bytes.Buffer
	b.WriteByte(0) // unnamed portal
	b.WriteString(stmtName)
	b.WriteByte(0)
	binary.Write(&b, binary.BigEndian, uint16(0))
	binary.Write(&b, binary.BigEndian, uint16(1))
	binary.Write(&b, binary.BigEndian, int32(len(arg)))
	b.WriteString(arg)
	binary.Write(&b, binary.BigEndian, uint16(0))
	buf.WriteByte(TypeBind)
	binary.Write(&buf, binary.BigEndian, uint32(4+b.Len()))
	buf.Write(b.Bytes())

	// Execute + Sync
	var e bytes.Buffer
	e.WriteByte(0)
	binary.Write(&e, binary.BigEndian, uint32(0))
	buf.WriteByte(TypeExecute)
	binary.Write(&buf, binary.BigEndian, uint32(4+e.Len()))
	buf.Write(e.Bytes())
	buf.Write([]byte{TypeSync, 0, 0, 0, 4})

	if _, err := c.Write(buf.Bytes()); err != nil {
		t.Fatal(err)
	}
	var gotVal, gotErr string
	for {
		mt, pay := readPGFrame(t, br)
		if mt == TypeDataRow && len(pay) >= 6 {
			ln := int(binary.BigEndian.Uint32(pay[2:6]))
			gotVal = string(pay[6 : 6+ln])
		} else if mt == TypeErrorResponse {
			gotErr = string(pay)
		} else if mt == TypeReadyForQuery {
			return gotVal, gotErr
		}
	}
}

func TestStage2HAReadWriteSplitAndReplicaGuard(t *testing.T) {
	priEng, err := storage.OpenMemEngine(32)
	if err != nil {
		t.Fatal(err)
	}
	defer priEng.Close()
	priClk := storage.NewClock()
	priCat := catalog.NewCatalog()
	priCfg := config.DefaultConfig()
	priCfg.Host, priCfg.Port = "127.0.0.1", 0
	priSrv := NewServer(priCfg, priCat, priEng, priClk)
	if err := priSrv.Start(); err != nil {
		t.Fatal(err)
	}
	defer priSrv.Stop()

	rs := cluster.NewReplicationServer("127.0.0.1:0", priEng)
	if err := rs.Start(); err != nil {
		t.Fatal(err)
	}
	defer rs.Stop()

	repEng, err := storage.OpenMemEngine(32)
	if err != nil {
		t.Fatal(err)
	}
	defer repEng.Close()
	repClk := storage.NewClock()
	repCat := catalog.NewCatalog()
	RegisterReplicaHooks(repEng, repCat)
	rf := cluster.StartReplicaFollower(rs.Addr(), repEng, repClk)
	defer rf.Stop()

	repCfg := config.DefaultConfig()
	repCfg.Host, repCfg.Port = "127.0.0.1", 0
	repSrv := NewServer(repCfg, repCat, repEng, repClk)
	if err := repSrv.Start(); err != nil {
		t.Fatal(err)
	}
	defer repSrv.Stop()

	proxy := cluster.NewRWProxy("127.0.0.1:0", priSrv.Addr().String(), []string{repSrv.Addr().String()})
	if err := proxy.Start(); err != nil {
		t.Fatal(err)
	}
	defer proxy.Stop()

	c, br, _, _ := dialTestClient(t, proxy.Addr())
	defer c.Close()

	// 1. Direct write attempted on Replica PG port must be rejected cleanly with SQLSTATE 25006.
	_, _, rErr := pgExecSimple(t, repSrv.Addr().String(), "CREATE TABLE bad (id INT PRIMARY KEY)")
	if !bytes.Contains([]byte(rErr), []byte("25006")) {
		t.Fatalf("expected 25006 on direct replica DDL, got %q", rErr)
	}

	// 2. DDL + Index + DML through RWProxy route to Primary cleanly.
	for _, stmt := range []string{
		"CREATE TABLE ha_users (id INT PRIMARY KEY, grp INT, name VARCHAR)",
		"CREATE INDEX idx_ha_grp ON ha_users (grp)",
		"INSERT INTO ha_users VALUES (1, 10, 'alice'), (2, 20, 'bob'), (3, 10, 'carol')",
		"UPDATE ha_users SET name = 'alice_v2' WHERE id = 1",
		"DELETE FROM ha_users WHERE id = 2",
	} {
		_, _, e := pgExecOnConn(t, c, br, stmt)
		if e != "" {
			t.Fatalf("primary SQL %q error: %s", stmt, e)
		}
	}

	// Wait briefly for async WAL replication of latest commit to Replica.
	priSeq := priEng.CDCNextSeq()
	deadline := time.Now().Add(3 * time.Second)
	for rf.LastAppliedSeq() < priSeq && time.Now().Before(deadline) {
		time.Sleep(5 * time.Millisecond)
	}
	if rf.LastAppliedSeq() < priSeq {
		t.Fatalf("replica lagged: got=%d want=%d", rf.LastAppliedSeq(), priSeq)
	}

	// 3. Direct SQL write DML/COPY on Replica port must fail with 25006.
	_, _, dmlErr := pgExecSimple(t, repSrv.Addr().String(), "INSERT INTO ha_users VALUES (99, 1, 'bad')")
	if !bytes.Contains([]byte(dmlErr), []byte("25006")) {
		t.Fatalf("expected 25006 on direct replica INSERT, got %q", dmlErr)
	}

	// 4. Read-only Simple SELECT & Index Query via RWProxy must route to Replica and see replicated rows.
	prevReads := proxy.ReplicaReads.Load()
	_, rows, qErr := pgExecOnConn(t, c, br, "SELECT id, name FROM ha_users WHERE grp = 10 ORDER BY id")
	if qErr != "" || len(rows) != 2 || rows[0][1] != "alice_v2" || rows[1][1] != "carol" {
		t.Fatalf("proxy replica SELECT mismatch: err=%q rows=%v", qErr, rows)
	}
	if proxy.ReplicaReads.Load() <= prevReads {
		t.Fatalf("expected RWProxy to route SELECT to Replica, ReplicaReads=%d", proxy.ReplicaReads.Load())
	}

	// 5. Named Extended Query works on Replica AND seamlessly switches to Primary inside BEGIN...COMMIT.
	val, pErr := pgExecNamedPrepared(t, c, br, "get_u", "SELECT name FROM ha_users WHERE id = $1", "1")
	if pErr != "" || val != "alice_v2" {
		t.Fatalf("named prepared SELECT on replica failed: val=%q err=%q", val, pErr)
	}
	_, _, _ = pgExecOnConn(t, c, br, "BEGIN")
	_, _, _ = pgExecOnConn(t, c, br, "INSERT INTO ha_users VALUES (4, 30, 'dave')")
	val4, tErr := pgExecNamedPrepared(t, c, br, "get_u", "SELECT name FROM ha_users WHERE id = $1", "4")
	if tErr != "" || val4 != "dave" {
		t.Fatalf("same named prepared SELECT inside write txn failed on Primary: val=%q err=%q", val4, tErr)
	}
	_, _, _ = pgExecOnConn(t, c, br, "COMMIT")

	// 6. Replica failure mid-session falls back seamlessly to Primary with zero client errors.
	_ = repSrv.Stop()
	rf.Stop()
	_, rows2, fErr := pgExecOnConn(t, c, br, "SELECT COUNT(*) FROM ha_users")
	if fErr != "" || len(rows2) != 1 || rows2[0][0] != fmt.Sprintf("%d", 3) {
		t.Fatalf("proxy fallback to primary failed: err=%q rows=%v", fErr, rows2)
	}
}
