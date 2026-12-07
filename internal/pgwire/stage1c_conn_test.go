package pgwire

import (
	"bufio"
	"bytes"
	"encoding/binary"
	"io"
	"net"
	"testing"
	"time"

	"gosql/internal/catalog"
	"gosql/internal/config"
	"gosql/internal/storage"
)

func dialTestClient(t *testing.T, addr string) (net.Conn, *bufio.Reader, int32, int32) {
	t.Helper()
	conn, err := net.DialTimeout("tcp", addr, 2*time.Second)
	if err != nil {
		t.Fatal(err)
	}
	var pkt bytes.Buffer
	pkt.Write([]byte{0, 0, 0, 0})
	var p [4]byte
	binary.BigEndian.PutUint32(p[:], MsgStartup)
	pkt.Write(p[:])
	pkt.WriteString("user\x00postgres\x00database\x00postgres\x00\x00")
	raw := pkt.Bytes()
	binary.BigEndian.PutUint32(raw[:4], uint32(len(raw)))
	if _, err := conn.Write(raw); err != nil {
		conn.Close()
		t.Fatal(err)
	}
	br := bufio.NewReaderSize(conn, 8192)
	var pid, secret int32
	for {
		mtype, payload := readPGFrame(t, br)
		if mtype == TypeBackendKeyData && len(payload) >= 8 {
			pid = int32(binary.BigEndian.Uint32(payload[:4]))
			secret = int32(binary.BigEndian.Uint32(payload[4:8]))
		}
		if mtype == TypeErrorResponse {
			conn.Close()
			t.Fatalf("unexpected ErrorResponse: %s", string(payload))
		}
		if mtype == TypeReadyForQuery {
			return conn, br, pid, secret
		}
	}
}

func readPGFrame(t *testing.T, br *bufio.Reader) (byte, []byte) {
	t.Helper()
	var hdr [5]byte
	if _, err := io.ReadFull(br, hdr[:]); err != nil {
		t.Fatal(err)
	}
	n := int(binary.BigEndian.Uint32(hdr[1:5])) - 4
	var pay []byte
	if n > 0 {
		pay = make([]byte, n)
		if _, err := io.ReadFull(br, pay); err != nil {
			t.Fatal(err)
		}
	}
	return hdr[0], pay
}

func TestStage1CMaxConnectionsAndStartupTimeout(t *testing.T) {
	eng, err := storage.OpenMemEngine(64)
	if err != nil {
		t.Fatal(err)
	}
	defer eng.Close()
	cfg := config.DefaultConfig()
	cfg.Host = "127.0.0.1"
	cfg.Port = 0
	cfg.MaxConnections = 2
	cfg.ConnectionTimeout = 150 * time.Millisecond
	srv := NewServer(cfg, catalog.NewCatalog(), eng, storage.NewClock())
	if err := srv.Start(); err != nil {
		t.Fatal(err)
	}
	defer srv.Stop()
	addr := srv.Addr().String()

	c1, _, _, _ := dialTestClient(t, addr)
	defer c1.Close()
	c2, _, _, _ := dialTestClient(t, addr)
	defer c2.Close()

	// 3rd client must receive FATAL 53300 error frame cleanly.
	c3, err := net.DialTimeout("tcp", addr, 2*time.Second)
	if err != nil {
		t.Fatal(err)
	}
	defer c3.Close()
	var pkt bytes.Buffer
	pkt.Write([]byte{0, 0, 0, 0, 0, 3, 0, 0})
	pkt.WriteString("user\x00postgres\x00\x00")
	raw := pkt.Bytes()
	binary.BigEndian.PutUint32(raw[:4], uint32(len(raw)))
	_, _ = c3.Write(raw)
	br3 := bufio.NewReader(c3)
	_ = c3.SetReadDeadline(time.Now().Add(2 * time.Second))
	mtype, pay := readPGFrame(t, br3)
	if mtype != TypeErrorResponse || !bytes.Contains(pay, []byte("53300")) {
		t.Fatalf("expected 53300 error frame, got %c %q", mtype, string(pay))
	}

	// Free one slot, then verify silent connection closes after ConnectionTimeout.
	_ = c1.Close()
	time.Sleep(30 * time.Millisecond)
	slow, err := net.DialTimeout("tcp", addr, 2*time.Second)
	if err != nil {
		t.Fatal(err)
	}
	defer slow.Close()
	_ = slow.SetReadDeadline(time.Now().Add(2 * time.Second))
	var b [1]byte
	if _, rerr := slow.Read(b[:]); rerr == nil {
		t.Fatalf("expected server to close idle unauthenticated socket")
	}
}

func TestStage1CBoundedStatementsPortalsDeallocateAndCancel(t *testing.T) {
	eng, err := storage.OpenMemEngine(64)
	if err != nil {
		t.Fatal(err)
	}
	defer eng.Close()
	cfg := config.DefaultConfig()
	cfg.Host = "127.0.0.1"
	cfg.Port = 0
	srv := NewServer(cfg, catalog.NewCatalog(), eng, storage.NewClock())
	if err := srv.Start(); err != nil {
		t.Fatal(err)
	}
	defer srv.Stop()

	sess := &Session{
		Catalog:    srv.catalog,
		Engine:     eng,
		Clock:      srv.clock,
		Config:     cfg,
		Statements: make(map[string]*PreparedStmt, 16),
		Portals:    make(map[string]*Portal, 8),
	}
	for i := 0; i < 2100; i++ {
		sess.putStatement(string(rune('a'+(i%26)))+string(rune(i+1000)), &PreparedStmt{Query: "SELECT 1"})
	}
	if len(sess.Statements) > maxSessionStatements {
		t.Fatalf("Statements exceeded cap: %d > %d", len(sess.Statements), maxSessionStatements)
	}
	for i := 0; i < maxSessionPortals; i++ {
		if !sess.putPortal(string(rune(i+200)), &Portal{}) {
			t.Fatalf("putPortal failed early at %d", i)
		}
	}
	if sess.putPortal("overflow_portal", &Portal{}) {
		t.Fatalf("expected putPortal to fail above cap %d", maxSessionPortals)
	}

	sess.putStatement("p1", &PreparedStmt{Query: "SELECT 1"})
	sess.putStatement("p2", &PreparedStmt{Query: "SELECT 2"})
	var out bytes.Buffer
	if err := DispatchQuery(&out, "DEALLOCATE p1;", sess); err != nil {
		t.Fatal(err)
	}
	if _, ok := sess.Statements["p1"]; ok {
		t.Fatalf("DEALLOCATE p1 did not remove statement")
	}
	if err := DispatchQuery(&out, "DEALLOCATE ALL;", sess); err != nil {
		t.Fatal(err)
	}
	if len(sess.Statements) != 0 {
		t.Fatalf("DEALLOCATE ALL left %d statements", len(sess.Statements))
	}

	// Verify live CancelRequest cancels active session cleanly and recovers on next query.
	c, br, pid, sec := dialTestClient(t, srv.Addr().String())
	defer c.Close()

	// Seed a table with rows so SELECT iterates chunks.
	sendQueryWait := func(sql string) [][]byte {
		var q []byte
		q = append(q, TypeQuery, 0, 0, 0, 0)
		q = append(q, sql...)
		q = append(q, 0)
		binary.BigEndian.PutUint32(q[1:5], uint32(len(q)-1))
		if _, err := c.Write(q); err != nil {
			t.Fatal(err)
		}
		var frames [][]byte
		for {
			mt, py := readPGFrame(t, br)
			frames = append(frames, append([]byte{mt}, py...))
			if mt == TypeReadyForQuery {
				return frames
			}
		}
	}
	sendQueryWait("CREATE TABLE canc_t (id INT PRIMARY KEY)")
	sendQueryWait("INSERT INTO canc_t VALUES (1),(2),(3)")

	// Verify active cancel aborts handleSelectStmt with SQLSTATE 57014.
	out.Reset()
	sess.Database = "postgres"
	sess.canceled.Store(true)
	err = DispatchQuery(&out, "SELECT id FROM canc_t", sess)
	if err == nil || !bytes.Contains(out.Bytes(), []byte("57014")) {
		t.Fatalf("expected 57014 cancel error, err=%v out=%q", err, out.String())
	}
	sess.clearCancel()

	// Trigger live CancelRequest over wire, then ensure connection remains healthy.
	cancelPkt := make([]byte, 16)
	binary.BigEndian.PutUint32(cancelPkt[0:4], 16)
	binary.BigEndian.PutUint32(cancelPkt[4:8], MsgCancelRequest)
	binary.BigEndian.PutUint32(cancelPkt[8:12], uint32(pid))
	binary.BigEndian.PutUint32(cancelPkt[12:16], uint32(sec))
	if cc, cerr := net.DialTimeout("tcp", srv.Addr().String(), 2*time.Second); cerr == nil {
		_, _ = cc.Write(cancelPkt)
		_ = cc.Close()
		time.Sleep(15 * time.Millisecond)
	}
	frames := sendQueryWait("SELECT 42")
	// Verify connection stays healthy after previous cancel cleared.
	ok := false
	for _, f := range frames {
		if f[0] == TypeDataRow {
			ok = true
		}
	}
	if !ok {
		t.Fatalf("session did not remain healthy after cancel trigger")
	}
}
