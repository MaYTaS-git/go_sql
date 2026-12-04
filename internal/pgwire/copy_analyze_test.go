package pgwire

import (
	"bufio"
	"bytes"
	"encoding/binary"
	"io"
	"net"
	"path/filepath"
	"strings"
	"testing"

	"gosql/internal/catalog"
	"gosql/internal/config"
	"gosql/internal/storage"
)

func buildWireMsg(msgType byte, payload []byte) []byte {
	buf := make([]byte, 5+len(payload))
	buf[0] = msgType
	binary.BigEndian.PutUint32(buf[1:5], uint32(4+len(payload)))
	copy(buf[5:], payload)
	return buf
}

func TestCopyFromStdinAndAnalyze(t *testing.T) {
	eng, err := storage.OpenMemEngine(64)
	if err != nil {
		t.Fatal(err)
	}
	defer eng.Close()
	clock := storage.NewClock()
	cat := catalog.NewCatalog()
	cfg := config.DefaultConfig()
	cfg.AuthMethod = config.AuthTrust

	tbl := &catalog.Table{
		Name: "copy_items",
		Columns: []catalog.Column{
			{ID: 1, Name: "id", Type: catalog.TypeInt64, IsPrimaryKey: true},
			{ID: 2, Name: "name", Type: catalog.TypeString},
			{ID: 3, Name: "qty", Type: catalog.TypeInt64, Nullable: true},
		},
		PrimaryKey: []uint32{1},
	}
	if err := cat.CreateTable("postgres", tbl); err != nil {
		t.Fatal(err)
	}

	// Build buffered COPY stream: CSV data + CopyDone
	var inStream bytes.Buffer
	inStream.Write(buildWireMsg(TypeCopyData, []byte("1,apple,10\n2,banana,20\n")))
	inStream.Write(buildWireMsg(TypeCopyData, []byte("3,cherry,\\N\n")))
	inStream.Write(buildWireMsg(TypeCopyDone, nil))

	var out bytes.Buffer
	session := &Session{
		User:       "postgres",
		Database:   "postgres",
		Catalog:    cat,
		Engine:     eng,
		Clock:      clock,
		Config:     cfg,
		Statements: make(map[string]*PreparedStmt, 8),
		Portals:    make(map[string]*Portal, 4),
		Reader:     bufio.NewReader(&inStream),
		FlushFn:    func() error { return nil },
	}

	if err := DispatchQuery(&out, "COPY copy_items FROM STDIN WITH (FORMAT csv)", session); err != nil {
		t.Fatalf("COPY failed: %v", err)
	}
	if !bytes.Contains(out.Bytes(), []byte("COPY 3\x00")) {
		t.Fatalf("expected COPY 3 complete tag, got %q", out.String())
	}

	out.Reset()
	if err := DispatchQuery(&out, "ANALYZE copy_items", session); err != nil {
		t.Fatalf("ANALYZE failed: %v", err)
	}
	if !bytes.Contains(out.Bytes(), []byte("ANALYZE\x00")) {
		t.Fatalf("expected ANALYZE tag, got %q", out.String())
	}

	out.Reset()
	if err := DispatchQuery(&out, "SELECT COUNT(*) FROM copy_items", session); err != nil {
		t.Fatalf("SELECT COUNT(*) failed: %v", err)
	}
	if !bytes.Contains(out.Bytes(), []byte("SELECT 1\x00")) {
		t.Fatalf("expected SELECT 1, got %q", out.String())
	}

	// Test precompiled PreparedStmt fast path metadata caching across Execute + Describe
	out.Reset()
	var parsePayload bytes.Buffer
	parsePayload.WriteString("q_pt\x00SELECT name FROM copy_items WHERE id = $1\x00\x00\x00")
	handleParse(&out, parsePayload.Bytes(), session)
	stmt := session.Statements["q_pt"]
	if stmt == nil || !stmt.FastEligible || len(stmt.FastRowDesc) == 0 {
		t.Fatalf("expected precompiled FastEligible prepared stmt with cached FastRowDesc")
	}
	out.Reset()
	handleDescribe(&out, []byte("Sq_pt\x00"), session)
	if !bytes.Contains(out.Bytes(), []byte("name\x00")) {
		t.Fatalf("expected cached RowDescription from Describe, got %q", out.String())
	}
}

func TestReadMessageBufferedZeroCopy(t *testing.T) {
	payload := []byte("SELECT 1\x00")
	frame := buildWireMsg(TypeQuery, payload)
	r := bufio.NewReaderSize(bytes.NewReader(frame), 4096)
	var scratch []byte
	mt, body, err := ReadMessageBuffered(r, &scratch)
	if err != nil && err != io.EOF {
		t.Fatal(err)
	}
	if mt != TypeQuery || !bytes.Equal(body, payload) {
		t.Fatalf("got type=%c body=%q", mt, body)
	}
}

func TestUnixSocketListener(t *testing.T) {
	sockPath := filepath.Join(t.TempDir(), "gosql.sock")
	eng, err := storage.OpenMemEngine(32)
	if err != nil {
		t.Fatal(err)
	}
	defer eng.Close()
	cfg := config.DefaultConfig()
	cfg.Host = "unix://" + sockPath
	srv := NewServer(cfg, catalog.NewCatalog(), eng, storage.NewClock())
	if err := srv.Start(); err != nil {
		if strings.Contains(err.Error(), "socket") || strings.Contains(err.Error(), "address family") {
			t.Skipf("unix domain sockets unsupported in this sandbox: %v", err)
		}
		t.Fatal(err)
	}
	defer srv.Stop()

	c, err := net.Dial("unix", sockPath)
	if err != nil {
		t.Fatal(err)
	}
	_ = c.Close()
}
