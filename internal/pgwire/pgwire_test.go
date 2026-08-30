package pgwire

import (
	"bytes"
	"encoding/binary"
	"io"
	"net"
	"os"
	"testing"
	"time"

	"gosql/internal/catalog"
	"gosql/internal/config"
	"gosql/internal/storage"
)

func TestPgwireHandshakeAndQuery(t *testing.T) {
	tmpDir, err := os.MkdirTemp("", "gosql_pgwire_*")
	if err != nil {
		t.Fatalf("failed to create temp dir: %v", err)
	}
	defer os.RemoveAll(tmpDir)

	engine, err := storage.OpenEngine(tmpDir, 64, 100, true)
	if err != nil {
		t.Fatalf("OpenEngine failed: %v", err)
	}
	defer engine.Close()

	clock := storage.NewClock()
	cat := catalog.NewCatalog()

	cfg := config.DefaultConfig()
	cfg.Host = "127.0.0.1"
	cfg.Port = 0 // random port
	cfg.AuthMethod = config.AuthTrust

	server := NewServer(cfg, cat, engine, clock)
	if err := server.Start(); err != nil {
		t.Fatalf("server start failed: %v", err)
	}
	defer server.Stop()

	// Wait for listener to be active
	time.Sleep(50 * time.Millisecond)
	addr := server.Addr().String()

	conn, err := net.Dial("tcp", addr)
	if err != nil {
		t.Fatalf("dial server failed: %v", err)
	}
	defer conn.Close()

	// 1. Send StartupMessage
	var startupBuf bytes.Buffer
	startupBuf.Write([]byte{0, 0, 0, 0}) // placeholder for len
	var proto [4]byte
	binary.BigEndian.PutUint32(proto[:], MsgStartup)
	startupBuf.Write(proto[:])
	startupBuf.WriteString("user\x00postgres\x00database\x00postgres\x00\x00")
	data := startupBuf.Bytes()
	binary.BigEndian.PutUint32(data[0:4], uint32(len(data)))

	if _, err := conn.Write(data); err != nil {
		t.Fatalf("failed to write startup: %v", err)
	}

	// 2. Read Auth response and ReadyForQuery
	for {
		msgType, length, err := ReadMessageHeader(conn)
		if err != nil {
			t.Fatalf("failed to read response header: %v", err)
		}
		payload := make([]byte, length-4)
		if _, err := io.ReadFull(conn, payload); err != nil {
			t.Fatalf("failed to read payload: %v", err)
		}
		if msgType == TypeReadyForQuery {
			break
		}
	}

	// 3. Send CREATE TABLE query
	sendQuery(t, conn, "CREATE TABLE items (id INT PRIMARY KEY, title TEXT, price REAL);")
	expectReadyForQuery(t, conn)

	// 4. Send INSERT query
	sendQuery(t, conn, "INSERT INTO items VALUES (1, 'Book', 15.50), (2, 'Laptop', 999.00);")
	expectReadyForQuery(t, conn)

	// 5. Send SELECT query
	sendQuery(t, conn, "SELECT title, price FROM items WHERE price > 50.0;")
	hasDataRow := false
	for {
		msgType, length, err := ReadMessageHeader(conn)
		if err != nil {
			t.Fatalf("failed reading select response: %v", err)
		}
		payload := make([]byte, length-4)
		if _, err := io.ReadFull(conn, payload); err != nil {
			t.Fatalf("failed reading payload: %v", err)
		}
		if msgType == TypeDataRow {
			hasDataRow = true
		}
		if msgType == TypeReadyForQuery {
			break
		}
	}

	if !hasDataRow {
		t.Fatalf("expected DataRow in SELECT response")
	}
}

func sendQuery(t *testing.T, conn net.Conn, sql string) {
	t.Helper()
	var buf bytes.Buffer
	buf.WriteByte(TypeQuery)
	var lenB [4]byte
	binary.BigEndian.PutUint32(lenB[:], uint32(4+len(sql)+1))
	buf.Write(lenB[:])
	buf.WriteString(sql)
	buf.WriteByte(0)

	if _, err := conn.Write(buf.Bytes()); err != nil {
		t.Fatalf("sendQuery(%q) failed: %v", sql, err)
	}
}

func expectReadyForQuery(t *testing.T, conn net.Conn) {
	t.Helper()
	for {
		msgType, length, err := ReadMessageHeader(conn)
		if err != nil {
			t.Fatalf("expectReadyForQuery failed reading header: %v", err)
		}
		payload := make([]byte, length-4)
		if _, err := io.ReadFull(conn, payload); err != nil {
			t.Fatalf("expectReadyForQuery failed reading payload: %v", err)
		}
		if msgType == TypeReadyForQuery {
			return
		}
	}
}
