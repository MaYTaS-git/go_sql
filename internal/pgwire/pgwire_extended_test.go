package pgwire

import (
	"bytes"
	"crypto/md5"
	"encoding/binary"
	"encoding/hex"
	"io"
	"net"
	"strings"
	"testing"

	"gosql/internal/catalog"
	"gosql/internal/config"
	"gosql/internal/storage"
)

func setupTestPgwireServer(t *testing.T, cfgMod func(*config.Config)) (net.Conn, func()) {
	t.Helper()
	engine, err := storage.OpenEngine(t.TempDir(), 64, 1000, false)
	if err != nil {
		t.Fatalf("open engine: %v", err)
	}
	cat := catalog.NewCatalog()
	clock := storage.NewClock()
	cfg := config.DefaultConfig()
	if cfgMod != nil {
		cfgMod(cfg)
	}
	c1, c2 := net.Pipe()
	go HandleConnection(c2, cat, engine, clock, cfg)
	return c1, func() {
		_ = c1.Close()
		_ = engine.Close()
	}
}

func writeFrame(w io.Writer, msgType byte, body []byte) error {
	hdr := make([]byte, 5+len(body))
	hdr[0] = msgType
	binary.BigEndian.PutUint32(hdr[1:5], uint32(4+len(body)))
	copy(hdr[5:], body)
	_, err := w.Write(hdr)
	return err
}

func sendStartupAndWaitReady(t *testing.T, c net.Conn, user, password string) []byte {
	t.Helper()
	var body bytes.Buffer
	_ = binary.Write(&body, binary.BigEndian, int32(MsgStartup))
	body.WriteString("user\x00" + user + "\x00database\x00postgres\x00\x00")
	pkt := make([]byte, 4+body.Len())
	binary.BigEndian.PutUint32(pkt[:4], uint32(len(pkt)))
	copy(pkt[4:], body.Bytes())
	if _, err := c.Write(pkt); err != nil {
		t.Fatalf("write startup: %v", err)
	}

	var paramsSaw bytes.Buffer
	for {
		mt, l, err := ReadMessageHeader(c)
		if err != nil {
			t.Fatalf("read startup resp: %v", err)
		}
		payload := make([]byte, l-4)
		if _, err := io.ReadFull(c, payload); err != nil {
			t.Fatalf("read payload: %v", err)
		}
		if mt == TypeAuth && len(payload) >= 4 {
			code := binary.BigEndian.Uint32(payload[:4])
			if code == 5 && len(payload) >= 8 {
				sum1 := md5.Sum([]byte(password + user))
				inner := hex.EncodeToString(sum1[:])
				sum2 := md5.Sum([]byte(inner + string(payload[4:8])))
				resp := "md5" + hex.EncodeToString(sum2[:]) + "\x00"
				if err := writeFrame(c, TypePassword, []byte(resp)); err != nil {
					t.Fatalf("write md5 pass: %v", err)
				}
			}
		} else if mt == TypeParameterStatus {
			paramsSaw.Write(payload)
		} else if mt == TypeReadyForQuery {
			return paramsSaw.Bytes()
		} else if mt == TypeErrorResponse {
			t.Fatalf("startup error: %q", string(payload))
		}
	}
}

func execSimple(t *testing.T, c net.Conn, sql string) (rows [][]string, tags []string, errMsg string) {
	t.Helper()
	if err := writeFrame(c, TypeQuery, append([]byte(sql), 0)); err != nil {
		t.Fatalf("write query %q: %v", sql, err)
	}
	for {
		mt, l, err := ReadMessageHeader(c)
		if err != nil {
			t.Fatalf("read query %q resp: %v", sql, err)
		}
		p := make([]byte, l-4)
		if _, err := io.ReadFull(c, p); err != nil {
			t.Fatalf("read query payload: %v", err)
		}
		switch mt {
		case TypeDataRow:
			n := int(binary.BigEndian.Uint16(p[:2]))
			off := 2
			row := make([]string, n)
			for i := range n {
				fl := int32(binary.BigEndian.Uint32(p[off : off+4]))
				off += 4
				if fl < 0 {
					row[i] = "<NULL>"
				} else {
					row[i] = string(p[off : off+int(fl)])
					off += int(fl)
				}
			}
			rows = append(rows, row)
		case TypeCommandComplete:
			tags = append(tags, string(bytes.TrimRight(p, "\x00")))
		case TypeErrorResponse:
			errMsg = string(p)
		case TypeReadyForQuery:
			return rows, tags, errMsg
		}
	}
}

func TestExtendedQuerySavepointIndexAndCatalog(t *testing.T) {
	c, cleanup := setupTestPgwireServer(t, nil)
	defer cleanup()

	paramBytes := sendStartupAndWaitReady(t, c, "postgres", "")
	if !bytes.Contains(paramBytes, []byte("standard_conforming_strings\x00on")) {
		t.Fatalf("missing standard_conforming_strings=on in startup ParameterStatus")
	}

	_, _, errMsg := execSimple(t, c, "CREATE TABLE users (id SERIAL PRIMARY KEY, email TEXT UNIQUE NOT NULL, name TEXT DEFAULT 'anon')")
	if errMsg != "" {
		t.Fatalf("create table error: %s", errMsg)
	}
	if _, _, errMsg = execSimple(t, c, "CREATE INDEX idx_users_name ON users (name)"); errMsg != "" {
		t.Fatalf("create index error: %s", errMsg)
	}

	// Extended Query: Parse + Bind($1='a@b.c', $2='Alice') + Describe('S') + Execute + Sync
	var parseBuf bytes.Buffer
	parseBuf.WriteString("\x00INSERT INTO users (email, name) VALUES ($1, $2) RETURNING id, name\x00")
	_ = binary.Write(&parseBuf, binary.BigEndian, uint16(0))
	if err := writeFrame(c, TypeParse, parseBuf.Bytes()); err != nil {
		t.Fatal(err)
	}
	if err := writeFrame(c, TypeDescribe, []byte{'S', 0}); err != nil {
		t.Fatal(err)
	}
	var bindBuf bytes.Buffer
	bindBuf.WriteString("\x00\x00")
	_ = binary.Write(&bindBuf, binary.BigEndian, uint16(0)) // all text params
	_ = binary.Write(&bindBuf, binary.BigEndian, uint16(2))
	_ = binary.Write(&bindBuf, binary.BigEndian, int32(5))
	bindBuf.WriteString("a@b.c")
	_ = binary.Write(&bindBuf, binary.BigEndian, int32(5))
	bindBuf.WriteString("Alice")
	_ = binary.Write(&bindBuf, binary.BigEndian, uint16(0)) // text result
	if err := writeFrame(c, TypeBind, bindBuf.Bytes()); err != nil {
		t.Fatal(err)
	}
	var execBuf bytes.Buffer
	execBuf.WriteString("\x00")
	_ = binary.Write(&execBuf, binary.BigEndian, uint32(0))
	if err := writeFrame(c, TypeExecute, execBuf.Bytes()); err != nil {
		t.Fatal(err)
	}
	if err := writeFrame(c, TypeSync, nil); err != nil {
		t.Fatal(err)
	}

	sawParamDesc, sawRowDesc, sawData := false, false, false
	for {
		mt, l, err := ReadMessageHeader(c)
		if err != nil {
			t.Fatal(err)
		}
		p := make([]byte, l-4)
		_, _ = io.ReadFull(c, p)
		switch mt {
		case TypeParamDesc:
			sawParamDesc = true
		case TypeRowDescription:
			if sawData {
				t.Fatalf("unexpected RowDescription during Execute")
			}
			sawRowDesc = true
		case TypeDataRow:
			sawData = true
		case TypeErrorResponse:
			t.Fatalf("extended query error: %q", string(p))
		case TypeReadyForQuery:
			goto doneExtended
		}
	}
doneExtended:
	if !sawParamDesc || !sawRowDesc || !sawData {
		t.Fatalf("extended pipeline flags: param=%v rowDesc=%v data=%v", sawParamDesc, sawRowDesc, sawData)
	}

	// ON CONFLICT DO UPDATE + EXCLUDED
	_, tags, errMsg := execSimple(t, c, "INSERT INTO users (id, email, name) VALUES (1, 'a@b.c', 'AliceUpdated') ON CONFLICT (id) DO UPDATE SET name = EXCLUDED.name")
	if errMsg != "" || len(tags) == 0 {
		t.Fatalf("upsert failed: tags=%v err=%s", tags, errMsg)
	}

	// Verify point lookup + secondary index scan + pg_catalog
	rows, _, errMsg := execSimple(t, c, "SELECT name FROM users WHERE id = 1")
	if errMsg != "" || len(rows) != 1 || rows[0][0] != "AliceUpdated" {
		t.Fatalf("unexpected point select result: rows=%v err=%s", rows, errMsg)
	}
	rows, _, errMsg = execSimple(t, c, "SELECT email FROM users WHERE name = 'AliceUpdated'")
	if errMsg != "" || len(rows) != 1 || rows[0][0] != "a@b.c" {
		t.Fatalf("unexpected secondary index scan result: rows=%v err=%s", rows, errMsg)
	}
	rows, _, errMsg = execSimple(t, c, "SELECT typname FROM pg_catalog.pg_type WHERE oid = 25")
	if errMsg != "" || len(rows) != 1 || rows[0][0] != "text" {
		t.Fatalf("unexpected pg_type result: rows=%v err=%s", rows, errMsg)
	}

	// SAVEPOINT recovery after duplicate key error
	execSimple(t, c, "BEGIN")
	execSimple(t, c, "SAVEPOINT sp1")
	_, _, dupErr := execSimple(t, c, "INSERT INTO users (id, email, name) VALUES (1, 'dup@x.y', 'Dup')")
	if !strings.Contains(dupErr, "23505") {
		t.Fatalf("expected SQLSTATE 23505 on duplicate key, got %q", dupErr)
	}
	if _, _, abortErr := execSimple(t, c, "SELECT 1"); !strings.Contains(abortErr, "25P02") {
		t.Fatalf("expected 25P02 inside aborted txn, got %q", abortErr)
	}
	if _, _, rbErr := execSimple(t, c, "ROLLBACK TO SAVEPOINT sp1"); rbErr != "" {
		t.Fatalf("rollback to savepoint failed: %s", rbErr)
	}
	if _, _, selErr := execSimple(t, c, "SELECT version()"); selErr != "" {
		t.Fatalf("post-savepoint query failed: %s", selErr)
	}
	execSimple(t, c, "COMMIT")
}

func TestPgwireMD5Authentication(t *testing.T) {
	c, cleanup := setupTestPgwireServer(t, func(cfg *config.Config) {
		cfg.AuthMethod = config.AuthMD5
		cfg.Superuser = "admin"
		cfg.SuperuserPassword = "secret"
	})
	defer cleanup()

	sendStartupAndWaitReady(t, c, "admin", "secret")
	rows, _, errMsg := execSimple(t, c, "SHOW standard_conforming_strings")
	if errMsg != "" || len(rows) != 1 || rows[0][0] != "on" {
		t.Fatalf("unexpected SHOW result: rows=%v err=%s", rows, errMsg)
	}
}
