package pgwire

import (
	"bufio"
	"bytes"
	"encoding/binary"
	"fmt"
	"io"
	"net"
	"testing"
	"time"

	"gosql/internal/catalog"
	"gosql/internal/config"
	"gosql/internal/storage"
)

func startBenchServer(b *testing.B) (*Server, string, func()) {
	b.Helper()
	engine, err := storage.OpenMemEngine(256)
	if err != nil {
		b.Fatal(err)
	}
	clock := storage.NewClock()
	cat := catalog.NewCatalog()
	cfg := config.DefaultConfig()
	cfg.Host = "127.0.0.1"
	cfg.Port = 0
	cfg.AuthMethod = config.AuthTrust

	srv := NewServer(cfg, cat, engine, clock)
	if err := srv.Start(); err != nil {
		b.Fatal(err)
	}
	time.Sleep(20 * time.Millisecond)
	cleanup := func() {
		_ = srv.Stop()
		_ = engine.Close()
	}
	return srv, srv.Addr().String(), cleanup
}

func dialPGTrust(b *testing.B, addr string) (net.Conn, *bufio.Reader) {
	b.Helper()
	conn, err := net.Dial("tcp", addr)
	if err != nil {
		b.Fatal(err)
	}
	if tc, ok := conn.(*net.TCPConn); ok {
		_ = tc.SetNoDelay(true)
	}
	var startup bytes.Buffer
	startup.Write([]byte{0, 0, 0, 0})
	var proto [4]byte
	binary.BigEndian.PutUint32(proto[:], MsgStartup)
	startup.Write(proto[:])
	startup.WriteString("user\x00postgres\x00database\x00postgres\x00\x00")
	pkt := startup.Bytes()
	binary.BigEndian.PutUint32(pkt[:4], uint32(len(pkt)))
	if _, err := conn.Write(pkt); err != nil {
		b.Fatal(err)
	}
	br := bufio.NewReaderSize(conn, 8192)
	readUntilReady(b, br)
	return conn, br
}

func readUntilReady(b *testing.B, br *bufio.Reader) {
	b.Helper()
	var hdr [5]byte
	var discard [1024]byte
	for {
		if _, err := io.ReadFull(br, hdr[:]); err != nil {
			b.Fatal(err)
		}
		l := int(binary.BigEndian.Uint32(hdr[1:5])) - 4
		for l > 0 {
			chunk := l
			if chunk > len(discard) {
				chunk = len(discard)
			}
			if _, err := io.ReadFull(br, discard[:chunk]); err != nil {
				b.Fatal(err)
			}
			l -= chunk
		}
		if hdr[0] == TypeReadyForQuery {
			return
		}
	}
}

func sendSimpleQuery(b *testing.B, conn net.Conn, br *bufio.Reader, q string) {
	var buf [256]byte
	buf[0] = TypeQuery
	total := 4 + len(q) + 1
	binary.BigEndian.PutUint32(buf[1:5], uint32(total))
	copy(buf[5:], q)
	buf[5+len(q)] = 0
	if _, err := conn.Write(buf[:6+len(q)]); err != nil {
		b.Fatal(err)
	}
	readUntilReady(b, br)
}

func BenchmarkPGWireSimplePointSelect(b *testing.B) {
	_, addr, cleanup := startBenchServer(b)
	defer cleanup()

	conn, br := dialPGTrust(b, addr)
	defer conn.Close()

	sendSimpleQuery(b, conn, br, "CREATE TABLE pgb (id INT PRIMARY KEY, name VARCHAR, val DOUBLE)")
	for i := 1; i <= 1000; i++ {
		sendSimpleQuery(b, conn, br, fmt.Sprintf("INSERT INTO pgb VALUES (%d, 'alice', %.1f)", i, float64(i)*1.5))
	}

	b.ResetTimer()
	b.ReportAllocs()
	for i := 0; i < b.N; i++ {
		sendSimpleQuery(b, conn, br, "SELECT name, val FROM pgb WHERE id = 42")
	}
}

func BenchmarkPGWireExtendedPointSelect(b *testing.B) {
	_, addr, cleanup := startBenchServer(b)
	defer cleanup()

	conn, br := dialPGTrust(b, addr)
	defer conn.Close()

	sendSimpleQuery(b, conn, br, "CREATE TABLE pgb_ext (id INT PRIMARY KEY, name VARCHAR, val DOUBLE)")
	for i := 1; i <= 1000; i++ {
		sendSimpleQuery(b, conn, br, fmt.Sprintf("INSERT INTO pgb_ext VALUES (%d, 'alice', %.1f)", i, float64(i)*1.5))
	}

	// Parse named statement "s1" once, then Sync.
	var parsePkt bytes.Buffer
	parsePkt.WriteByte(TypeParse)
	parsePkt.Write([]byte{0, 0, 0, 0})
	parsePkt.WriteString("s1\x00SELECT name, val FROM pgb_ext WHERE id = $1\x00")
	parsePkt.Write([]byte{0, 0})
	pb := parsePkt.Bytes()
	binary.BigEndian.PutUint32(pb[1:5], uint32(len(pb)-1))
	_, _ = conn.Write(pb)
	_, _ = conn.Write([]byte{TypeSync, 0, 0, 0, 4})
	readUntilReady(b, br)

	// Prebuild Bind(""+s1, param="42") + Execute("", 0) + Sync batch.
	var req bytes.Buffer
	req.WriteByte(TypeBind)
	req.Write([]byte{0, 0, 0, 0})
	req.WriteString("\x00s1\x00")
	req.Write([]byte{0, 0})       // param formats count=0
	req.Write([]byte{0, 1})       // 1 param
	req.Write([]byte{0, 0, 0, 2}) // len 2
	req.WriteString("42")
	req.Write([]byte{0, 0}) // result formats count=0
	bindBytes := req.Bytes()
	binary.BigEndian.PutUint32(bindBytes[1:5], uint32(len(bindBytes)-1))
	req.Write([]byte{TypeExecute, 0, 0, 0, 9, 0, 0, 0, 0, 0})
	req.Write([]byte{TypeSync, 0, 0, 0, 4})
	frame := req.Bytes()

	b.ResetTimer()
	b.ReportAllocs()
	for i := 0; i < b.N; i++ {
		if _, err := conn.Write(frame); err != nil {
			b.Fatal(err)
		}
		readUntilReady(b, br)
	}
}
