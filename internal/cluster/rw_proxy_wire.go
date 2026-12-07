package cluster

import (
	"bufio"
	"bytes"
	"encoding/binary"
	"io"
	"net"
	"time"
)

type proxyBackend struct {
	addr   string
	idx    int
	conn   net.Conn
	br     *bufio.Reader
	failed bool
}

func readClientStartup(conn net.Conn, br *bufio.Reader) ([]byte, bool) {
	for {
		var hdr [8]byte
		if _, err := io.ReadFull(br, hdr[:]); err != nil {
			return nil, false
		}
		total := int(binary.BigEndian.Uint32(hdr[0:4]))
		code := int(binary.BigEndian.Uint32(hdr[4:8]))
		if code == 80877103 { // SSLRequest
			if _, err := conn.Write([]byte{'N'}); err != nil {
				return nil, false
			}
			continue
		}
		if total < 8 || total > 64*1024 {
			return nil, false
		}
		pkt := make([]byte, total)
		copy(pkt[:8], hdr[:])
		if total > 8 {
			if _, err := io.ReadFull(br, pkt[8:]); err != nil {
				return nil, false
			}
		}
		return pkt, true
	}
}

func dialPGBackend(addr string, idx int, startupRaw []byte, relayClient net.Conn) (*proxyBackend, error) {
	conn, err := net.DialTimeout("tcp", addr, 2*time.Second)
	if err != nil {
		return nil, err
	}
	if _, err := conn.Write(startupRaw); err != nil {
		_ = conn.Close()
		return nil, err
	}
	br := bufio.NewReaderSize(conn, 64*1024)
	for {
		pkt, mtype, _, err := readPGPacket(br)
		if err != nil {
			_ = conn.Close()
			return nil, err
		}
		if relayClient != nil {
			if _, werr := relayClient.Write(pkt); werr != nil {
				_ = conn.Close()
				return nil, werr
			}
		}
		if mtype == 'Z' {
			return &proxyBackend{addr: addr, idx: idx, conn: conn, br: br}, nil
		}
		if mtype == 'E' {
			_ = conn.Close()
			return nil, io.EOF
		}
	}
}

func (b *proxyBackend) execUntilReady(req []byte) ([]byte, byte, error) {
	return b.execUntilReadyStream(req, nil, nil)
}

func (b *proxyBackend) execUntilReadyStream(req []byte, client io.Writer, clientBR *bufio.Reader) ([]byte, byte, error) {
	if _, err := b.conn.Write(req); err != nil {
		b.failed = true
		return nil, 'E', err
	}
	var out bytes.Buffer
	for {
		pkt, mtype, pay, err := readPGPacket(b.br)
		if err != nil {
			b.failed = true
			return nil, 'E', err
		}
		out.Write(pkt)
		if mtype == 'G' && client != nil && clientBR != nil {
			if !writeAll(client, out.Bytes()) {
				b.failed = true
				return nil, 'E', io.ErrClosedPipe
			}
			out.Reset()
			for {
				cpkt, cmtype, _, cerr := readPGPacket(clientBR)
				if cerr != nil {
					b.failed = true
					return nil, 'E', cerr
				}
				if _, werr := b.conn.Write(cpkt); werr != nil {
					b.failed = true
					return nil, 'E', werr
				}
				if cmtype == 'c' || cmtype == 'f' {
					break
				}
			}
			continue
		}
		if mtype == 'Z' {
			status := byte('I')
			if len(pay) > 0 {
				status = pay[0]
			}
			return out.Bytes(), status, nil
		}
	}
}

func (b *proxyBackend) close() {
	if b != nil && b.conn != nil {
		_ = b.conn.Close()
	}
}

func isReplicaSchemaLagError(frames []byte) bool {
	return len(frames) > 0 && frames[0] == 'E' && (bytes.Contains(frames, []byte("42P01")) || bytes.Contains(frames, []byte("42703")))
}

func readPGPacket(br *bufio.Reader) ([]byte, byte, []byte, error) {
	var hdr [5]byte
	if _, err := io.ReadFull(br, hdr[:]); err != nil {
		return nil, 0, nil, err
	}
	total := int(binary.BigEndian.Uint32(hdr[1:5]))
	if total < 4 || total > 64*1024*1024 {
		return nil, 0, nil, io.ErrUnexpectedEOF
	}
	pkt := make([]byte, 1+total)
	copy(pkt[:5], hdr[:])
	if total > 4 {
		if _, err := io.ReadFull(br, pkt[5:]); err != nil {
			return nil, 0, nil, err
		}
	}
	return pkt, hdr[0], pkt[5:], nil
}

func writeAll(w io.Writer, data []byte) bool {
	_, err := w.Write(data)
	return err == nil
}

func readTwoCStrings(b []byte) (string, string, bool) {
	i := bytes.IndexByte(b, 0)
	if i < 0 {
		return "", "", false
	}
	s1 := string(b[:i])
	rest := b[i+1:]
	j := bytes.IndexByte(rest, 0)
	if j < 0 {
		return s1, "", false
	}
	return s1, string(rest[:j]), true
}
