package cli

import (
	"bufio"
	"bytes"
	"encoding/binary"
	"fmt"
	"io"
	"net"
	"strconv"
	"strings"
	"time"
)

// QueryResult encapsulates tabular data returned from a query.
type QueryResult struct {
	Columns  []string
	Rows     [][]string
	Tag      string
	Duration time.Duration
	Error    error
}

// Client connects to GoSQL over PostgreSQL wire protocol v3.
type Client struct {
	conn    net.Conn
	reader  *bufio.Reader
	writer  *bufio.Writer
	recvBuf []byte
}

// Connect establishes a connection to GoSQL server.
func Connect(host string, port int, user, database, password string) (*Client, error) {
	addr := net.JoinHostPort(host, strconv.Itoa(port))
	conn, err := net.DialTimeout("tcp", addr, 3*time.Second)
	if err != nil {
		return nil, fmt.Errorf("could not connect to GoSQL server at %s: %w", addr, err)
	}
	if tc, ok := conn.(*net.TCPConn); ok {
		_ = tc.SetNoDelay(true)
	}

	c := &Client{
		conn:    conn,
		reader:  bufio.NewReaderSize(conn, 64*1024),
		writer:  bufio.NewWriterSize(conn, 64*1024),
		recvBuf: make([]byte, 0, 4096),
	}

	if err := c.handshake(user, database, password); err != nil {
		_ = conn.Close()
		return nil, err
	}

	return c, nil
}

func (c *Client) handshake(user, database, password string) error {
	// 1. Send Startup Message
	var buf bytes.Buffer
	buf.WriteString("user\x00")
	buf.WriteString(user + "\x00")
	buf.WriteString("database\x00")
	buf.WriteString(database + "\x00")
	buf.WriteString("client_encoding\x00UTF8\x00\x00")

	payload := buf.Bytes()
	msgLen := uint32(8 + len(payload))

	var header [8]byte
	binary.BigEndian.PutUint32(header[0:4], msgLen)
	binary.BigEndian.PutUint32(header[4:8], 196608) // Protocol 3.0 (0x00030000)

	if _, err := c.writer.Write(header[:]); err != nil {
		return err
	}
	if _, err := c.writer.Write(payload); err != nil {
		return err
	}
	if err := c.writer.Flush(); err != nil {
		return err
	}

	// 2. Read Server Response
	for {
		msgType, err := c.reader.ReadByte()
		if err != nil {
			return err
		}

		var lenBuf [4]byte
		if _, err := io.ReadFull(c.reader, lenBuf[:]); err != nil {
			return err
		}
		length := binary.BigEndian.Uint32(lenBuf[:])
		body := make([]byte, length-4)
		if _, err := io.ReadFull(c.reader, body); err != nil {
			return err
		}

		switch msgType {
		case 'R': // Auth request
			authType := binary.BigEndian.Uint32(body[:4])
			if authType == 0 {
				// Auth OK
			} else if authType == 3 {
				// Cleartext password
				_ = c.sendPassword(password)
			}
		case 'E': // Error
			return fmt.Errorf("server error: %s", extractErrorMessage(body))
		case 'Z': // ReadyForQuery
			return nil
		}
	}
}

func (c *Client) sendPassword(pass string) error {
	c.writer.WriteByte('p')
	var lenBuf [4]byte
	binary.BigEndian.PutUint32(lenBuf[:], uint32(4+len(pass)+1))
	c.writer.Write(lenBuf[:])
	c.writer.WriteString(pass + "\x00")
	return c.writer.Flush()
}

// ExecuteQuery runs a SQL query and returns formatted tabular results.
func (c *Client) ExecuteQuery(query string) *QueryResult {
	start := time.Now()
	res := &QueryResult{}

	// Write Query ('Q') frame
	c.writer.WriteByte('Q')
	var lenBuf [4]byte
	binary.BigEndian.PutUint32(lenBuf[:], uint32(4+len(query)+1))
	c.writer.Write(lenBuf[:])
	c.writer.WriteString(query)
	c.writer.WriteByte(0)
	if err := c.writer.Flush(); err != nil {
		res.Error = err
		return res
	}

	// Read Result Frames
	for {
		msgType, err := c.reader.ReadByte()
		if err != nil {
			res.Error = err
			return res
		}

		var lBuf [4]byte
		if _, err := io.ReadFull(c.reader, lBuf[:]); err != nil {
			res.Error = err
			return res
		}
		need := int(binary.BigEndian.Uint32(lBuf[:])) - 4
		if cap(c.recvBuf) < need {
			c.recvBuf = make([]byte, need)
		} else {
			c.recvBuf = c.recvBuf[:need]
		}
		body := c.recvBuf
		if _, err := io.ReadFull(c.reader, body); err != nil {
			res.Error = err
			return res
		}

		switch msgType {
		case 'T': // RowDescription
			numCols := int(binary.BigEndian.Uint16(body[:2]))
			pos := 2
			res.Columns = make([]string, numCols)
			for i := 0; i < numCols; i++ {
				nullIdx := bytes.IndexByte(body[pos:], 0)
				if nullIdx >= 0 {
					res.Columns[i] = string(body[pos : pos+nullIdx])
					pos += nullIdx + 1 + 18 // col name + 18 bytes field attrs
				}
			}

		case 'D': // DataRow
			numCols := int(binary.BigEndian.Uint16(body[:2]))
			pos := 2
			row := make([]string, numCols)
			for i := 0; i < numCols; i++ {
				colLen := int(int32(binary.BigEndian.Uint32(body[pos : pos+4])))
				pos += 4
				if colLen == -1 {
					row[i] = "NULL"
				} else {
					row[i] = string(body[pos : pos+colLen])
					pos += colLen
				}
			}
			res.Rows = append(res.Rows, row)

		case 'C': // CommandComplete
			nullIdx := bytes.IndexByte(body, 0)
			if nullIdx >= 0 {
				res.Tag = string(body[:nullIdx])
			} else {
				res.Tag = string(body)
			}

		case 'E': // ErrorResponse
			res.Error = fmt.Errorf("%s", extractErrorMessage(body))

		case 'I': // EmptyQuery
			res.Tag = "EMPTY"

		case 'Z': // ReadyForQuery
			res.Duration = time.Since(start)
			return res
		}
	}
}

func extractErrorMessage(body []byte) string {
	var msgs []string
	pos := 0
	for pos < len(body) {
		field := body[pos]
		pos++
		if field == 0 {
			break
		}
		nullIdx := bytes.IndexByte(body[pos:], 0)
		if nullIdx >= 0 {
			val := string(body[pos : pos+nullIdx])
			pos += nullIdx + 1
			switch field {
			case 'M':
				msgs = append(msgs, val)
			case 'H':
				msgs = append(msgs, "Hint: "+val)
			case 'D':
				msgs = append(msgs, "Detail: "+val)
			}
		}
	}
	if len(msgs) == 0 {
		return "unknown error"
	}
	return strings.Join(msgs, "\n")
}

// Close disconnects the client.
func (c *Client) Close() error {
	if c.conn != nil {
		c.writer.WriteByte('X')
		var lenBuf [4]byte
		binary.BigEndian.PutUint32(lenBuf[:], 4)
		c.writer.Write(lenBuf[:])
		_ = c.writer.Flush()
		return c.conn.Close()
	}
	return nil
}
