package pgwire

import (
	"bufio"
	"bytes"
	"encoding/binary"
	"fmt"
	"io"
	"net"

	"gosql/internal/catalog"
	"gosql/internal/config"
	"gosql/internal/storage"
	"gosql/internal/telemetry"
	"gosql/pkg/logger"
)

// Session encapsulates connection context and transaction state.
type Session struct {
	User      string
	Database  string
	InTxn     bool
	ActiveTxn *storage.Txn
	Catalog   *catalog.Catalog
	Engine    *storage.Engine
	Clock     *storage.Clock
	Config    *config.Config
}

// GetOrStartTxn returns the active transaction or creates an implicit transaction.
func (s *Session) GetOrStartTxn(readOnly bool) (*storage.Txn, bool) {
	if s.InTxn && s.ActiveTxn != nil {
		return s.ActiveTxn, false
	}
	return storage.NewTxn(s.Engine, s.Clock, readOnly), true
}

// HandleConnection executes the PostgreSQL connection handshake and request loop.
func HandleConnection(conn net.Conn, cat *catalog.Catalog, engine *storage.Engine, clock *storage.Clock, cfg *config.Config) {
	telemetry.ActiveSessions.Add(1)
	defer func() {
		telemetry.ActiveSessions.Add(-1)
		_ = conn.Close()
	}()

	reader := bufio.NewReader(conn)
	writer := bufio.NewWriter(conn)
	flushWriter := struct {
		io.Writer
		flush func() error
	}{
		Writer: writer,
		flush:  writer.Flush,
	}

	// 1. Read Startup Message
	protoVer, params, err := ReadStartupMessage(reader)
	if err != nil {
		return
	}

	// Handle SSL Request
	if protoVer == MsgSSLRequest {
		_, _ = conn.Write([]byte{'N'}) // No SSL for now
		protoVer, params, err = ReadStartupMessage(reader)
		if err != nil {
			return
		}
	}

	user := params["user"]
	if user == "" {
		user = "postgres"
	}
	dbName := params["database"]
	if dbName == "" {
		dbName = "postgres"
	}

	session := &Session{
		User:     user,
		Database: dbName,
		Catalog:  cat,
		Engine:   engine,
		Clock:    clock,
		Config:   cfg,
	}

	// 2. Authentication
	if err := Authenticate(reader, flushWriter, user, cfg); err != nil {
		_ = flushWriter.flush()
		logger.Warn("Failed authentication attempt for user %q from %s", user, conn.RemoteAddr())
		return
	}

	logger.Debug("Client connected: user=%s, db=%s, addr=%s", user, dbName, conn.RemoteAddr())

	// 3. Post-Auth Parameters & ReadyForQuery
	_ = WriteParameterStatus(flushWriter, "server_version", "16.0")
	_ = WriteParameterStatus(flushWriter, "server_encoding", "UTF8")
	_ = WriteParameterStatus(flushWriter, "client_encoding", "UTF8")
	_ = WriteParameterStatus(flushWriter, "DateStyle", "ISO, MDY")
	_ = WriteParameterStatus(flushWriter, "integer_datetimes", "on")
	_ = WriteBackendKeyData(flushWriter, 1001, 12345)
	_ = WriteReadyForQuery(flushWriter, TxStatusIdle)
	_ = flushWriter.flush()

	// 4. Message Dispatch Loop
	for {
		msgType, length, err := ReadMessageHeader(reader)
		if err != nil {
			break
		}

		payload := make([]byte, length-4)
		if _, err := io.ReadFull(reader, payload); err != nil {
			break
		}

		switch msgType {
		case TypeQuery:
			queryStr := string(bytes.TrimRight(payload, "\x00"))
			telemetry.TotalQueries.Add(1)
			_ = DispatchQuery(flushWriter, queryStr, session)
			status := byte(TxStatusIdle)
			if session.InTxn {
				status = byte(TxStatusInTxn)
			}
			_ = WriteReadyForQuery(flushWriter, status)
			_ = flushWriter.flush()

		case TypeParse:
			_ = WriteParseComplete(flushWriter)
			_ = flushWriter.flush()

		case TypeBind:
			_ = WriteBindComplete(flushWriter)
			_ = flushWriter.flush()

		case TypeExecute:
			_ = WriteCommandComplete(flushWriter, "SELECT 0")
			_ = flushWriter.flush()

		case TypeSync:
			status := byte(TxStatusIdle)
			if session.InTxn {
				status = byte(TxStatusInTxn)
			}
			_ = WriteReadyForQuery(flushWriter, status)
			_ = flushWriter.flush()

		case TypeTerminate:
			logger.Debug("Client disconnected: %s", conn.RemoteAddr())
			return

		default:
			_ = WriteErrorResponse(flushWriter, "ERROR", "0A000", fmt.Sprintf("unsupported message type: %c", msgType))
			_ = WriteReadyForQuery(flushWriter, TxStatusIdle)
			_ = flushWriter.flush()
		}
	}
}

// WriteParseComplete writes ParseComplete ('1').
func WriteParseComplete(w io.Writer) error {
	var buf [5]byte
	buf[0] = TypeParseComplete
	return writeFixedFrame(w, buf[:])
}

// WriteBindComplete writes BindComplete ('2').
func WriteBindComplete(w io.Writer) error {
	var buf [5]byte
	buf[0] = TypeBindComplete
	return writeFixedFrame(w, buf[:])
}

func writeFixedFrame(w io.Writer, buf []byte) error {
	var lenB [4]byte
	binary.BigEndian.PutUint32(lenB[:], 4)
	copy(buf[1:5], lenB[:])
	_, err := w.Write(buf)
	return err
}
