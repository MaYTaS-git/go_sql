package pgwire

import (
	"bufio"
	"bytes"
	"context"
	"crypto/rand"
	"crypto/tls"
	"encoding/binary"
	"fmt"
	"io"
	"net"
	"strconv"

	"gosql/internal/catalog"
	"gosql/internal/config"
	"gosql/internal/sql/executor"
	"gosql/internal/sql/parser"
	"gosql/internal/storage"
	"gosql/internal/telemetry"
	"gosql/pkg/logger"
)

// PreparedStmt stores a parsed SQL statement and its parameter/result metadata.
type PreparedStmt struct {
	Name       string
	Query      string
	AST        parser.Statement
	ParamOIDs  []uint32
	ResultCols []catalog.Column
}

// Portal stores a bound PreparedStmt ready for Execute streaming.
type Portal struct {
	Name          string
	Stmt          *PreparedStmt
	BoundAST      parser.Statement
	Params        []any
	ResultFormats []int16
	ActivePlan    executor.Executor
	PendingChunk  *executor.BatchChunk
	PendingRow    int
	ActiveTxn     *storage.Txn
	IsImplicitTxn bool
	Schema        []catalog.Column
	RowsSent      int
}

// Session encapsulates connection context, prepared statements, portals, and transaction state.
type Session struct {
	PID        int32
	Secret     int32
	User       string
	Database   string
	InTxn      bool
	InError    bool
	InPipeErr  bool
	ActiveTxn  *storage.Txn
	Catalog    *catalog.Catalog
	Engine     *storage.Engine
	Clock      *storage.Clock
	Config     *config.Config
	Statements map[string]*PreparedStmt
	Portals    map[string]*Portal
	RowScratch []byte
	RowBuf     []any
	Ctx        context.Context
	Cancel     context.CancelFunc
}

// GetOrStartTxn returns the active transaction or creates an implicit transaction.
func (s *Session) GetOrStartTxn(readOnly bool) (*storage.Txn, bool) {
	if s.InTxn && s.ActiveTxn != nil {
		return s.ActiveTxn, false
	}
	return storage.NewTxn(s.Engine, s.Clock, readOnly), true
}

func (s *Session) txStatusByte() byte {
	if s.InError {
		return TxStatusError
	}
	if s.InTxn {
		return TxStatusInTxn
	}
	return TxStatusIdle
}

func (s *Session) closeAllPortals() {
	for k, p := range s.Portals {
		if p.ActivePlan != nil {
			_ = p.ActivePlan.Close()
		}
		if p.IsImplicitTxn && p.ActiveTxn != nil {
			_ = p.ActiveTxn.Rollback()
		}
		delete(s.Portals, k)
	}
}

// HandleConnection executes the PostgreSQL connection handshake and request loop.
func HandleConnection(conn net.Conn, cat *catalog.Catalog, engine *storage.Engine, clock *storage.Clock, cfg *config.Config) {
	runConnection(conn, cat, engine, clock, cfg, nil)
}

func handleConnectionWithServer(conn net.Conn, srv *Server) {
	runConnection(conn, srv.catalog, srv.engine, srv.clock, srv.cfg, srv)
}

type flushableWriter struct {
	io.Writer
	flushFn func() error
}

func (f flushableWriter) Flush() error {
	if f.flushFn != nil {
		return f.flushFn()
	}
	return nil
}

func runConnection(conn net.Conn, cat *catalog.Catalog, engine *storage.Engine, clock *storage.Clock, cfg *config.Config, srv *Server) {
	telemetry.ActiveSessions.Add(1)
	defer func() {
		telemetry.ActiveSessions.Add(-1)
		_ = conn.Close()
	}()

	reader := bufio.NewReaderSize(conn, 64*1024)
	writer := bufio.NewWriterSize(conn, 64*1024)
	fw := flushableWriter{Writer: writer, flushFn: writer.Flush}

	protoVer, params, err := ReadStartupMessage(reader)
	if err != nil {
		return
	}

	if protoVer == MsgSSLRequest {
		if srv != nil && srv.tlsCfg != nil {
			_, _ = conn.Write([]byte{'S'})
			tlsConn := tls.Server(conn, srv.tlsCfg)
			if err := tlsConn.Handshake(); err != nil {
				return
			}
			conn = tlsConn
			reader = bufio.NewReaderSize(conn, 64*1024)
			writer = bufio.NewWriterSize(conn, 64*1024)
			fw = flushableWriter{Writer: writer, flushFn: writer.Flush}
		} else {
			_, _ = conn.Write([]byte{'N'})
		}
		protoVer, params, err = ReadStartupMessage(reader)
		if err != nil {
			return
		}
	}

	if protoVer == MsgCancelRequest {
		if srv != nil {
			pid, _ := strconv.Atoi(params["_pid"])
			sec, _ := strconv.Atoi(params["_secret"])
			srv.triggerCancel(int32(pid), int32(sec))
		}
		return
	}

	user := params["user"]
	if user == "" {
		user = "postgres"
	}
	dbName := params["database"]
	if dbName == "" {
		dbName = "postgres"
	}

	var pid int32 = 1001
	if srv != nil {
		pid = srv.nextPID.Add(1)
	}
	var secBytes [4]byte
	_, _ = rand.Read(secBytes[:])
	secret := int32(binary.BigEndian.Uint32(secBytes[:]))
	ctx, cancel := context.WithCancel(context.Background())
	if srv != nil {
		srv.registerSessionCancel(pid, secret, cancel)
		defer srv.unregisterSessionCancel(pid)
	}
	defer cancel()

	session := &Session{
		PID:        pid,
		Secret:     secret,
		User:       user,
		Database:   dbName,
		Catalog:    cat,
		Engine:     engine,
		Clock:      clock,
		Config:     cfg,
		Statements: make(map[string]*PreparedStmt, 16),
		Portals:    make(map[string]*Portal, 8),
		RowScratch: make([]byte, 0, 1024),
		Ctx:        ctx,
		Cancel:     cancel,
	}
	defer session.closeAllPortals()

	if err := Authenticate(reader, fw, user, cfg); err != nil {
		_ = fw.Flush()
		logger.Warn("Failed authentication attempt for user %q from %s", user, conn.RemoteAddr())
		return
	}

	_ = WriteParameterStatus(fw, "server_version", "16.0")
	_ = WriteParameterStatus(fw, "server_encoding", "UTF8")
	_ = WriteParameterStatus(fw, "client_encoding", "UTF8")
	_ = WriteParameterStatus(fw, "standard_conforming_strings", "on")
	_ = WriteParameterStatus(fw, "DateStyle", "ISO, MDY")
	_ = WriteParameterStatus(fw, "integer_datetimes", "on")
	_ = WriteParameterStatus(fw, "TimeZone", "UTC")
	_ = WriteParameterStatus(fw, "IntervalStyle", "postgres")
	_ = WriteBackendKeyData(fw, pid, secret)
	_ = WriteReadyForQuery(fw, TxStatusIdle)
	_ = fw.Flush()

	msgBuf := make([]byte, 0, 4096)
	for {
		msgType, length, err := ReadMessageHeader(reader)
		if err != nil {
			break
		}
		need := int(length - 4)
		if cap(msgBuf) < need {
			msgBuf = make([]byte, need)
		} else {
			msgBuf = msgBuf[:need]
		}
		if _, err := io.ReadFull(reader, msgBuf); err != nil {
			break
		}

		if msgType == TypeTerminate {
			return
		}
		if msgType == TypeSync {
			session.InPipeErr = false
			_ = WriteReadyForQuery(fw, session.txStatusByte())
			_ = fw.Flush()
			continue
		}
		if msgType == TypeFlush {
			_ = fw.Flush()
			continue
		}
		if session.InPipeErr {
			continue
		}

		switch msgType {
		case TypeQuery:
			queryStr := string(bytes.TrimRight(msgBuf, "\x00"))
			telemetry.TotalQueries.Add(1)
			_ = DispatchQuery(fw, queryStr, session)
			_ = WriteReadyForQuery(fw, session.txStatusByte())
			_ = fw.Flush()
		case TypeParse:
			handleParse(fw, msgBuf, session)
		case TypeBind:
			handleBind(fw, msgBuf, session)
		case TypeDescribe:
			handleDescribe(fw, msgBuf, session)
		case TypeExecute:
			handleExecute(fw, msgBuf, session)
		case TypeClose:
			handleClose(fw, msgBuf, session)
		default:
			_ = WriteErrorResponse(fw, "ERROR", "0A000", fmt.Sprintf("unsupported message type: %c", msgType))
			session.InPipeErr = true
		}
	}
}
