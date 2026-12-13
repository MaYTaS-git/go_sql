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
	"sync"
	"time"

	"gosql/internal/catalog"
	"gosql/internal/cluster"
	"gosql/internal/config"
	"gosql/internal/sql/planner"
	"gosql/internal/storage"
	"gosql/internal/telemetry"
	"gosql/pkg/logger"
)

// HandleConnection executes the PostgreSQL connection handshake and request loop.
func HandleConnection(conn net.Conn, cat *catalog.Catalog, engine *storage.Engine, clock *storage.Clock, cfg *config.Config) {
	runConnection(conn, cat, engine, clock, cfg, nil)
}

func handleConnectionWithServer(conn net.Conn, srv *Server) {
	runConnection(conn, srv.catalog, srv.engine, srv.clock, srv.cfg, srv)
}

var (
	bufioReaderPool = sync.Pool{
		New: func() any { return bufio.NewReaderSize(nil, 64*1024) },
	}
	bufioWriterPool = sync.Pool{
		New: func() any { return bufio.NewWriterSize(nil, 64*1024) },
	}
)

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

	reader := bufioReaderPool.Get().(*bufio.Reader)
	reader.Reset(conn)
	writer := bufioWriterPool.Get().(*bufio.Writer)
	writer.Reset(conn)
	defer func() {
		reader.Reset(nil)
		bufioReaderPool.Put(reader)
		writer.Reset(nil)
		bufioWriterPool.Put(writer)
	}()
	fw := flushableWriter{Writer: writer, flushFn: writer.Flush}

	hasTimeout := cfg != nil && cfg.ConnectionTimeout > 0
	if hasTimeout {
		_ = conn.SetDeadline(time.Now().Add(cfg.ConnectionTimeout))
	}

	protoVer, params, err := ReadStartupMessage(reader)
	if err != nil {
		return
	}

	if protoVer == MsgSSLRequest {
		if srv != nil && srv.tlsCfg != nil {
			_, _ = conn.Write([]byte{'S'})
			tlsConn := tls.Server(conn, srv.tlsCfg)
			if hasTimeout {
				_ = tlsConn.SetDeadline(time.Now().Add(cfg.ConnectionTimeout))
			}
			if err := tlsConn.Handshake(); err != nil {
				return
			}
			conn = tlsConn
			reader.Reset(conn)
			writer.Reset(conn)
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
	var nextWDeadline time.Time
	flushWithDeadline := func() error {
		if hasTimeout {
			now := time.Now()
			if now.After(nextWDeadline) {
				_ = conn.SetWriteDeadline(now.Add(cfg.ConnectionTimeout))
				nextWDeadline = now.Add(cfg.ConnectionTimeout / 4)
			}
		}
		return writer.Flush()
	}
	fw = flushableWriter{Writer: writer, flushFn: flushWithDeadline}

	ctx, cancel := context.WithCancel(context.Background())
	session := &Session{
		PID:        pid,
		Secret:     secret,
		User:       user,
		Database:   dbName,
		Catalog:    cat,
		Engine:     engine,
		Clock:      clock,
		Config:     cfg,
		Coord:      func() *cluster.Coordinator { if srv != nil { return srv.coord }; return nil }(),
		Statements: make(map[string]*PreparedStmt, 16),
		Portals:    make(map[string]*Portal, 8),
		RowScratch: make([]byte, 0, 1024),
		Reader:     reader,
		Conn:       conn,
		FlushFn:    fw.Flush,
		Ctx:        ctx,
		Cancel:     cancel,
	}
	if srv != nil {
		srv.registerSessionCancel(pid, secret, session.triggerCancel)
		defer srv.unregisterSessionCancel(pid)
	}
	defer cancel()
	defer session.closeAllPortals()

	if hasTimeout {
		_ = conn.SetDeadline(time.Now().Add(cfg.ConnectionTimeout))
	}
	if err := Authenticate(reader, fw, user, cfg); err != nil {
		_ = fw.Flush()
		logger.Warn("Failed authentication attempt for user %q from %s", user, conn.RemoteAddr())
		return
	}
	if hasTimeout {
		_ = conn.SetWriteDeadline(time.Time{})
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

	var msgBuf []byte
	var nextRDeadline time.Time
	for {
		if hasTimeout && reader.Buffered() == 0 {
			now := time.Now()
			if now.After(nextRDeadline) {
				_ = conn.SetReadDeadline(now.Add(cfg.ConnectionTimeout))
				nextRDeadline = now.Add(cfg.ConnectionTimeout / 4)
			}
		}
		msgType, frameBuf, err := ReadMessageBuffered(reader, &msgBuf)
		if err != nil {
			break
		}
		if cap(msgBuf) > 256*1024 && len(frameBuf) <= 64*1024 {
			msgBuf = nil
		}

		if msgType == TypeTerminate {
			return
		}
		if msgType == TypeSync {
			session.InPipeErr = false
			session.clearCancel()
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
			rawQ := bytes.TrimSpace(bytes.TrimRight(frameBuf, "\x00"))
			telemetry.TotalQueries.Add(1)
			session.beginQuery()
			if len(rawQ) == 0 || (len(rawQ) == 1 && rawQ[0] == ';') {
				_ = WriteEmptyQueryResponse(fw)
			} else if ast, ok := planner.GlobalPlanCache.GetBytes(rawQ); ok {
				if session.Coord != nil {
					session.LastRawSQL = string(rawQ)
				}
				_ = dispatchSingleStmt(fw, ast, session)
			} else {
				_ = DispatchQuery(fw, string(rawQ), session)
			}
			session.endQuery()
			_ = WriteReadyForQuery(fw, session.txStatusByte())
			_ = fw.Flush()
		case TypeParse:
			handleParse(fw, frameBuf, session)
		case TypeBind:
			handleBind(fw, frameBuf, session)
		case TypeDescribe:
			handleDescribe(fw, frameBuf, session)
		case TypeExecute:
			session.beginQuery()
			handleExecute(fw, frameBuf, session)
			session.endQuery()
		case TypeClose:
			handleClose(fw, frameBuf, session)
		default:
			_ = WriteErrorResponse(fw, "ERROR", "0A000", fmt.Sprintf("unsupported message type: %c", msgType))
			session.InPipeErr = true
		}
	}
}
