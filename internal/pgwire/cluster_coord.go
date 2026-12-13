package pgwire

import (
	"bytes"
	"fmt"
	"io"
	"strconv"
	"strings"
	"time"

	"gosql/internal/catalog"
	"gosql/internal/cluster"
	"gosql/internal/sql/executor"
	"gosql/internal/sql/parser"
)

func execClusterWithTx(w io.Writer, stmt parser.Statement, session *Session) (cluster.ShardResult, error) {
	if session.ClusterTx == nil {
		session.ClusterTx = &cluster.ClusterTxn{}
	}
	rawSQL := session.LastRawSQL
	multiStmt := strings.Contains(strings.TrimSuffix(rawSQL, ";"), ";")
	if rawSQL == "" || session.HasBoundParams || multiStmt {
		if formatted := cluster.FormatStatementSQL(stmt); formatted != "" {
			rawSQL = formatted
		}
	}
	res, err := session.Coord.ExecuteStmt(session.Database, rawSQL, stmt, session.ClusterTx)
	if session.ClusterTx != nil {
		session.InTxn = session.ClusterTx.Active
	}
	if err != nil {
		code := res.SQLState
		if code == "" {
			code = "XX000"
		}
		msg := res.ErrStr
		if msg == "" {
			msg = err.Error()
		}
		if idx := strings.Index(msg, "SQLSTATE "); idx >= 0 && len(msg) >= idx+16 {
			code = msg[idx+9 : idx+14]
			msg = strings.TrimSpace(msg[idx+16:])
		}
		_ = WriteErrorResponse(w, "ERROR", code, msg)
		return cluster.ShardResult{}, err
	}
	return res, nil
}

func handleClusterPortal(w io.Writer, portal *Portal, maxRows int, isSelect bool, stmt parser.Statement, session *Session) (bool, error) {
	if !isSelect || (maxRows == 0 && portal.ActivePlan == nil) {
		session.LastRawSQL = portal.Stmt.Query
		session.HasBoundParams = len(portal.Params) > 0
		err := handleClusterStatement(w, stmt, portal.ResultFormats, false, session)
		session.HasBoundParams = false
		if err != nil && session.InTxn {
			session.InError = true
		}
		return true, err
	}
	if portal.ActivePlan != nil {
		return false, nil
	}
	session.LastRawSQL = portal.Stmt.Query
	session.HasBoundParams = len(portal.Params) > 0
	res, err := execClusterWithTx(w, stmt, session)
	session.HasBoundParams = false
	if err != nil {
		if session.InTxn {
			session.InError = true
		}
		return true, err
	}
	plan := executor.NewValuesExecutor(res.Cols, res.Rows)
	_ = plan.Init()
	portal.ActivePlan = plan
	portal.Schema = res.Cols
	portal.PendingChunk = nil
	portal.PendingRow = 0
	portal.RowsSent = 0
	return false, nil
}

// SetCoordinator attaches a distributed cluster Coordinator so client SQL routes across shards transparently.
func (s *Server) SetCoordinator(coord *cluster.Coordinator) {
	s.mu.Lock()
	s.coord = coord
	if coord != nil && coord.Catalog() != nil {
		s.catalog = coord.Catalog()
	}
	s.mu.Unlock()
}

func handleClusterStatement(w io.Writer, stmt parser.Statement, resultFormats []int16, sendDesc bool, session *Session) error {
	switch s := stmt.(type) {
	case *parser.SetStmt:
		return handleSetStmt(w, s, session)
	case *parser.ShowStmt:
		return handleShowStmt(w, s, resultFormats, sendDesc, session)
	case *parser.NoOpStmt:
		if strings.EqualFold(s.Tag, "DISCARD") {
			session.deallocateStmt("", true)
			session.closeAllPortals()
		}
		return WriteCommandComplete(w, s.Tag)
	case *parser.DeallocateStmt:
		session.deallocateStmt(s.Name, s.All)
		if s.All {
			return WriteCommandComplete(w, "DEALLOCATE ALL")
		}
		return WriteCommandComplete(w, "DEALLOCATE")
	}

	if cp, ok := stmt.(*parser.CopyStmt); ok {
		return handleClusterCopyStmt(w, cp, session)
	}
	res, err := execClusterWithTx(w, stmt, session)
	if err != nil {
		return err
	}

	if len(res.Cols) > 0 {
		if sendDesc {
			if err := WriteRowDescriptionFormats(w, res.Cols, resultFormats); err != nil {
				return err
			}
		}
		for _, row := range res.Rows {
			if err := WriteDataRowFormats(w, row, res.Cols, resultFormats, &session.RowScratch); err != nil {
				return err
			}
		}
		tag := res.Tag
		if tag == "" {
			tag = fmt.Sprintf("SELECT %d", len(res.Rows))
		}
		return WriteCommandComplete(w, tag)
	}
	tag := res.Tag
	if tag == "" {
		tag = "OK"
	}
	return WriteCommandComplete(w, tag)
}

func handleClusterCopyStmt(w io.Writer, stmt *parser.CopyStmt, session *Session) error {
	if !stmt.FromStdin || session.Reader == nil {
		err := fmt.Errorf("COPY FROM STDIN requires streaming connection")
		_ = WriteErrorResponse(w, "ERROR", "0A000", err.Error())
		return err
	}
	tbl, err := session.Coord.Catalog().GetTable(session.Database, stmt.TableName)
	if err != nil {
		_ = WriteErrorResponse(w, "ERROR", "42P01", err.Error())
		return err
	}
	colNames := stmt.Columns
	if len(colNames) == 0 {
		for _, c := range tbl.Columns {
			colNames = append(colNames, c.Name)
		}
	}
	if err := writeCopyInResponse(w, len(colNames)); err != nil {
		return err
	}
	if session.FlushFn != nil {
		_ = session.FlushFn()
	}
	colTypes := make([]catalog.DataType, len(colNames))
	for i, cn := range colNames {
		if col, _, ok := tbl.GetColumn(cn); ok {
			colTypes[i] = col.Type
		}
	}
	parseCopyRow := func(fields []string) []any {
		row := make([]any, len(fields))
		for i, f := range fields {
			if f == `\N` {
				continue
			}
			if i < len(colTypes) {
				switch colTypes[i] {
				case catalog.TypeInt16, catalog.TypeInt32, catalog.TypeInt64:
					if v, err := strconv.ParseInt(f, 10, 64); err == nil {
						row[i] = v
						continue
					}
				case catalog.TypeFloat32, catalog.TypeFloat64:
					if v, err := strconv.ParseFloat(f, 64); err == nil {
						row[i] = v
						continue
					}
				case catalog.TypeBool:
					row[i] = (f == "t" || f == "true" || f == "1" || strings.EqualFold(f, "true"))
					continue
				}
			}
			row[i] = f
		}
		return row
	}
	delim := stmt.Delimiter
	if delim == "" {
		delim = "\t"
	}
	var copyBuf, lineCarry []byte
	var rawBatch [][]any
	copied := 0
	flush := func() error {
		if len(rawBatch) == 0 {
			return nil
		}
		ins := &parser.InsertStmt{TableName: tbl.Name, Columns: colNames, RawTuples: rawBatch}
		res, err := session.Coord.ExecuteStmt(session.Database, "", ins, session.ClusterTx)
		rawBatch = rawBatch[:0]
		if err != nil {
			code := res.SQLState
			if code == "" {
				code = "22P02"
			}
			_ = WriteErrorResponse(w, "ERROR", code, err.Error())
			return err
		}
		return nil
	}
	hasTimeout := session.Conn != nil && session.Config != nil && session.Config.ConnectionTimeout > 0
	var nextRDeadline time.Time
	for {
		if hasTimeout && session.Reader.Buffered() == 0 {
			now := time.Now()
			if now.After(nextRDeadline) {
				_ = session.Conn.SetReadDeadline(now.Add(session.Config.ConnectionTimeout))
				nextRDeadline = now.Add(session.Config.ConnectionTimeout / 4)
			}
		}
		mtype, pay, err := ReadMessageBuffered(session.Reader, &copyBuf)
		if err != nil {
			return err
		}
		switch mtype {
		case TypeCopyData:
			data := pay
			if len(lineCarry) > 0 {
				lineCarry = append(lineCarry, data...)
				data = lineCarry
			}
			for {
				nl := bytes.IndexByte(data, '\n')
				if nl < 0 {
					lineCarry = append(lineCarry[:0], data...)
					break
				}
				line := strings.TrimSuffix(string(data[:nl]), "\r")
				if line != "" && line != `\.` {
					fields := strings.Split(line, delim)
					rawBatch = append(rawBatch, parseCopyRow(fields))
					copied++
					if len(rawBatch) >= 500 {
						if ferr := flush(); ferr != nil {
							return ferr
						}
					}
				}
				data = data[nl+1:]
			}
			if len(data) == 0 {
				lineCarry = lineCarry[:0]
			}
		case TypeCopyDone:
			if len(lineCarry) > 0 {
				line := strings.TrimSuffix(string(lineCarry), "\r")
				if line != "" && line != `\.` {
					fields := strings.Split(line, delim)
					rawBatch = append(rawBatch, parseCopyRow(fields))
					copied++
				}
			}
			if ferr := flush(); ferr != nil {
				return ferr
			}
			return WriteCommandComplete(w, fmt.Sprintf("COPY %d", copied))
		case TypeCopyFail:
			err := fmt.Errorf("COPY aborted by client")
			_ = WriteErrorResponse(w, "ERROR", "57014", err.Error())
			return err
		}
	}
}
