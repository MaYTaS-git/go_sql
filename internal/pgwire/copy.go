package pgwire

import (
	"bytes"
	"encoding/binary"
	"fmt"
	"io"
	"strings"
	"time"

	"gosql/internal/sql/parser"
	"gosql/internal/sql/planner"
	"gosql/internal/storage"
)

func writeCopyInResponse(w io.Writer, numCols int) error {
	totalLen := 4 + 1 + 2 + numCols*2
	buf := make([]byte, 1+totalLen)
	buf[0] = TypeCopyInResponse
	binary.BigEndian.PutUint32(buf[1:5], uint32(totalLen))
	buf[5] = 0 // overall format: text
	binary.BigEndian.PutUint16(buf[6:8], uint16(numCols))
	_, err := w.Write(buf)
	return err
}

func handleCopyStmt(w io.Writer, stmt *parser.CopyStmt, session *Session) error {
	if !stmt.FromStdin {
		err := fmt.Errorf("COPY TO STDOUT is not implemented; use pg_dump or SELECT")
		_ = WriteErrorResponse(w, "ERROR", "0A000", err.Error())
		return err
	}
	if session.Reader == nil {
		err := fmt.Errorf("COPY FROM STDIN requires streaming connection")
		_ = WriteErrorResponse(w, "ERROR", "0A000", err.Error())
		return err
	}

	tbl, err := session.Catalog.GetTable(session.Database, stmt.TableName)
	if err != nil {
		_ = WriteErrorResponse(w, "ERROR", "42P01", err.Error())
		return err
	}

	var colPos []int
	if len(stmt.Columns) > 0 {
		colPos = make([]int, len(stmt.Columns))
		for i, c := range stmt.Columns {
			_, idx, ok := tbl.GetColumn(c)
			if !ok {
				err := fmt.Errorf("column %q of relation %q does not exist", c, tbl.Name)
				_ = WriteErrorResponse(w, "ERROR", "42703", err.Error())
				return err
			}
			colPos[i] = idx
		}
	} else {
		colPos = make([]int, len(tbl.Columns))
		for i := range tbl.Columns {
			colPos[i] = i
		}
	}

	if err := writeCopyInResponse(w, len(colPos)); err != nil {
		return err
	}
	if session.FlushFn != nil {
		_ = session.FlushFn()
	}

	delim := stmt.Delimiter
	if delim == "" {
		delim = "\t"
	}

	txn, isImplicit := session.GetOrStartTxn(false)
	rollbackIfImp := func() {
		if isImplicit && txn != nil {
			_ = txn.Rollback()
		}
	}

	var copyBuf []byte
	var lineCarry []byte
	copied := 0
	batchRows := 0

	flushBatch := func() error {
		if !isImplicit || batchRows == 0 {
			return nil
		}
		if err := commitTxnWithSync(txn, session.Engine, session.Catalog, session.Database); err != nil {
			return err
		}
		txn = storage.NewTxn(session.Engine, session.Clock, false)
		batchRows = 0
		return nil
	}

	applyLine := func(line string) error {
		if line == "" || line == `\.` {
			return nil
		}
		fields := strings.Split(line, delim)
		if len(fields) != len(colPos) {
			return fmt.Errorf("COPY invalid input syntax: expected %d columns, got %d", len(colPos), len(fields))
		}
		rowVals := make([]any, len(tbl.Columns))
		spec := make([]bool, len(tbl.Columns))
		for fi, pos := range colPos {
			if fields[fi] == `\N` {
				rowVals[pos] = nil
			} else {
				rowVals[pos] = fields[fi]
			}
			spec[pos] = true
		}
		for i := range tbl.Columns {
			c := &tbl.Columns[i]
			rowVals[i] = resolveInsertColVal(tbl, c, spec[i], rowVals[i])
			if !c.Nullable && rowVals[i] == nil {
				return fmt.Errorf("null value in column %q violates not-null constraint", c.Name)
			}
		}
		pkBytes := encodePKForRow(tbl, rowVals)
		payload := encodeRowBySlots(tbl, rowVals)
		if err := txn.PutRawRow(tbl.ID, pkBytes, payload); err != nil {
			return err
		}
		for _, idx := range tbl.Indexes {
			if idxB, ok := encodeIndexBytes(tbl, idx, rowVals); ok {
				if err := txn.PutIndexEntry(tbl.ID, idx.ID, idxB, pkBytes); err != nil {
					return err
				}
			}
		}
		copied++
		batchRows++
		if batchRows >= 1000 {
			return flushBatch()
		}
		return nil
	}

	hasTimeout := session.Conn != nil && session.Config != nil && session.Config.ConnectionTimeout > 0
	var nextRDeadline time.Time
	for {
		if session.isCanceled() {
			rollbackIfImp()
			err := fmt.Errorf("canceling statement due to user request")
			_ = WriteErrorResponse(w, "ERROR", "57014", err.Error())
			return err
		}
		if hasTimeout && session.Reader.Buffered() == 0 {
			now := time.Now()
			if now.After(nextRDeadline) {
				_ = session.Conn.SetReadDeadline(now.Add(session.Config.ConnectionTimeout))
				nextRDeadline = now.Add(session.Config.ConnectionTimeout / 4)
			}
		}
		msgType, payload, err := ReadMessageBuffered(session.Reader, &copyBuf)
		if err != nil {
			rollbackIfImp()
			return err
		}
		switch msgType {
		case TypeCopyData:
			data := payload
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
				if err := applyLine(line); err != nil {
					rollbackIfImp()
					_ = WriteErrorResponse(w, "ERROR", "22P02", err.Error())
					return err
				}
				data = data[nl+1:]
			}
			if len(data) == 0 {
				if cap(lineCarry) > 64*1024 {
					lineCarry = nil
				} else {
					lineCarry = lineCarry[:0]
				}
			}
		case TypeCopyDone:
			if len(lineCarry) > 0 {
				line := strings.TrimSuffix(string(lineCarry), "\r")
				if err := applyLine(line); err != nil {
					rollbackIfImp()
					_ = WriteErrorResponse(w, "ERROR", "22P02", err.Error())
					return err
				}
			}
			if err := flushBatch(); err != nil {
				_ = WriteErrorResponse(w, "ERROR", mapStorageErrCode(err), err.Error())
				return err
			}
			planner.GlobalStats.AdjustRowDelta(tbl.ID, int64(copied))
			return WriteCommandComplete(w, fmt.Sprintf("COPY %d", copied))
		case TypeCopyFail:
			rollbackIfImp()
			err := fmt.Errorf("COPY aborted by client: %s", string(bytes.TrimRight(payload, "\x00")))
			_ = WriteErrorResponse(w, "ERROR", "57014", err.Error())
			return err
		}
	}
}
