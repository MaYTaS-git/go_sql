package pgwire

import (
	"bufio"
	"context"
	"io"
	"net"
	"sync/atomic"

	"gosql/internal/catalog"
	"gosql/internal/cluster"
	"gosql/internal/config"
	"gosql/internal/sql/executor"
	"gosql/internal/sql/parser"
	"gosql/internal/storage"
)

// PreparedStmt stores a parsed SQL statement and its parameter/result/precompiled metadata.
type PreparedStmt struct {
	Name         string
	Query        string
	AST          parser.Statement
	MaxParam     int
	ParamOIDs    []uint32
	ResultCols   []catalog.Column
	FastEpoch    uint64
	FastTable    *catalog.Table
	FastColIdx   []int
	FastOutCols  []catalog.Column
	FastRowDesc  []byte
	FastEligible bool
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
	PID              int32
	Secret           int32
	User             string
	Database         string
	InTxn            bool
	InError          bool
	InPipeErr        bool
	ActiveTxn        *storage.Txn
	Catalog          *catalog.Catalog
	Engine           *storage.Engine
	Clock            *storage.Clock
	Config           *config.Config
	Coord            *cluster.Coordinator
	ClusterTx        *cluster.ClusterTxn
	LastRawSQL       string
	HasBoundParams   bool
	Statements       map[string]*PreparedStmt
	Portals          map[string]*Portal
	unnamedPortal    Portal
	hasUnnamedPortal bool
	BindParamFmts    []int16
	BindParams       []any
	BindResFmts      []int16
	RowScratch       []byte
	RowRawBuf        []byte
	RowBuf           []any
	ProjBuf          []any
	Reader           *bufio.Reader
	Conn             net.Conn
	FlushFn          func() error
	Ctx              context.Context
	Cancel           context.CancelFunc
	canceled         atomic.Bool
	inQuery          atomic.Bool
	stmtOrder        []string
	rowDescSlots     [4]rowDescEntry
	rowDescNext      int
	pointSlots       [8]sessionPointEntry
	pointNext        int
}

const (
	maxSessionStatements = 2048
	maxSessionPortals    = 256
)

type rowDescEntry struct {
	tableID  uint32
	epoch    uint64
	projHash uint64
	colCount uint16
	frame    []byte
}

func allZeroFormats(formats []int16) bool {
	for _, f := range formats {
		if f != 0 {
			return false
		}
	}
	return true
}

// WritePointRowDesc writes a RowDescription frame using precompiled/session-cached bytes when text-formatted.
func (s *Session) WritePointRowDesc(w io.Writer, tbl *catalog.Table, outCols []catalog.Column, colIdx []int, formats []int16, prep *PreparedStmt) error {
	epoch := uint64(0)
	if s.Catalog != nil {
		epoch = s.Catalog.Epoch()
	}
	if allZeroFormats(formats) {
		if prep != nil && len(prep.FastRowDesc) > 0 && prep.FastEpoch == epoch {
			_, err := w.Write(prep.FastRowDesc)
			return err
		}
		if tbl != nil {
			h := hashColIdx(tbl.ID, colIdx)
			cc := uint16(len(outCols))
			for i := range s.rowDescSlots {
				e := &s.rowDescSlots[i]
				if e.tableID == tbl.ID && e.epoch == epoch && e.projHash == h && e.colCount == cc && len(e.frame) > 0 {
					_, err := w.Write(e.frame)
					return err
				}
			}
			frame := appendRowDescriptionFormats(nil, outCols, nil)
			s.rowDescSlots[s.rowDescNext&3] = rowDescEntry{tableID: tbl.ID, epoch: epoch, projHash: h, colCount: cc, frame: frame}
			s.rowDescNext++
			_, err := w.Write(frame)
			return err
		}
	}
	return WriteRowDescriptionFormats(w, outCols, formats)
}

// GetOrStartTxn returns the active transaction or creates an implicit transaction.
func (s *Session) GetOrStartTxn(readOnly bool) (*storage.Txn, bool) {
	if s.InTxn && s.ActiveTxn != nil {
		return s.ActiveTxn, false
	}
	return storage.NewTxn(s.Engine, s.Clock, readOnly), true
}

func (s *Session) triggerCancel() {
	if s != nil && s.inQuery.Load() {
		s.canceled.Store(true)
	}
}

func (s *Session) beginQuery() {
	if s != nil {
		s.canceled.Store(false)
		s.inQuery.Store(true)
	}
}

func (s *Session) endQuery() {
	if s != nil {
		s.inQuery.Store(false)
		s.canceled.Store(false)
	}
}

func (s *Session) isCanceled() bool {
	return s != nil && s.canceled.Load()
}

func (s *Session) clearCancel() {
	if s != nil {
		s.inQuery.Store(false)
		s.canceled.Store(false)
	}
}

func (s *Session) putStatement(name string, prep *PreparedStmt) {
	if name != "" {
		if _, exists := s.Statements[name]; !exists {
			for len(s.stmtOrder) > 0 && len(s.Statements) >= maxSessionStatements {
				old := s.stmtOrder[0]
				s.stmtOrder = s.stmtOrder[1:]
				delete(s.Statements, old)
			}
			s.stmtOrder = append(s.stmtOrder, name)
		}
	}
	s.Statements[name] = prep
}

func (s *Session) deallocateStmt(name string, all bool) {
	if all {
		clear(s.Statements)
		s.stmtOrder = s.stmtOrder[:0]
		return
	}
	if _, ok := s.Statements[name]; !ok {
		return
	}
	delete(s.Statements, name)
	for i := len(s.stmtOrder) - 1; i >= 0; i-- {
		if s.stmtOrder[i] == name {
			s.stmtOrder = append(s.stmtOrder[:i], s.stmtOrder[i+1:]...)
			break
		}
	}
}

func (s *Session) putPortal(name string, p *Portal) bool {
	if _, exists := s.Portals[name]; !exists && len(s.Portals) >= maxSessionPortals {
		return false
	}
	if old, ok := s.Portals[name]; ok {
		s.resetPortalResources(old)
	}
	s.Portals[name] = p
	return true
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

func (s *Session) getPortal(name string) (*Portal, bool) {
	if name == "" {
		if !s.hasUnnamedPortal {
			return nil, false
		}
		return &s.unnamedPortal, true
	}
	p, ok := s.Portals[name]
	return p, ok
}

func (s *Session) resetPortalResources(p *Portal) {
	if p.ActivePlan != nil {
		_ = p.ActivePlan.Close()
		p.ActivePlan = nil
	}
	if p.IsImplicitTxn && p.ActiveTxn != nil {
		_ = p.ActiveTxn.Rollback()
		p.ActiveTxn = nil
		p.IsImplicitTxn = false
	}
}

func (s *Session) closePortal(name string) {
	if name == "" {
		if s.hasUnnamedPortal {
			s.resetPortalResources(&s.unnamedPortal)
			s.unnamedPortal = Portal{}
			s.hasUnnamedPortal = false
		}
		return
	}
	if p, ok := s.Portals[name]; ok {
		s.resetPortalResources(p)
		delete(s.Portals, name)
	}
}

func (s *Session) closeAllPortals() {
	if s.hasUnnamedPortal {
		s.resetPortalResources(&s.unnamedPortal)
		s.unnamedPortal = Portal{}
		s.hasUnnamedPortal = false
	}
	for k, p := range s.Portals {
		s.resetPortalResources(p)
		delete(s.Portals, k)
	}
}
