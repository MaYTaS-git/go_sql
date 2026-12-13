package cluster

import (
	"encoding/binary"
	"fmt"
	"strconv"
	"strings"
	"sync"

	"gosql/internal/catalog"
	"gosql/internal/sql/executor"
	"gosql/internal/sql/parser"
)

func (c *Coordinator) handleClusterDML(db, rawSQL string, stmt parser.Statement, txn *ClusterTxn) (ShardResult, error) {
	switch s := stmt.(type) {
	case *parser.InsertStmt:
		return c.routeInsert(db, rawSQL, s, txn)
	case *parser.UpdateStmt:
		return c.routeMutateWhere(db, rawSQL, s.TableName, s.Where, "UPDATE", txn)
	case *parser.DeleteStmt:
		return c.routeMutateWhere(db, rawSQL, s.TableName, s.Where, "DELETE", txn)
	default:
		return c.execSQLShard(c.nodes[0], db, rawSQL, c.clock.Now())
	}
}

func (c *Coordinator) getTableFresh(db, tableName string) (*catalog.Table, error) {
	tbl, err := c.catalog.GetTable(db, tableName)
	if err == nil {
		return tbl, nil
	}
	if rErr := c.refreshCatalogFromPrimaryShard(); rErr == nil {
		return c.catalog.GetTable(db, tableName)
	}
	return nil, err
}

func (c *Coordinator) routeInsert(db, rawSQL string, s *parser.InsertStmt, txn *ClusterTxn) (ShardResult, error) {
	tbl, err := c.getTableFresh(db, s.TableName)
	if err != nil {
		return ShardResult{ErrStr: err.Error(), SQLState: "42P01"}, err
	}
	s, rawSQL = c.materializeSerialInsert(db, rawSQL, tbl, s)
	sk := tbl.EffectiveShardKey()
	isRaw := len(s.RawTuples) > 0
	numRows := len(s.Values)
	if isRaw {
		numRows = len(s.RawTuples)
	}
	if len(sk) == 0 || numRows == 0 {
		target := c.nodes[0]
		if txn != nil && txn.Active {
			txn.Pending[target] = append(txn.Pending[target], rawSQL)
			return ShardResult{Tag: "INSERT 0 0"}, nil
		}
		c.SingleShardOps.Add(1)
		return c.execSQLShard(target, db, rawSQL, 0)
	}

	colPos := make([]int, len(tbl.Columns))
	for i := range tbl.Columns {
		colPos[i] = i
	}
	if len(s.Columns) > 0 {
		colPos = make([]int, len(s.Columns))
		for i, cname := range s.Columns {
			_, idx, ok := tbl.GetColumn(cname)
			if !ok {
				err := fmt.Errorf("column %q of relation %q does not exist", cname, s.TableName)
				return ShardResult{ErrStr: err.Error(), SQLState: "42703"}, err
			}
			colPos[i] = idx
		}
	}

	perShardIdx := make(map[string][]int, len(c.nodes))
	vals := make([]any, len(tbl.Columns))
	spec := make([]bool, len(tbl.Columns))
	for rowIdx := 0; rowIdx < numRows; rowIdx++ {
		if rowIdx > 0 {
			clear(vals)
			clear(spec)
		}
		if isRaw {
			rawRow := s.RawTuples[rowIdx]
			if len(rawRow) != len(colPos) {
				err := fmt.Errorf("INSERT has wrong number of expressions")
				return ShardResult{ErrStr: err.Error(), SQLState: "42601"}, err
			}
			for ci, v := range rawRow {
				p := colPos[ci]
				vals[p] = v
				spec[p] = true
			}
		} else {
			valExprs := s.Values[rowIdx]
			if len(valExprs) != len(colPos) {
				err := fmt.Errorf("INSERT has wrong number of expressions")
				return ShardResult{ErrStr: err.Error(), SQLState: "42601"}, err
			}
			for ci, ex := range valExprs {
				v, err := executor.EvalRow(ex, nil, nil)
				if err != nil {
					return ShardResult{ErrStr: err.Error(), SQLState: "42000"}, err
				}
				p := colPos[ci]
				vals[p] = v
				spec[p] = true
			}
		}
		allSet := true
		for _, cid := range sk {
			_, idx, ok := tbl.GetColumnByID(cid)
			if !ok || !spec[idx] || vals[idx] == nil {
				allSet = false
				break
			}
		}
		routeID := tbl.ID
		if len(tbl.ShardKey) > 0 {
			routeID = 0
		}
		target := c.nodes[0]
		if allSet {
			skBytes := encodeShardKeyBytes(tbl, sk, vals)
			target = c.router.RouteKey(routeID, skBytes, 1).Leader
		}
		perShardIdx[target] = append(perShardIdx[target], rowIdx)
	}

	if txn != nil && txn.Active {
		for addr, indices := range perShardIdx {
			txn.Pending[addr] = append(txn.Pending[addr], formatInsertSubsetSQL(s, indices))
		}
		return ShardResult{Tag: fmt.Sprintf("INSERT 0 %d", numRows)}, nil
	}

	if len(perShardIdx) == 1 {
		for addr, indices := range perShardIdx {
			c.SingleShardOps.Add(1)
			q := rawSQL
			if q == "" {
				q = formatInsertSubsetSQL(s, indices)
			}
			return c.execSQLShard(addr, db, q, 0)
		}
	}

	perShardStmts := make(map[string][]string, len(perShardIdx))
	for addr, indices := range perShardIdx {
		perShardStmts[addr] = []string{formatInsertSubsetSQL(s, indices)}
	}
	if err := c.exec2PC(db, perShardStmts, c.clock.Now()); err != nil {
		return ShardResult{ErrStr: err.Error(), SQLState: classifyErrState(err)}, err
	}
	return ShardResult{Tag: fmt.Sprintf("INSERT 0 %d", numRows)}, nil
}

func (c *Coordinator) routeMutateWhere(db, rawSQL, tableName string, where parser.Expression, tagPrefix string, txn *ClusterTxn) (ShardResult, error) {
	tbl, err := c.getTableFresh(db, tableName)
	if err != nil {
		return ShardResult{ErrStr: err.Error(), SQLState: "42P01"}, err
	}
	if addr, ok := c.routeWhereSingleShard(tbl, where); ok {
		if txn != nil && txn.Active {
			txn.Pending[addr] = append(txn.Pending[addr], rawSQL)
			return ShardResult{Tag: tagPrefix + " 1"}, nil
		}
		c.SingleShardOps.Add(1)
		return c.execSQLShard(addr, db, rawSQL, 0)
	}

	if txn != nil && txn.Active {
		for _, addr := range c.nodes {
			txn.Pending[addr] = append(txn.Pending[addr], rawSQL)
		}
		return ShardResult{Tag: tagPrefix}, nil
	}
	allStmts := make(map[string][]string, len(c.nodes))
	for _, addr := range c.nodes {
		allStmts[addr] = []string{rawSQL}
	}
	if err := c.exec2PC(db, allStmts, c.clock.Now()); err != nil {
		return ShardResult{ErrStr: err.Error(), SQLState: classifyErrState(err)}, err
	}
	return ShardResult{Tag: tagPrefix}, nil
}

func (c *Coordinator) routeWhereSingleShard(tbl *catalog.Table, where parser.Expression) (string, bool) {
	sk := tbl.EffectiveShardKey()
	if len(sk) == 0 || where == nil {
		return "", false
	}
	eqMap := make(map[string]any, len(sk))
	collectEqualityLiterals(where, eqMap)
	vals := make([]any, len(tbl.Columns))
	for _, cid := range sk {
		col, idx, ok := tbl.GetColumnByID(cid)
		if !ok {
			return "", false
		}
		v, found := eqMap[strings.ToLower(col.Name)]
		if !found || v == nil {
			return "", false
		}
		vals[idx] = v
	}
	skBytes := encodeShardKeyBytes(tbl, sk, vals)
	routeID := tbl.ID
	if len(tbl.ShardKey) > 0 {
		routeID = 0
	}
	return c.router.RouteKey(routeID, skBytes, 1).Leader, true
}

func (c *Coordinator) exec2PC(db string, perShard map[string][]string, readHLC uint64) error {
	c.TwoPCOps.Add(1)
	seq := c.tpcSeq.Add(1)
	var idBuf [48]byte
	idBytes := append(idBuf[:0], "2pc_"...)
	idBytes = strconv.AppendUint(idBytes, readHLC, 10)
	idBytes = append(idBytes, '_')
	idBytes = strconv.AppendUint(idBytes, seq, 10)
	txnID := string(idBytes)

	type prepVote struct {
		addr string
		hlc  uint64
		err  error
	}
	votes := make([]prepVote, 0, len(perShard))
	var mu sync.Mutex
	var wg sync.WaitGroup
	wg.Add(len(perShard))
	for addr, stmts := range perShard {
		go func(node string, list []string) {
			defer wg.Done()
			need := 12 + len(txnID) + len(db)
			for _, st := range list {
				need += 4 + len(st)
			}
			pay := make([]byte, 0, need)
			pay = appendLPString(pay, txnID)
			pay = appendLPString(pay, db)
			pay = binary.BigEndian.AppendUint32(pay, uint32(len(list)))
			for _, st := range list {
				pay = appendLPString(pay, st)
			}
			res, err := c.callShard(node, shardOpPrepare2P, readHLC, pay)
			mu.Lock()
			votes = append(votes, prepVote{addr: node, hlc: res.HLC, err: err})
			mu.Unlock()
		}(addr, stmts)
	}
	wg.Wait()

	var maxPrepHLC uint64
	for _, v := range votes {
		if v.err != nil {
			c.sendPhase2All(perShard, txnID, shardOpAbort2PC, 0)
			return v.err
		}
		if v.hlc > maxPrepHLC {
			maxPrepHLC = v.hlc
		}
	}
	commitHLC := c.clock.ObserveHLC(maxPrepHLC)
	return c.sendPhase2All(perShard, txnID, shardOpCommit2PC, commitHLC)
}

func (c *Coordinator) sendPhase2All(perShard map[string][]string, txnID string, op uint8, hlc uint64) error {
	pay := make([]byte, 0, 4+len(txnID))
	pay = appendLPString(pay, txnID)
	errs := make([]error, 0, len(perShard))
	var mu sync.Mutex
	var wg sync.WaitGroup
	wg.Add(len(perShard))
	for addr := range perShard {
		go func(node string) {
			defer wg.Done()
			_, err := c.callShard(node, op, hlc, pay)
			if err != nil {
				mu.Lock()
				errs = append(errs, err)
				mu.Unlock()
			}
		}(addr)
	}
	wg.Wait()
	if len(errs) > 0 {
		return errs[0]
	}
	return nil
}
