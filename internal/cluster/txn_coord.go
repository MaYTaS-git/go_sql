package cluster

import (
	"strings"

	"gosql/internal/sql/parser"
)

// ClusterSavepoint snapshots per-shard queued statement counts inside an explicit ClusterTxn.
type ClusterSavepoint struct {
	Name   string
	Counts map[string]int
}

// ClusterTxn holds explicit multi-statement session transaction state on the coordinator.
type ClusterTxn struct {
	Active     bool
	ReadHLC    uint64
	Pending    map[string][]string
	Savepoints []ClusterSavepoint
}

func (c *Coordinator) handleTxn(db string, s *parser.TxnStmt, txn *ClusterTxn) (ShardResult, error) {
	if txn == nil {
		return ShardResult{Tag: strings.ToUpper(s.Action)}, nil
	}
	act := strings.ToUpper(s.Action)
	switch act {
	case "BEGIN":
		txn.Active = true
		txn.ReadHLC = c.clock.Now()
		txn.Pending = make(map[string][]string, 4)
		txn.Savepoints = nil
		return ShardResult{Tag: "BEGIN"}, nil
	case "SAVEPOINT":
		if !txn.Active {
			return ShardResult{Tag: "SAVEPOINT"}, nil
		}
		counts := make(map[string]int, len(txn.Pending))
		for k, v := range txn.Pending {
			counts[k] = len(v)
		}
		txn.Savepoints = append(txn.Savepoints, ClusterSavepoint{Name: strings.ToLower(s.Name), Counts: counts})
		return ShardResult{Tag: "SAVEPOINT"}, nil
	case "ROLLBACK_TO", "ROLLBACK TO":
		target := strings.ToLower(s.Name)
		for i := len(txn.Savepoints) - 1; i >= 0; i-- {
			if txn.Savepoints[i].Name == target {
				sp := txn.Savepoints[i]
				for k, v := range txn.Pending {
					if cnt, ok := sp.Counts[k]; ok {
						txn.Pending[k] = v[:cnt]
					} else {
						delete(txn.Pending, k)
					}
				}
				txn.Savepoints = txn.Savepoints[:i+1]
				return ShardResult{Tag: "ROLLBACK"}, nil
			}
		}
		return ShardResult{Tag: "ROLLBACK"}, nil
	case "RELEASE":
		target := strings.ToLower(s.Name)
		for i := len(txn.Savepoints) - 1; i >= 0; i-- {
			if txn.Savepoints[i].Name == target {
				txn.Savepoints = txn.Savepoints[:i]
				break
			}
		}
		return ShardResult{Tag: "RELEASE"}, nil
	case "ROLLBACK":
		txn.Active = false
		txn.Pending = nil
		txn.Savepoints = nil
		return ShardResult{Tag: "ROLLBACK"}, nil
	case "COMMIT", "END":
		if !txn.Active {
			return ShardResult{Tag: "COMMIT"}, nil
		}
		pending := txn.Pending
		readHLC := txn.ReadHLC
		txn.Active = false
		txn.Pending = nil
		txn.Savepoints = nil
		if len(pending) == 0 {
			return ShardResult{Tag: "COMMIT"}, nil
		}
		if len(pending) == 1 {
			for addr, stmts := range pending {
				c.SingleShardOps.Add(1)
				if len(stmts) == 1 {
					res, err := c.execSQLShard(addr, db, stmts[0], readHLC)
					if err != nil {
						return res, err
					}
					return ShardResult{Tag: "COMMIT"}, nil
				}
				if err := c.exec2PC(db, pending, readHLC); err != nil {
					return ShardResult{ErrStr: err.Error(), SQLState: classifyErrState(err)}, err
				}
				return ShardResult{Tag: "COMMIT"}, nil
			}
		}
		if err := c.exec2PC(db, pending, readHLC); err != nil {
			return ShardResult{ErrStr: err.Error(), SQLState: classifyErrState(err)}, err
		}
		return ShardResult{Tag: "COMMIT"}, nil
	default:
		return ShardResult{Tag: act}, nil
	}
}
