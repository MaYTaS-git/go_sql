package cluster

import (
	"fmt"
	"sync"
	"sync/atomic"

	"gosql/internal/catalog"
	"gosql/internal/sql/parser"
	"gosql/internal/storage"
)

// Coordinator routes distributed OLTP directly (1-hop), runs HLC+2PC for multi-shard writes,
// and executes parallel scatter-gather OLAP/joins/HNSW queries across all shard nodes.
type Coordinator struct {
	router  *ShardRouter
	catalog *catalog.Catalog
	clock   *storage.Clock
	pool    *shardConnPool
	nodes   []string
	ddlMu        sync.Mutex
	serialMu     sync.Mutex
	serialSynced map[uint32]bool
	tpcSeq       atomic.Uint64

	// Observability metrics counters.
	SingleShardOps atomic.Uint64
	TwoPCOps       atomic.Uint64
	ScatterOps     atomic.Uint64
}

// NewCoordinator initializes a distributed SQL query and 2PC coordinator across shardNodes.
func NewCoordinator(shardNodes []string, cat *catalog.Catalog, clock *storage.Clock) *Coordinator {
	if clock == nil {
		clock = storage.NewClock()
	}
	clock.EnableHLC()
	if cat == nil {
		cat = catalog.NewCatalog()
	}
	r := NewShardRouter(64, 32)
	for _, n := range shardNodes {
		r.AddNode(n)
	}
	return &Coordinator{
		router:  r,
		catalog: cat,
		clock:   clock,
		pool:         newShardConnPool(),
		nodes:        append([]string(nil), shardNodes...),
		serialSynced: make(map[uint32]bool),
	}
}

// Catalog returns the coordinator's canonical cluster metadata catalog.
func (c *Coordinator) Catalog() *catalog.Catalog {
	return c.catalog
}

// Close shuts down pooled connections to shard nodes.
func (c *Coordinator) Close() {
	if c != nil && c.pool != nil {
		c.pool.closeAll()
	}
}

func (c *Coordinator) callShard(addr string, op uint8, hlc uint64, pay []byte) (ShardResult, error) {
	if hlc == 0 {
		hlc = c.clock.Now()
	}
	res, err := c.pool.call(addr, op, hlc, pay)
	if err != nil {
		return ShardResult{}, err
	}
	if res.HLC > 0 {
		c.clock.ObserveHLC(res.HLC)
	}
	if res.ErrStr != "" {
		return res, fmt.Errorf("SQLSTATE %s: %s", res.SQLState, res.ErrStr)
	}
	return res, nil
}

func (c *Coordinator) execSQLShard(addr, db, sqlStr string, readHLC uint64) (ShardResult, error) {
	pay := make([]byte, 0, 8+len(db)+len(sqlStr))
	pay = appendLPString(pay, db)
	pay = appendLPString(pay, sqlStr)
	return c.callShard(addr, shardOpExecSQL, readHLC, pay)
}

func (c *Coordinator) execSQLAllShards(db, sqlStr string, readHLC uint64) ([]ShardResult, error) {
	n := len(c.nodes)
	if n == 1 {
		res, err := c.execSQLShard(c.nodes[0], db, sqlStr, readHLC)
		return []ShardResult{res}, err
	}
	results := make([]ShardResult, n)
	errs := make([]error, n)
	var wg sync.WaitGroup
	wg.Add(n)
	for i, addr := range c.nodes {
		go func(idx int, node string) {
			defer wg.Done()
			results[idx], errs[idx] = c.execSQLShard(node, db, sqlStr, readHLC)
		}(i, addr)
	}
	wg.Wait()
	for _, err := range errs {
		if err != nil {
			return results, err
		}
	}
	return results, nil
}

// Execute runs a SQL string across the sharded cluster (handling Txn, DDL, 1-hop OLTP, 2PC, and Scatter-Gather).
func (c *Coordinator) Execute(db, rawSQL string, txn *ClusterTxn) (ShardResult, error) {
	stmt, err := parser.ParseSQL(rawSQL)
	if err != nil {
		return ShardResult{ErrStr: err.Error(), SQLState: "42601"}, err
	}
	return c.ExecuteStmt(db, rawSQL, stmt, txn)
}

// ExecuteStmt executes a parsed statement across the cluster.
func (c *Coordinator) ExecuteStmt(db, rawSQL string, stmt parser.Statement, txn *ClusterTxn) (ShardResult, error) {
	if len(c.nodes) == 0 {
		return ShardResult{}, fmt.Errorf("no shards configured")
	}
	if db == "" {
		db = "postgres"
	}

	switch s := stmt.(type) {
	case *parser.TxnStmt:
		return c.handleTxn(db, s, txn)
	case *parser.CreateDatabaseStmt, *parser.DropDatabaseStmt,
		*parser.CreateTableStmt, *parser.DropTableStmt,
		*parser.AlterTableStmt, *parser.TruncateStmt,
		*parser.CreateIndexStmt, *parser.DropIndexStmt:
		return c.handleClusterDDL(db, rawSQL, stmt)
	case *parser.SelectStmt:
		readHLC := c.clock.Now()
		if txn != nil && txn.Active && txn.ReadHLC > 0 {
			readHLC = txn.ReadHLC
		}
		return c.handleClusterSelect(db, rawSQL, s, readHLC)
	case *parser.InsertStmt, *parser.UpdateStmt, *parser.DeleteStmt:
		return c.handleClusterDML(db, rawSQL, stmt, txn)
	default:
		c.SingleShardOps.Add(1)
		return c.execSQLShard(c.nodes[0], db, rawSQL, c.clock.Now())
	}
}

func (c *Coordinator) handleClusterDDL(db, rawSQL string, stmt parser.Statement) (ShardResult, error) {
	c.ddlMu.Lock()
	defer c.ddlMu.Unlock()

	// Ensure nodes[0] executes DDL first when creating/altering schema so canonical IDs sync cleanly,
	// while still running storage-side index backfills and range deletes on every shard.
	if _, isIdx := stmt.(*parser.CreateIndexStmt); isIdx {
		results, err := c.execSQLAllShards(db, rawSQL, c.clock.Now())
		if err != nil {
			if ci, ok := stmt.(*parser.CreateIndexStmt); ok && ci.IndexName != "" {
				_, _ = c.execSQLAllShards(db, "DROP INDEX IF EXISTS "+ci.IndexName, c.clock.Now())
			}
			return ShardResult{}, err
		}
		_ = c.refreshCatalogFromPrimaryShard()
		return ShardResult{Tag: results[0].Tag}, nil
	}

	results, err := c.execSQLAllShards(db, rawSQL, c.clock.Now())
	if err != nil {
		return ShardResult{}, err
	}
	c.serialMu.Lock()
	clear(c.serialSynced)
	c.serialMu.Unlock()
	if rErr := c.refreshCatalogFromPrimaryShard(); rErr != nil {
		return ShardResult{}, rErr
	}
	if len(c.nodes) > 1 {
		if sErr := c.syncCatalogPeers(); sErr != nil {
			return ShardResult{}, sErr
		}
	}
	return ShardResult{Tag: results[0].Tag}, nil
}

func (c *Coordinator) refreshCatalogFromPrimaryShard() error {
	res, err := c.callShard(c.nodes[0], shardOpGetCat, c.clock.Now(), nil)
	if err != nil {
		return err
	}
	if len(res.Rows) == 0 || len(res.Rows[0]) == 0 {
		return fmt.Errorf("empty catalog response from primary shard")
	}
	catBytes, ok := res.Rows[0][0].([]byte)
	if !ok {
		return fmt.Errorf("invalid catalog payload type from shard")
	}
	return c.catalog.RestoreFromBytes(catBytes)
}

func (c *Coordinator) syncCatalogPeers() error {
	data, err := c.catalog.Serialize()
	if err != nil {
		return err
	}
	peers := c.nodes[1:]
	errs := make([]error, len(peers))
	hlc := c.clock.Now()
	var wg sync.WaitGroup
	wg.Add(len(peers))
	for i, addr := range peers {
		go func(idx int, node string) {
			defer wg.Done()
			_, errs[idx] = c.callShard(node, shardOpSyncCat, hlc, data)
		}(i, addr)
	}
	wg.Wait()
	for _, err := range errs {
		if err != nil {
			return err
		}
	}
	return nil
}
