package catalog

import (
	"fmt"
	"strings"
	"sync"
	"sync/atomic"
)

// Database represents a collection of tables.
type Database struct {
	Name        string            `json:"name"`
	Tables      map[string]*Table `json:"tables"`
	NextTableID uint32            `json:"next_table_id"`
}

// Catalog manages databases and tables with thread safety.
type Catalog struct {
	mu                sync.RWMutex
	epoch             atomic.Uint64
	mayHaveHNSW       atomic.Bool
	NextGlobalTableID uint32               `json:"next_global_table_id,omitempty"`
	Databases         map[string]*Database `json:"databases"`
}

// Epoch returns the monotonically increasing DDL schema version counter.
func (c *Catalog) Epoch() uint64 {
	return c.epoch.Load()
}

// MarkChanged increments the catalog DDL epoch after external metadata mutations.
func (c *Catalog) MarkChanged() {
	c.epoch.Add(1)
}

// NewCatalog initializes a fresh catalog with default "postgres" database.
func NewCatalog() *Catalog {
	c := &Catalog{
		NextGlobalTableID: 1000,
		Databases:         make(map[string]*Database),
	}
	c.Databases["postgres"] = &Database{
		Name:        "postgres",
		Tables:      make(map[string]*Table),
		NextTableID: 1000,
	}
	return c
}

func (c *Catalog) allocTableIDLocked(db *Database) uint32 {
	if c.NextGlobalTableID < 1000 {
		c.NextGlobalTableID = 1000
	}
	for _, d := range c.Databases {
		if d.NextTableID > c.NextGlobalTableID {
			c.NextGlobalTableID = d.NextTableID
		}
		for _, t := range d.Tables {
			if t.ID >= c.NextGlobalTableID {
				c.NextGlobalTableID = t.ID + 1
			}
		}
	}
	id := c.NextGlobalTableID
	c.NextGlobalTableID++
	if db.NextTableID <= id {
		db.NextTableID = id + 1
	}
	return id
}

// CreateDatabase registers a new database in the catalog.
func (c *Catalog) CreateDatabase(dbName string) error {
	c.mu.Lock()
	defer c.mu.Unlock()
	lower := strings.ToLower(dbName)
	if _, exists := c.Databases[lower]; exists {
		return fmt.Errorf("database %q already exists", dbName)
	}
	if c.NextGlobalTableID < 1000 {
		c.NextGlobalTableID = 1000
	}
	c.Databases[lower] = &Database{
		Name:        lower,
		Tables:      make(map[string]*Table),
		NextTableID: c.NextGlobalTableID,
	}
	c.epoch.Add(1)
	return nil
}

// DropDatabase deletes a non-default database from the catalog.
func (c *Catalog) DropDatabase(dbName string) error {
	c.mu.Lock()
	defer c.mu.Unlock()
	lower := strings.ToLower(dbName)
	if lower == "postgres" {
		return fmt.Errorf("cannot drop default database \"postgres\"")
	}
	if _, exists := c.Databases[lower]; !exists {
		return fmt.Errorf("database %q does not exist", dbName)
	}
	delete(c.Databases, lower)
	c.epoch.Add(1)
	return nil
}

// GetTable retrieves a table by database name and table name.
func (c *Catalog) GetTable(dbName, tableName string) (*Table, error) {
	lowerDB := strings.ToLower(dbName)
	lowerTbl := strings.ToLower(tableName)
	c.mu.RLock()
	db, ok := c.Databases[lowerDB]
	if !ok {
		c.mu.RUnlock()
		return nil, fmt.Errorf("database %q does not exist", dbName)
	}
	tbl, ok := db.Tables[lowerTbl]
	if !ok {
		c.mu.RUnlock()
		return nil, fmt.Errorf("table %q does not exist", tableName)
	}
	needsInit := tbl.ColMap == nil
	c.mu.RUnlock()
	if needsInit {
		c.mu.Lock()
		if db2, ok2 := c.Databases[lowerDB]; ok2 {
			if t2, ok3 := db2.Tables[lowerTbl]; ok3 {
				if t2.ColMap == nil {
					t2.InitRuntime()
				}
				tbl = t2
			}
		}
		c.mu.Unlock()
	}
	return tbl, nil
}

// CreateTable adds a new table to the specified database.
func (c *Catalog) CreateTable(dbName string, tbl *Table) error {
	c.mu.Lock()
	defer c.mu.Unlock()

	db, ok := c.Databases[strings.ToLower(dbName)]
	if !ok {
		db = &Database{
			Name:        dbName,
			Tables:      make(map[string]*Table),
			NextTableID: 1000,
		}
		c.Databases[strings.ToLower(dbName)] = db
	}

	lowered := strings.ToLower(tbl.Name)
	if _, exists := db.Tables[lowered]; exists {
		return fmt.Errorf("table %q already exists", tbl.Name)
	}

	if tbl.ID == 0 {
		tbl.ID = c.allocTableIDLocked(db)
	} else if tbl.ID >= c.NextGlobalTableID {
		c.NextGlobalTableID = tbl.ID + 1
	}
	if tbl.NextColumnID == 0 {
		tbl.NextColumnID = uint32(len(tbl.Columns) + 1)
	}
	for i := range tbl.Columns {
		tbl.Columns[i].Slot = i
	}
	tbl.NumSlots = len(tbl.Columns)
	tbl.InitRuntime()
	db.Tables[lowered] = tbl
	c.epoch.Add(1)
	return nil
}

// CreateIndex registers a secondary index on a table.
func (c *Catalog) CreateIndex(dbName, tableName, indexName string, colNames []string, isUnique bool) error {
	_, err := c.CreateIndexReturning(dbName, tableName, indexName, colNames, isUnique)
	return err
}

// CreateIndexReturning registers a secondary B-tree index and returns the new Index metadata.
func (c *Catalog) CreateIndexReturning(dbName, tableName, indexName string, colNames []string, isUnique bool) (*Index, error) {
	return c.CreateIndexTypedReturning(dbName, tableName, indexName, colNames, isUnique, "")
}

// CreateIndexTypedReturning registers a secondary index with an optional access method (e.g. "hnsw") and returns it.
func (c *Catalog) CreateIndexTypedReturning(dbName, tableName, indexName string, colNames []string, isUnique bool, method string) (*Index, error) {
	c.mu.Lock()
	defer c.mu.Unlock()

	db, ok := c.Databases[strings.ToLower(dbName)]
	if !ok {
		return nil, fmt.Errorf("database %q does not exist", dbName)
	}
	tbl, ok := db.Tables[strings.ToLower(tableName)]
	if !ok {
		return nil, fmt.Errorf("table %q does not exist", tableName)
	}
	for _, idx := range tbl.Indexes {
		if strings.EqualFold(idx.Name, indexName) {
			return nil, fmt.Errorf("index %q already exists on table %q", indexName, tableName)
		}
	}

	colIDs := make([]uint32, 0, len(colNames))
	lowerCols := make([]string, 0, len(colNames))
	for _, colName := range colNames {
		col, _, ok := tbl.GetColumn(colName)
		if !ok {
			return nil, fmt.Errorf("column %q does not exist in table %q", colName, tableName)
		}
		colIDs = append(colIDs, col.ID)
		lowerCols = append(lowerCols, strings.ToLower(col.Name))
	}

	cp := cloneTableMeta(tbl)
	if cp.NextIndexID == 0 {
		cp.NextIndexID = 1
	}
	idxID := cp.NextIndexID
	cp.NextIndexID++

	newIdx := Index{
		ID:        idxID,
		Name:      strings.ToLower(indexName),
		TableID:   cp.ID,
		ColumnIDs: colIDs,
		Columns:   lowerCols,
		IsUnique:  isUnique,
		Method:    strings.ToLower(method),
	}
	cp.Indexes = append(cp.Indexes, newIdx)
	db.Tables[strings.ToLower(tableName)] = cp
	if newIdx.Method == "hnsw" {
		c.mayHaveHNSW.Store(true)
	}
	c.epoch.Add(1)
	return &cp.Indexes[len(cp.Indexes)-1], nil
}

// DropTable removes a table from the catalog.
func (c *Catalog) DropTable(dbName, tableName string) error {
	c.mu.Lock()
	defer c.mu.Unlock()

	db, ok := c.Databases[strings.ToLower(dbName)]
	if !ok {
		return fmt.Errorf("database %q does not exist", dbName)
	}
	lowered := strings.ToLower(tableName)
	if _, exists := db.Tables[lowered]; !exists {
		return fmt.Errorf("table %q does not exist", tableName)
	}
	delete(db.Tables, lowered)
	c.epoch.Add(1)
	return nil
}

// ListDatabases returns all registered database names.
func (c *Catalog) ListDatabases() []string {
	c.mu.RLock()
	defer c.mu.RUnlock()
	names := make([]string, 0, len(c.Databases))
	for name := range c.Databases {
		names = append(names, name)
	}
	return names
}

// ListTables returns all table names in a database.
func (c *Catalog) ListTables(dbName string) ([]string, error) {
	c.mu.RLock()
	defer c.mu.RUnlock()

	db, ok := c.Databases[strings.ToLower(dbName)]
	if !ok {
		return nil, fmt.Errorf("database %q does not exist", dbName)
	}

	names := make([]string, 0, len(db.Tables))
	for name := range db.Tables {
		names = append(names, name)
	}
	return names, nil
}
