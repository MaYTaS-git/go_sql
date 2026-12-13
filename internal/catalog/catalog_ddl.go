package catalog

import (
	"fmt"
	"slices"
	"strings"
)

func cloneTableMeta(src *Table) *Table {
	curSeq := src.autoSeq.Load()
	autoIncr := src.AutoIncr
	if curSeq > autoIncr {
		autoIncr = curSeq
	}
	cp := &Table{
		ID:           src.ID,
		Name:         src.Name,
		Columns:      slices.Clone(src.Columns),
		PrimaryKey:   slices.Clone(src.PrimaryKey),
		ShardKey:     slices.Clone(src.ShardKey),
		Indexes:      slices.Clone(src.Indexes),
		NextColumnID: src.NextColumnID,
		NextIndexID:  src.NextIndexID,
		NumSlots:     src.NumSlots,
		AutoIncr:     autoIncr,
	}
	cp.InitRuntime()
	return cp
}

// TruncateTableMeta resets a table's auto-increment counter cleanly under Catalog.mu.
func (c *Catalog) TruncateTableMeta(dbName, tableName string) error {
	c.mu.Lock()
	defer c.mu.Unlock()
	db, ok := c.Databases[strings.ToLower(dbName)]
	if !ok {
		return fmt.Errorf("database %q does not exist", dbName)
	}
	lower := strings.ToLower(tableName)
	tbl, ok := db.Tables[lower]
	if !ok {
		return fmt.Errorf("table %q does not exist", tableName)
	}
	cp := cloneTableMeta(tbl)
	cp.AutoIncr = 0
	cp.autoSeq.Store(0)
	db.Tables[lower] = cp
	c.publishSnapshotLocked()
	c.epoch.Add(1)
	return nil
}

// AlterTableAddColumn atomically adds a column via copy-on-write replacement under Catalog.mu.
func (c *Catalog) AlterTableAddColumn(dbName, tableName string, col Column) error {
	c.mu.Lock()
	defer c.mu.Unlock()
	db, ok := c.Databases[strings.ToLower(dbName)]
	if !ok {
		return fmt.Errorf("database %q does not exist", dbName)
	}
	lower := strings.ToLower(tableName)
	tbl, ok := db.Tables[lower]
	if !ok {
		return fmt.Errorf("table %q does not exist", tableName)
	}
	cp := cloneTableMeta(tbl)
	if err := cp.AddColumn(col); err != nil {
		return err
	}
	db.Tables[lower] = cp
	c.publishSnapshotLocked()
	c.epoch.Add(1)
	return nil
}

// AlterTableDropColumn atomically removes a column via copy-on-write replacement under Catalog.mu.
func (c *Catalog) AlterTableDropColumn(dbName, tableName, colName string) error {
	c.mu.Lock()
	defer c.mu.Unlock()
	db, ok := c.Databases[strings.ToLower(dbName)]
	if !ok {
		return fmt.Errorf("database %q does not exist", dbName)
	}
	lower := strings.ToLower(tableName)
	tbl, ok := db.Tables[lower]
	if !ok {
		return fmt.Errorf("table %q does not exist", tableName)
	}
	cp := cloneTableMeta(tbl)
	if err := cp.DropColumn(colName); err != nil {
		return err
	}
	db.Tables[lower] = cp
	c.publishSnapshotLocked()
	c.epoch.Add(1)
	return nil
}

// DropIndex removes an index by name via copy-on-write replacement under Catalog.mu.
func (c *Catalog) DropIndex(dbName, indexName string) (tableID, indexID uint32, method string, found bool) {
	c.mu.Lock()
	defer c.mu.Unlock()
	db, ok := c.Databases[strings.ToLower(dbName)]
	if !ok {
		return 0, 0, "", false
	}
	for tName, tbl := range db.Tables {
		for i, idx := range tbl.Indexes {
			if strings.EqualFold(idx.Name, indexName) {
				cp := cloneTableMeta(tbl)
				cp.Indexes = slices.Delete(cp.Indexes, i, i+1)
				db.Tables[tName] = cp
				c.publishSnapshotLocked()
				c.epoch.Add(1)
				return tbl.ID, idx.ID, idx.Method, true
			}
		}
	}
	return 0, 0, "", false
}

// MayHaveHNSW returns true if any table in the catalog has ever registered an HNSW vector index.
func (c *Catalog) MayHaveHNSW() bool {
	return c != nil && c.mayHaveHNSW.Load()
}

// HNSWTableMap returns a map of tableID -> *Table for every table in dbName carrying an HNSW index.
func (c *Catalog) HNSWTableMap(dbName string) map[uint32]*Table {
	if !c.MayHaveHNSW() {
		return nil
	}
	if dbName == "" {
		dbName = "postgres"
	}
	if snap := c.snap.Load(); snap != nil {
		db, ok := snap.dbs[toLowerASCIIFast(dbName)]
		if !ok {
			return nil
		}
		var res map[uint32]*Table
		for _, tbl := range db.tables {
			for _, idx := range tbl.Indexes {
				if idx.Method == "hnsw" {
					if res == nil {
						res = make(map[uint32]*Table)
					}
					res[tbl.ID] = tbl
					break
				}
			}
		}
		return res
	}
	c.mu.RLock()
	defer c.mu.RUnlock()
	db, ok := c.Databases[strings.ToLower(dbName)]
	if !ok {
		return nil
	}
	var res map[uint32]*Table
	for _, tbl := range db.Tables {
		for _, idx := range tbl.Indexes {
			if idx.Method == "hnsw" {
				if res == nil {
					res = make(map[uint32]*Table)
				}
				res[tbl.ID] = tbl
				break
			}
		}
	}
	return res
}

// RemoveIndexByID rolls back a registered index by ID under Catalog.mu.
func (c *Catalog) RemoveIndexByID(dbName, tableName string, idxID uint32) {
	c.mu.Lock()
	defer c.mu.Unlock()
	db, ok := c.Databases[strings.ToLower(dbName)]
	if !ok {
		return
	}
	lower := strings.ToLower(tableName)
	tbl, ok := db.Tables[lower]
	if !ok {
		return
	}
	for i, idx := range tbl.Indexes {
		if idx.ID == idxID {
			cp := cloneTableMeta(tbl)
			cp.Indexes = slices.Delete(cp.Indexes, i, i+1)
			db.Tables[lower] = cp
			c.publishSnapshotLocked()
			c.epoch.Add(1)
			return
		}
	}
}
