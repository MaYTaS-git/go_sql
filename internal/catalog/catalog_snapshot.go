package catalog

import (
	"fmt"
	"strings"
)

type catalogDBSnap struct {
	name   string
	tables map[string]*Table
}

type catalogSnapshot struct {
	dbs map[string]*catalogDBSnap
}

func (c *Catalog) publishSnapshotLocked() {
	dbs := make(map[string]*catalogDBSnap, len(c.Databases))
	for dbKey, db := range c.Databases {
		tbls := make(map[string]*Table, len(db.Tables))
		for tKey, tbl := range db.Tables {
			tbls[tKey] = tbl
		}
		dbs[dbKey] = &catalogDBSnap{
			name:   db.Name,
			tables: tbls,
		}
	}
	c.snap.Store(&catalogSnapshot{dbs: dbs})
}

func toLowerASCIIFast(s string) string {
	for i := 0; i < len(s); i++ {
		c := s[i]
		if c >= 'A' && c <= 'Z' {
			return strings.ToLower(s)
		}
		if c >= 0x80 {
			return strings.ToLower(s)
		}
	}
	return s
}

// ListDatabases returns all registered database names.
func (c *Catalog) ListDatabases() []string {
	if snap := c.snap.Load(); snap != nil {
		names := make([]string, 0, len(snap.dbs))
		for name := range snap.dbs {
			names = append(names, name)
		}
		return names
	}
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
	if snap := c.snap.Load(); snap != nil {
		db, ok := snap.dbs[toLowerASCIIFast(dbName)]
		if !ok {
			return nil, fmt.Errorf("database %q does not exist", dbName)
		}
		names := make([]string, 0, len(db.tables))
		for name := range db.tables {
			names = append(names, name)
		}
		return names, nil
	}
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
