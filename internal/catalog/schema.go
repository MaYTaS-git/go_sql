package catalog

import (
	"fmt"
	"strings"
	"sync"
)

// Column represents a table column definition.
type Column struct {
	ID           uint32   `json:"id"`
	Name         string   `json:"name"`
	Type         DataType `json:"type"`
	IsPrimaryKey bool     `json:"is_primary_key"`
	Nullable     bool     `json:"nullable"`
	DefaultValue any      `json:"default_value,omitempty"`
}

// Index represents an index over one or more columns.
type Index struct {
	ID        uint32   `json:"id"`
	Name      string   `json:"name"`
	TableID   uint32   `json:"table_id"`
	ColumnIDs []uint32 `json:"column_ids"`
	IsUnique  bool     `json:"is_unique"`
	IsPrimary bool     `json:"is_primary"`
}

// Table represents a database table schema.
type Table struct {
	ID           uint32            `json:"id"`
	Name         string            `json:"name"`
	Columns      []Column          `json:"columns"`
	ColMap       map[string]int    `json:"-"` // column name -> index in Columns
	PrimaryKey   []uint32          `json:"primary_key"`
	Indexes      []Index           `json:"indexes"`
	NextColumnID uint32            `json:"next_column_id"`
	NextIndexID  uint32            `json:"next_index_id"`
}

// GetColumn returns the column by name (case-insensitive) and true, or false if not found.
func (t *Table) GetColumn(name string) (*Column, int, bool) {
	idx, ok := t.ColMap[strings.ToLower(name)]
	if !ok || idx < 0 || idx >= len(t.Columns) {
		return nil, -1, false
	}
	return &t.Columns[idx], idx, true
}

// Database represents a collection of tables.
type Database struct {
	Name        string            `json:"name"`
	Tables      map[string]*Table `json:"tables"`
	NextTableID uint32            `json:"next_table_id"`
}

// Catalog manages databases and tables with thread safety.
type Catalog struct {
	mu        sync.RWMutex
	Databases map[string]*Database `json:"databases"`
}

// NewCatalog initializes a fresh catalog with default "postgres" and "public" schemas.
func NewCatalog() *Catalog {
	c := &Catalog{
		Databases: make(map[string]*Database),
	}
	c.Databases["postgres"] = &Database{
		Name:        "postgres",
		Tables:      make(map[string]*Table),
		NextTableID: 1000,
	}
	return c
}

// GetTable retrieves a table by database name and table name.
func (c *Catalog) GetTable(dbName, tableName string) (*Table, error) {
	c.mu.RLock()
	defer c.mu.RUnlock()

	db, ok := c.Databases[strings.ToLower(dbName)]
	if !ok {
		return nil, fmt.Errorf("database %q does not exist", dbName)
	}

	tbl, ok := db.Tables[strings.ToLower(tableName)]
	if !ok {
		return nil, fmt.Errorf("table %q does not exist", tableName)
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
		tbl.ID = db.NextTableID
		db.NextTableID++
	}

	tbl.ColMap = make(map[string]int, len(tbl.Columns))
	for i, col := range tbl.Columns {
		tbl.ColMap[strings.ToLower(col.Name)] = i
	}

	db.Tables[lowered] = tbl
	return nil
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
	return nil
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
