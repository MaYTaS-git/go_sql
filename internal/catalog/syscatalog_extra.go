package catalog

func (c *Catalog) buildPGDatabase() *VirtualTable {
	c.mu.RLock()
	defer c.mu.RUnlock()
	cols := []Column{
		{ID: 1, Name: "oid", Type: TypeInt32},
		{ID: 2, Name: "datname", Type: TypeString},
		{ID: 3, Name: "encoding", Type: TypeInt32},
		{ID: 4, Name: "datistemplate", Type: TypeBool},
		{ID: 5, Name: "datallowconn", Type: TypeBool},
	}
	var rows [][]any
	var oid int64 = 13000
	for name := range c.Databases {
		rows = append(rows, []any{oid, name, int64(6), false, true})
		oid++
	}
	return &VirtualTable{Columns: cols, Rows: rows}
}

func (c *Catalog) buildPGSettings() *VirtualTable {
	return &VirtualTable{
		Columns: []Column{
			{ID: 1, Name: "name", Type: TypeString},
			{ID: 2, Name: "setting", Type: TypeString},
		},
		Rows: [][]any{
			{"server_version", "16.0"},
			{"server_version_num", "160000"},
			{"standard_conforming_strings", "on"},
			{"client_encoding", "UTF8"},
			{"server_encoding", "UTF8"},
			{"TimeZone", "UTC"},
			{"transaction_isolation", "repeatable read"},
		},
	}
}

func (c *Catalog) buildPGTables(dbName string) *VirtualTable {
	cols := []Column{
		{ID: 1, Name: "schemaname", Type: TypeString},
		{ID: 2, Name: "tablename", Type: TypeString},
		{ID: 3, Name: "tableowner", Type: TypeString},
	}
	var rows [][]any
	for _, tbl := range c.snapshotTables(dbName) {
		rows = append(rows, []any{"public", tbl.Name, "postgres"})
	}
	return &VirtualTable{Columns: cols, Rows: rows}
}

func (c *Catalog) buildPGRange() *VirtualTable {
	return &VirtualTable{
		Columns: []Column{
			{ID: 1, Name: "rngtypid", Type: TypeInt32},
			{ID: 2, Name: "rngsubtype", Type: TypeInt32},
			{ID: 3, Name: "rngcollation", Type: TypeInt32},
			{ID: 4, Name: "rngsubopc", Type: TypeInt32},
			{ID: 5, Name: "rngcanonical", Type: TypeString},
			{ID: 6, Name: "rngsubdiff", Type: TypeString},
		},
	}
}

func (c *Catalog) buildPGDescription() *VirtualTable {
	return &VirtualTable{
		Columns: []Column{
			{ID: 1, Name: "objoid", Type: TypeInt32},
			{ID: 2, Name: "classoid", Type: TypeInt32},
			{ID: 3, Name: "objsubid", Type: TypeInt32},
			{ID: 4, Name: "description", Type: TypeString},
		},
	}
}
