package catalog

import "strings"

// VirtualTable represents a dynamically generated pg_catalog or information_schema table.
type VirtualTable struct {
	Columns []Column
	Rows    [][]any
}

// LookupVirtualTable resolves pg_catalog.* and information_schema.* tables dynamically.
func (c *Catalog) LookupVirtualTable(dbName, schema, table string) (*VirtualTable, bool) {
	s := strings.ToLower(schema)
	t := strings.ToLower(table)

	if s == "pg_catalog" || s == "" {
		switch t {
		case "pg_type":
			return vtPGType, true
		case "pg_namespace":
			return vtPGNamespace, true
		case "pg_class":
			return c.buildPGClass(dbName), true
		case "pg_attribute":
			return c.buildPGAttribute(dbName), true
		case "pg_index":
			return c.buildPGIndex(dbName), true
		case "pg_indexes":
			return c.buildPGIndexes(dbName), true
		case "pg_constraint":
			return c.buildPGConstraint(dbName), true
		case "pg_database":
			return c.buildPGDatabase(), true
		case "pg_settings":
			return vtPGSettings, true
		case "pg_tables":
			return c.buildPGTables(dbName), true
		case "pg_range":
			return vtPGRange, true
		case "pg_description":
			return vtPGDescription, true
		case "pg_am":
			return vtPGAM, true
		}
	}

	if s == "information_schema" || s == "" {
		return c.lookupInfoSchema(dbName, t)
	}
	return nil, false
}

var (
	vtPGType      = initVTPGType()
	vtPGNamespace = &VirtualTable{
		Columns: []Column{
			{ID: 1, Name: "oid", Type: TypeInt32},
			{ID: 2, Name: "nspname", Type: TypeString},
			{ID: 3, Name: "nspowner", Type: TypeInt32},
		},
		Rows: [][]any{
			{int64(11), "pg_catalog", int64(10)},
			{int64(2200), "public", int64(10)},
			{int64(13000), "information_schema", int64(10)},
		},
	}
	vtPGAM = &VirtualTable{
		Columns: []Column{
			{ID: 1, Name: "oid", Type: TypeInt32},
			{ID: 2, Name: "amname", Type: TypeString},
			{ID: 3, Name: "amtype", Type: TypeString},
		},
		Rows: [][]any{
			{int64(403), "btree", "i"},
			{int64(405), "hash", "i"},
			{int64(2), "heap", "t"},
		},
	}
)

func initVTPGType() *VirtualTable {
	cols := []Column{
		{ID: 1, Name: "oid", Type: TypeInt32},
		{ID: 2, Name: "typname", Type: TypeString},
		{ID: 3, Name: "typnamespace", Type: TypeInt32},
		{ID: 4, Name: "typlen", Type: TypeInt32},
		{ID: 5, Name: "typtype", Type: TypeString},
		{ID: 6, Name: "typcategory", Type: TypeString},
		{ID: 7, Name: "typrelid", Type: TypeInt32},
		{ID: 8, Name: "typelem", Type: TypeInt32},
		{ID: 9, Name: "typarray", Type: TypeInt32},
		{ID: 10, Name: "typbasetype", Type: TypeInt32},
		{ID: 11, Name: "typnotnull", Type: TypeBool},
		{ID: 12, Name: "typdelim", Type: TypeString},
	}
	types := []struct {
		oid  int64
		name string
		tlen int64
		cat  string
		arr  int64
	}{
		{16, "bool", 1, "B", 1000}, {17, "bytea", -1, "U", 1001},
		{18, "char", 1, "S", 1002}, {19, "name", 64, "S", 1003},
		{20, "int8", 8, "N", 1016}, {21, "int2", 2, "N", 1005},
		{23, "int4", 4, "N", 1007}, {25, "text", -1, "S", 1009},
		{26, "oid", 4, "N", 1028}, {114, "json", -1, "U", 199},
		{700, "float4", 4, "N", 1021}, {701, "float8", 8, "N", 1022},
		{1042, "bpchar", -1, "S", 1014}, {1043, "varchar", -1, "S", 1015},
		{1082, "date", 4, "D", 1182}, {1114, "timestamp", 8, "D", 1115},
		{1184, "timestamptz", 8, "D", 1185}, {1700, "numeric", -1, "N", 1231},
		{2950, "uuid", 16, "U", 2951}, {3802, "jsonb", -1, "U", 3807},
		{16384, "vector", -1, "U", 0},
	}
	rows := make([][]any, 0, len(types))
	for _, t := range types {
		rows = append(rows, []any{t.oid, t.name, int64(11), t.tlen, "b", t.cat, int64(0), int64(0), t.arr, int64(0), false, ","})
	}
	return &VirtualTable{Columns: cols, Rows: rows}
}

func (c *Catalog) snapshotTables(dbName string) []*Table {
	if snap := c.snap.Load(); snap != nil {
		db, ok := snap.dbs[toLowerASCIIFast(dbName)]
		if !ok {
			return nil
		}
		list := make([]*Table, 0, len(db.tables))
		for _, tbl := range db.tables {
			list = append(list, tbl)
		}
		return list
	}
	c.mu.RLock()
	defer c.mu.RUnlock()
	db, ok := c.Databases[strings.ToLower(dbName)]
	if !ok {
		return nil
	}
	list := make([]*Table, 0, len(db.Tables))
	for _, tbl := range db.Tables {
		list = append(list, tbl)
	}
	return list
}

func (c *Catalog) buildPGClass(dbName string) *VirtualTable {
	cols := []Column{
		{ID: 1, Name: "oid", Type: TypeInt32},
		{ID: 2, Name: "relname", Type: TypeString},
		{ID: 3, Name: "relnamespace", Type: TypeInt32},
		{ID: 4, Name: "relkind", Type: TypeString},
		{ID: 5, Name: "reltuples", Type: TypeFloat64},
		{ID: 6, Name: "relpersistence", Type: TypeString},
		{ID: 7, Name: "relhasindex", Type: TypeBool},
		{ID: 8, Name: "relispopulated", Type: TypeBool},
	}
	var rows [][]any
	for _, tbl := range c.snapshotTables(dbName) {
		rows = append(rows, []any{int64(tbl.ID), tbl.Name, int64(2200), "r", float64(0), "p", len(tbl.Indexes) > 0 || len(tbl.PrimaryKey) > 0, true})
		if len(tbl.PrimaryKey) > 0 {
			rows = append(rows, []any{int64(tbl.ID * 100), tbl.Name + "_pkey", int64(2200), "i", float64(0), "p", false, true})
		}
		for _, idx := range tbl.Indexes {
			rows = append(rows, []any{int64(tbl.ID*100 + idx.ID), idx.Name, int64(2200), "i", float64(0), "p", false, true})
		}
	}
	return &VirtualTable{Columns: cols, Rows: rows}
}

func (c *Catalog) buildPGAttribute(dbName string) *VirtualTable {
	cols := []Column{
		{ID: 1, Name: "attrelid", Type: TypeInt32},
		{ID: 2, Name: "attname", Type: TypeString},
		{ID: 3, Name: "atttypid", Type: TypeInt32},
		{ID: 4, Name: "attnum", Type: TypeInt32},
		{ID: 5, Name: "atttypmod", Type: TypeInt32},
		{ID: 6, Name: "attnotnull", Type: TypeBool},
		{ID: 7, Name: "atthasdef", Type: TypeBool},
		{ID: 8, Name: "attisdropped", Type: TypeBool},
		{ID: 9, Name: "attidentity", Type: TypeString},
		{ID: 10, Name: "attgenerated", Type: TypeString},
	}
	var rows [][]any
	for _, tbl := range c.snapshotTables(dbName) {
		for i, col := range tbl.Columns {
			ident := ""
			if col.IsSerial {
				ident = "d"
			}
			rows = append(rows, []any{
				int64(tbl.ID), col.Name, int64(col.Type.OID()), int64(i + 1),
				int64(-1), !col.Nullable, col.DefaultValue != nil || col.IsSerial, false, ident, "",
			})
		}
	}
	return &VirtualTable{Columns: cols, Rows: rows}
}

func (c *Catalog) buildPGIndex(dbName string) *VirtualTable {
	cols := []Column{
		{ID: 1, Name: "indexrelid", Type: TypeInt32},
		{ID: 2, Name: "indrelid", Type: TypeInt32},
		{ID: 3, Name: "indisunique", Type: TypeBool},
		{ID: 4, Name: "indisprimary", Type: TypeBool},
		{ID: 5, Name: "indkey", Type: TypeString},
	}
	var rows [][]any
	for _, tbl := range c.snapshotTables(dbName) {
		if len(tbl.PrimaryKey) > 0 {
			rows = append(rows, []any{int64(tbl.ID * 100), int64(tbl.ID), true, true, "1"})
		}
		for _, idx := range tbl.Indexes {
			rows = append(rows, []any{int64(tbl.ID*100 + idx.ID), int64(tbl.ID), idx.IsUnique, idx.IsPrimary, "1"})
		}
	}
	return &VirtualTable{Columns: cols, Rows: rows}
}

func (c *Catalog) buildPGIndexes(dbName string) *VirtualTable {
	cols := []Column{
		{ID: 1, Name: "schemaname", Type: TypeString},
		{ID: 2, Name: "tablename", Type: TypeString},
		{ID: 3, Name: "indexname", Type: TypeString},
		{ID: 4, Name: "indexdef", Type: TypeString},
	}
	var rows [][]any
	for _, tbl := range c.snapshotTables(dbName) {
		for _, idx := range tbl.Indexes {
			rows = append(rows, []any{"public", tbl.Name, idx.Name, "CREATE INDEX " + idx.Name + " ON " + tbl.Name + " (" + strings.Join(idx.Columns, ", ") + ")"})
		}
	}
	return &VirtualTable{Columns: cols, Rows: rows}
}

func (c *Catalog) buildPGConstraint(dbName string) *VirtualTable {
	cols := []Column{
		{ID: 1, Name: "oid", Type: TypeInt32},
		{ID: 2, Name: "conname", Type: TypeString},
		{ID: 3, Name: "connamespace", Type: TypeInt32},
		{ID: 4, Name: "contype", Type: TypeString},
		{ID: 5, Name: "conrelid", Type: TypeInt32},
		{ID: 6, Name: "confrelid", Type: TypeInt32},
	}
	var rows [][]any
	for _, tbl := range c.snapshotTables(dbName) {
		if len(tbl.PrimaryKey) > 0 {
			rows = append(rows, []any{int64(tbl.ID*100 + 99), tbl.Name + "_pkey", int64(2200), "p", int64(tbl.ID), int64(0)})
		}
	}
	return &VirtualTable{Columns: cols, Rows: rows}
}
