package catalog

import "strings"

func (c *Catalog) lookupInfoSchema(dbName, table string) (*VirtualTable, bool) {
	switch table {
	case "schemata":
		return c.buildInfoSchemaSchemata(dbName), true
	case "tables":
		return c.buildInfoSchemaTables(dbName), true
	case "columns":
		return c.buildInfoSchemaColumns(dbName), true
	case "table_constraints":
		return c.buildInfoSchemaConstraints(dbName), true
	case "key_column_usage":
		return c.buildInfoSchemaKeyUsage(dbName), true
	case "constraint_column_usage":
		return c.buildInfoSchemaConstraintColUsage(dbName), true
	default:
		return nil, false
	}
}

func (c *Catalog) buildInfoSchemaSchemata(dbName string) *VirtualTable {
	return &VirtualTable{
		Columns: []Column{
			{ID: 1, Name: "catalog_name", Type: TypeString},
			{ID: 2, Name: "schema_name", Type: TypeString},
			{ID: 3, Name: "schema_owner", Type: TypeString},
		},
		Rows: [][]any{
			{dbName, "public", "postgres"},
		},
	}
}

func (c *Catalog) buildInfoSchemaTables(dbName string) *VirtualTable {
	cols := []Column{
		{ID: 1, Name: "table_catalog", Type: TypeString},
		{ID: 2, Name: "table_schema", Type: TypeString},
		{ID: 3, Name: "table_name", Type: TypeString},
		{ID: 4, Name: "table_type", Type: TypeString},
	}
	var rows [][]any
	for _, tbl := range c.snapshotTables(dbName) {
		rows = append(rows, []any{dbName, "public", tbl.Name, "BASE TABLE"})
	}
	return &VirtualTable{Columns: cols, Rows: rows}
}

func (c *Catalog) buildInfoSchemaColumns(dbName string) *VirtualTable {
	cols := []Column{
		{ID: 1, Name: "table_catalog", Type: TypeString},
		{ID: 2, Name: "table_schema", Type: TypeString},
		{ID: 3, Name: "table_name", Type: TypeString},
		{ID: 4, Name: "column_name", Type: TypeString},
		{ID: 5, Name: "ordinal_position", Type: TypeInt32},
		{ID: 6, Name: "column_default", Type: TypeString},
		{ID: 7, Name: "is_nullable", Type: TypeString},
		{ID: 8, Name: "data_type", Type: TypeString},
		{ID: 9, Name: "udt_name", Type: TypeString},
		{ID: 10, Name: "character_maximum_length", Type: TypeInt32},
		{ID: 11, Name: "numeric_precision", Type: TypeInt32},
		{ID: 12, Name: "numeric_precision_radix", Type: TypeInt32},
		{ID: 13, Name: "numeric_scale", Type: TypeInt32},
		{ID: 14, Name: "datetime_precision", Type: TypeInt32},
		{ID: 15, Name: "identity_increment", Type: TypeString},
	}
	var rows [][]any
	for _, tbl := range c.snapshotTables(dbName) {
		for i, col := range tbl.Columns {
			nullable := "YES"
			if !col.Nullable {
				nullable = "NO"
			}
			var defVal, identInc any
			if col.IsSerial {
				defVal = "nextval('" + tbl.Name + "_" + col.Name + "_seq'::regclass)"
				identInc = "1"
			}
			rows = append(rows, []any{
				dbName, "public", tbl.Name, col.Name, int64(i + 1),
				defVal, nullable, strings.ToLower(col.Type.String()), pgUDTName(col.Type),
				nil, nil, nil, nil, nil, identInc,
			})
		}
	}
	return &VirtualTable{Columns: cols, Rows: rows}
}

func pgUDTName(dt DataType) string {
	switch dt {
	case TypeBool:
		return "bool"
	case TypeInt16:
		return "int2"
	case TypeInt32:
		return "int4"
	case TypeInt64:
		return "int8"
	case TypeFloat32:
		return "float4"
	case TypeFloat64:
		return "float8"
	case TypeBytes:
		return "bytea"
	case TypeTimestamp:
		return "timestamp"
	case TypeJSON:
		return "jsonb"
	case TypeUUID:
		return "uuid"
	case TypeNumeric:
		return "numeric"
	case TypeVector:
		return "vector"
	default:
		return "text"
	}
}

func (c *Catalog) buildInfoSchemaConstraints(dbName string) *VirtualTable {
	cols := []Column{
		{ID: 1, Name: "constraint_catalog", Type: TypeString},
		{ID: 2, Name: "constraint_schema", Type: TypeString},
		{ID: 3, Name: "constraint_name", Type: TypeString},
		{ID: 4, Name: "table_schema", Type: TypeString},
		{ID: 5, Name: "table_name", Type: TypeString},
		{ID: 6, Name: "constraint_type", Type: TypeString},
	}
	var rows [][]any
	for _, tbl := range c.snapshotTables(dbName) {
		if len(tbl.PrimaryKey) > 0 {
			rows = append(rows, []any{dbName, "public", tbl.Name + "_pkey", "public", tbl.Name, "PRIMARY KEY"})
		}
	}
	return &VirtualTable{Columns: cols, Rows: rows}
}

func (c *Catalog) buildInfoSchemaConstraintColUsage(dbName string) *VirtualTable {
	cols := []Column{
		{ID: 1, Name: "table_catalog", Type: TypeString},
		{ID: 2, Name: "table_schema", Type: TypeString},
		{ID: 3, Name: "table_name", Type: TypeString},
		{ID: 4, Name: "column_name", Type: TypeString},
		{ID: 5, Name: "constraint_catalog", Type: TypeString},
		{ID: 6, Name: "constraint_schema", Type: TypeString},
		{ID: 7, Name: "constraint_name", Type: TypeString},
	}
	var rows [][]any
	for _, tbl := range c.snapshotTables(dbName) {
		pkIdx := tbl.PKColIndex()
		if pkIdx >= 0 {
			rows = append(rows, []any{dbName, "public", tbl.Name, tbl.Columns[pkIdx].Name, dbName, "public", tbl.Name + "_pkey"})
		}
	}
	return &VirtualTable{Columns: cols, Rows: rows}
}

func (c *Catalog) buildInfoSchemaKeyUsage(dbName string) *VirtualTable {
	cols := []Column{
		{ID: 1, Name: "constraint_schema", Type: TypeString},
		{ID: 2, Name: "constraint_name", Type: TypeString},
		{ID: 3, Name: "table_schema", Type: TypeString},
		{ID: 4, Name: "table_name", Type: TypeString},
		{ID: 5, Name: "column_name", Type: TypeString},
		{ID: 6, Name: "ordinal_position", Type: TypeInt32},
	}
	var rows [][]any
	for _, tbl := range c.snapshotTables(dbName) {
		pkIdx := tbl.PKColIndex()
		if pkIdx >= 0 {
			rows = append(rows, []any{"public", tbl.Name + "_pkey", "public", tbl.Name, tbl.Columns[pkIdx].Name, int64(1)})
		}
	}
	return &VirtualTable{Columns: cols, Rows: rows}
}
