package backup

import (
	"fmt"
	"io"
	"strings"
	"time"

	"gosql/internal/catalog"
	"gosql/internal/sql/executor"
	"gosql/internal/storage"
)

// DumpDatabase streams complete SQL DDL and DML for all tables in a database to out.
func DumpDatabase(cat *catalog.Catalog, engine *storage.Engine, dbName string, out io.Writer) error {
	tables, err := cat.ListTables(dbName)
	if err != nil {
		return err
	}

	fmt.Fprintf(out, "-- ====================================================================\n")
	fmt.Fprintf(out, "-- GoSQL Database Dump\n")
	fmt.Fprintf(out, "-- Database: %s | Generated at: %s\n", dbName, time.Now().Format(time.RFC3339))
	fmt.Fprintf(out, "-- ====================================================================\n\n")

	clock := storage.NewClock()

	for _, tblName := range tables {
		tbl, err := cat.GetTable(dbName, tblName)
		if err != nil {
			continue
		}

		// 1. Write CREATE TABLE
		fmt.Fprintf(out, "-- Schema for table: %s\n", tbl.Name)
		fmt.Fprintf(out, "DROP TABLE IF EXISTS %s;\n", tbl.Name)
		fmt.Fprintf(out, "CREATE TABLE %s (\n", tbl.Name)

		for i, col := range tbl.Columns {
			comma := ","
			if i == len(tbl.Columns)-1 {
				comma = ""
			}
			pkStr := ""
			if col.IsPrimaryKey {
				pkStr = " PRIMARY KEY"
			}
			notNull := ""
			if !col.Nullable {
				notNull = " NOT NULL"
			}
			fmt.Fprintf(out, "    %s %s%s%s%s\n", col.Name, col.Type.String(), pkStr, notNull, comma)
		}
		fmt.Fprintf(out, ");\n\n")

		// 2. Write Secondary Indexes
		for _, idx := range tbl.Indexes {
			uniqueStr := ""
			if idx.IsUnique {
				uniqueStr = "UNIQUE "
			}
			colList := strings.Join(idx.Columns, ", ")
			fmt.Fprintf(out, "CREATE %sINDEX %s ON %s (%s);\n", uniqueStr, idx.Name, tbl.Name, colList)
		}
		if len(tbl.Indexes) > 0 {
			fmt.Fprintf(out, "\n")
		}

		// 3. Scan & Stream Rows as INSERT INTO
		txn := storage.NewTxn(engine, clock, true)
		scan := executor.NewScanExecutor(tbl, txn, engine)
		if err := scan.Init(); err != nil {
			_ = txn.Rollback()
			continue
		}

		rowBuf := make([]any, len(tbl.Columns))
		var insertBatch []string

		for {
			chunk, err := scan.Next()
			if err != nil || chunk == nil {
				break
			}
			for r := 0; r < chunk.Length; r++ {
				chunk.GetRow(r, rowBuf)
				valStrs := make([]string, len(rowBuf))
				for c, v := range rowBuf {
					valStrs[c] = formatSQLValue(v)
				}
				insertBatch = append(insertBatch, "("+strings.Join(valStrs, ", ")+")")

				if len(insertBatch) >= 100 {
					fmt.Fprintf(out, "INSERT INTO %s VALUES\n  %s;\n", tbl.Name, strings.Join(insertBatch, ",\n  "))
					insertBatch = insertBatch[:0]
				}
			}
		}

		if len(insertBatch) > 0 {
			fmt.Fprintf(out, "INSERT INTO %s VALUES\n  %s;\n", tbl.Name, strings.Join(insertBatch, ",\n  "))
		}

		_ = scan.Close()
		_ = txn.Rollback()
		fmt.Fprintf(out, "\n")
	}

	fmt.Fprintf(out, "-- Dump complete.\n")
	return nil
}

func formatSQLValue(v any) string {
	if v == nil {
		return "NULL"
	}
	switch val := v.(type) {
	case string:
		escaped := strings.ReplaceAll(val, "'", "''")
		return fmt.Sprintf("'%s'", escaped)
	case bool:
		if val {
			return "true"
		}
		return "false"
	case int, int32, int64:
		return fmt.Sprintf("%d", val)
	case float32, float64:
		return fmt.Sprintf("%v", val)
	case []float64:
		var sb strings.Builder
		sb.WriteString("'[")
		for i, f := range val {
			if i > 0 {
				sb.WriteString(", ")
			}
			sb.WriteString(fmt.Sprintf("%v", f))
		}
		sb.WriteString("]'")
		return sb.String()
	default:
		return fmt.Sprintf("'%v'", val)
	}
}
