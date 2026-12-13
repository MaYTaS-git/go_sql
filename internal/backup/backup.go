package backup

import (
	"bufio"
	"fmt"
	"io"
	"strconv"
	"strings"
	"time"

	"gosql/internal/catalog"
	"gosql/internal/sql/executor"
	"gosql/internal/storage"
)

// DumpDatabase streams complete SQL DDL and DML for all tables in a database to out.
func DumpDatabase(cat *catalog.Catalog, engine *storage.Engine, dbName string, rawOut io.Writer) error {
	tables, err := cat.ListTables(dbName)
	if err != nil {
		return err
	}
	out := bufio.NewWriterSize(rawOut, 64*1024)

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
		var batchBuf []byte
		batchRows := 0

		for {
			chunk, err := scan.Next()
			if err != nil || chunk == nil {
				break
			}
			for r := 0; r < chunk.Length; r++ {
				chunk.GetRow(r, rowBuf)
				if batchRows == 0 {
					batchBuf = append(batchBuf[:0], "INSERT INTO "...)
					batchBuf = append(batchBuf, tbl.Name...)
					batchBuf = append(batchBuf, " VALUES\n  ("...)
				} else {
					batchBuf = append(batchBuf, ",\n  ("...)
				}
				for c, v := range rowBuf {
					if c > 0 {
						batchBuf = append(batchBuf, ", "...)
					}
					batchBuf = appendSQLValue(batchBuf, v)
				}
				batchBuf = append(batchBuf, ')')
				batchRows++

				if batchRows >= 100 {
					batchBuf = append(batchBuf, ";\n"...)
					_, _ = out.Write(batchBuf)
					batchRows = 0
				}
			}
		}

		if batchRows > 0 {
			batchBuf = append(batchBuf, ";\n"...)
			_, _ = out.Write(batchBuf)
		}

		_ = scan.Close()
		_ = txn.Rollback()
		_, _ = out.WriteString("\n")
	}

	_, _ = out.WriteString("-- Dump complete.\n")
	return out.Flush()
}

func appendSQLValue(dst []byte, v any) []byte {
	if v == nil {
		return append(dst, "NULL"...)
	}
	switch val := v.(type) {
	case string:
		dst = append(dst, '\'')
		if strings.IndexByte(val, '\'') < 0 {
			dst = append(dst, val...)
		} else {
			for i := 0; i < len(val); i++ {
				if val[i] == '\'' {
					dst = append(dst, '\'', '\'')
				} else {
					dst = append(dst, val[i])
				}
			}
		}
		return append(dst, '\'')
	case bool:
		if val {
			return append(dst, "true"...)
		}
		return append(dst, "false"...)
	case int:
		return strconv.AppendInt(dst, int64(val), 10)
	case int32:
		return strconv.AppendInt(dst, int64(val), 10)
	case int64:
		return strconv.AppendInt(dst, val, 10)
	case float32:
		return strconv.AppendFloat(dst, float64(val), 'g', -1, 32)
	case float64:
		return strconv.AppendFloat(dst, val, 'g', -1, 64)
	case []float64:
		dst = append(dst, "'["...)
		for i, f := range val {
			if i > 0 {
				dst = append(dst, ", "...)
			}
			dst = strconv.AppendFloat(dst, f, 'g', -1, 64)
		}
		return append(dst, "]'"...)
	default:
		return fmt.Appendf(dst, "'%v'", val)
	}
}
