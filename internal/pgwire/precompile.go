package pgwire

import (
	"bytes"
	"strings"

	"gosql/internal/catalog"
	"gosql/internal/sql/parser"
)

// ensureFastTable resolves the target *catalog.Table for stmt once per catalog DDL epoch
// using a single atomic epoch check instead of reacquiring catalog locks every Execute.
func ensureFastTable(stmt *PreparedStmt, tblName, dbName string, session *Session) (*catalog.Table, bool) {
	if stmt == nil {
		tbl, err := session.Catalog.GetTable(dbName, tblName)
		return tbl, err == nil
	}
	curEpoch := session.Catalog.Epoch()
	if stmt.FastTable != nil && stmt.FastEpoch == curEpoch {
		return stmt.FastTable, true
	}
	tbl, err := session.Catalog.GetTable(dbName, tblName)
	if err != nil {
		return nil, false
	}
	stmt.FastTable = tbl
	stmt.FastEpoch = curEpoch
	stmt.FastColIdx = nil
	stmt.FastOutCols = nil
	stmt.FastRowDesc = nil
	stmt.FastEligible = false

	if sel, ok := stmt.AST.(*parser.SelectStmt); ok {
		if sel.From != "" && sel.FromSubquery == nil && len(sel.CTEs) == 0 && len(sel.Joins) == 0 &&
			len(sel.GroupBy) == 0 && sel.Having == nil && len(sel.OrderBy) == 0 && sel.Union == nil &&
			sel.Where != nil && sel.Offset == nil && !sel.Distinct &&
			(sel.FromSchema == "" || strings.EqualFold(sel.FromSchema, "public")) {
			outCols, colIdx, ok := resolveSimpleProjection(tbl, sel.Items)
			if ok {
				stmt.FastOutCols = outCols
				stmt.FastColIdx = colIdx
				stmt.FastEligible = true
				var buf bytes.Buffer
				if err := WriteRowDescriptionFormats(&buf, outCols, nil); err == nil {
					stmt.FastRowDesc = buf.Bytes()
				}
			}
		}
	}
	return tbl, true
}
