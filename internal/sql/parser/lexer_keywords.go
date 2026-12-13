package parser

func lookupKeyword(s string) (string, bool) {
	n := len(s)
	if n < 2 || n > 11 {
		return "", false
	}
	var upperBuf [12]byte
	for i := 0; i < n; i++ {
		c := s[i]
		if c >= 'a' && c <= 'z' {
			c -= 'a' - 'A'
		} else if c >= 0x80 {
			return "", false
		}
		upperBuf[i] = c
	}
	switch n {
	case 2:
		switch string(upperBuf[:2]) {
		case "AS":
			return "AS", true
		case "BY":
			return "BY", true
		case "DO":
			return "DO", true
		case "IF":
			return "IF", true
		case "IN":
			return "IN", true
		case "IS":
			return "IS", true
		case "ON":
			return "ON", true
		case "OR":
			return "OR", true
		case "TO":
			return "TO", true
		}
	case 3:
		switch string(upperBuf[:3]) {
		case "ADD":
			return "ADD", true
		case "ALL":
			return "ALL", true
		case "AND":
			return "AND", true
		case "ANY":
			return "ANY", true
		case "ASC":
			return "ASC", true
		case "AVG":
			return "AVG", true
		case "END":
			return "END", true
		case "KEY":
			return "KEY", true
		case "MAX":
			return "MAX", true
		case "MIN":
			return "MIN", true
		case "NOT":
			return "NOT", true
		case "SET":
			return "SET", true
		case "SUM":
			return "SUM", true
		}
	case 4:
		switch string(upperBuf[:4]) {
		case "CASE":
			return "CASE", true
		case "CAST":
			return "CAST", true
		case "COPY":
			return "COPY", true
		case "DESC":
			return "DESC", true
		case "DROP":
			return "DROP", true
		case "ELSE":
			return "ELSE", true
		case "FROM":
			return "FROM", true
		case "FULL":
			return "FULL", true
		case "INTO":
			return "INTO", true
		case "JOIN":
			return "JOIN", true
		case "LAST":
			return "LAST", true
		case "LEFT":
			return "LEFT", true
		case "LIKE":
			return "LIKE", true
		case "NULL":
			return "NULL", true
		case "SHOW":
			return "SHOW", true
		case "THEN":
			return "THEN", true
		case "TRUE":
			return "TRUE", true
		case "WHEN":
			return "WHEN", true
		case "WITH":
			return "WITH", true
		}
	case 5:
		switch string(upperBuf[:5]) {
		case "ALTER":
			return "ALTER", true
		case "ARRAY":
			return "ARRAY", true
		case "BEGIN":
			return "BEGIN", true
		case "CHECK":
			return "CHECK", true
		case "COUNT":
			return "COUNT", true
		case "CROSS":
			return "CROSS", true
		case "FALSE":
			return "FALSE", true
		case "FIRST":
			return "FIRST", true
		case "GROUP":
			return "GROUP", true
		case "ILIKE":
			return "ILIKE", true
		case "INDEX":
			return "INDEX", true
		case "INNER":
			return "INNER", true
		case "LIMIT":
			return "LIMIT", true
		case "NULLS":
			return "NULLS", true
		case "ORDER":
			return "ORDER", true
		case "OUTER":
			return "OUTER", true
		case "RIGHT":
			return "RIGHT", true
		case "START":
			return "START", true
		case "STDIN":
			return "STDIN", true
		case "TABLE":
			return "TABLE", true
		case "UNION":
			return "UNION", true
		case "USING":
			return "USING", true
		case "WHERE":
			return "WHERE", true
		}
	case 6:
		switch string(upperBuf[:6]) {
		case "COLUMN":
			return "COLUMN", true
		case "COMMIT":
			return "COMMIT", true
		case "CREATE":
			return "CREATE", true
		case "DELETE":
			return "DELETE", true
		case "EXISTS":
			return "EXISTS", true
		case "HAVING":
			return "HAVING", true
		case "INSERT":
			return "INSERT", true
		case "OFFSET":
			return "OFFSET", true
		case "SELECT":
			return "SELECT", true
		case "STDOUT":
			return "STDOUT", true
		case "UNIQUE":
			return "UNIQUE", true
		case "UPDATE":
			return "UPDATE", true
		case "VALUES":
			return "VALUES", true
		case "VECTOR":
			return "VECTOR", true
		}
	case 7:
		switch string(upperBuf[:7]) {
		case "BETWEEN":
			return "BETWEEN", true
		case "DEFAULT":
			return "DEFAULT", true
		case "DISCARD":
			return "DISCARD", true
		case "EXPLAIN":
			return "EXPLAIN", true
		case "FOREIGN":
			return "FOREIGN", true
		case "NOTHING":
			return "NOTHING", true
		case "PRIMARY":
			return "PRIMARY", true
		case "RELEASE":
			return "RELEASE", true
		}
	case 8:
		switch string(upperBuf[:8]) {
		case "CONFLICT":
			return "CONFLICT", true
		case "DATABASE":
			return "DATABASE", true
		case "DISTINCT":
			return "DISTINCT", true
		case "ROLLBACK":
			return "ROLLBACK", true
		case "TRUNCATE":
			return "TRUNCATE", true
		}
	case 9:
		switch string(upperBuf[:9]) {
		case "RECURSIVE":
			return "RECURSIVE", true
		case "RETURNING":
			return "RETURNING", true
		case "SAVEPOINT":
			return "SAVEPOINT", true
		}
	case 10:
		switch string(upperBuf[:10]) {
		case "CONSTRAINT":
			return "CONSTRAINT", true
		case "DEALLOCATE":
			return "DEALLOCATE", true
		case "REFERENCES":
			return "REFERENCES", true
		}
	case 11:
		if string(upperBuf[:11]) == "TRANSACTION" {
			return "TRANSACTION", true
		}
	}
	return "", false
}
