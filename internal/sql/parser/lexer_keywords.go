package parser

func lookupKeyword(s string) (string, bool) {
	if len(s) < 2 || len(s) > 12 {
		return "", false
	}
	var upperBuf [16]byte
	for i := 0; i < len(s); i++ {
		c := s[i]
		if c >= 'a' && c <= 'z' {
			c -= 'a' - 'A'
		} else if c >= 0x80 {
			return "", false
		}
		upperBuf[i] = c
	}
	canon, ok := keywords[string(upperBuf[:len(s)])]
	return canon, ok
}

var keywords = map[string]string{
	"SELECT": "SELECT", "FROM": "FROM", "WHERE": "WHERE", "INSERT": "INSERT", "INTO": "INTO",
	"VALUES": "VALUES", "CREATE": "CREATE", "TABLE": "TABLE", "DROP": "DROP", "UPDATE": "UPDATE",
	"SET": "SET", "DELETE": "DELETE", "AND": "AND", "OR": "OR", "NOT": "NOT",
	"ORDER": "ORDER", "BY": "BY", "ASC": "ASC", "DESC": "DESC", "LIMIT": "LIMIT",
	"OFFSET": "OFFSET", "GROUP": "GROUP", "HAVING": "HAVING", "AS": "AS", "DISTINCT": "DISTINCT",
	"PRIMARY": "PRIMARY", "KEY": "KEY", "NULL": "NULL", "TRUE": "TRUE", "FALSE": "FALSE",
	"IS": "IS", "LIKE": "LIKE", "ILIKE": "ILIKE", "BEGIN": "BEGIN", "COMMIT": "COMMIT", "ROLLBACK": "ROLLBACK",
	"START": "START", "TRANSACTION": "TRANSACTION", "SHOW": "SHOW", "IF": "IF", "EXISTS": "EXISTS",
	"JOIN": "JOIN", "INNER": "INNER", "LEFT": "LEFT", "RIGHT": "RIGHT", "FULL": "FULL",
	"OUTER": "OUTER", "ON": "ON", "CROSS": "CROSS", "INDEX": "INDEX", "ALTER": "ALTER",
	"ADD": "ADD", "COLUMN": "COLUMN", "IN": "IN", "BETWEEN": "BETWEEN", "UNIQUE": "UNIQUE",
	"SAVEPOINT": "SAVEPOINT", "RELEASE": "RELEASE", "TO": "TO", "VECTOR": "VECTOR",
	"MIN": "MIN", "MAX": "MAX", "AVG": "AVG", "SUM": "SUM", "COUNT": "COUNT",
	"WITH": "WITH", "RECURSIVE": "RECURSIVE", "UNION": "UNION", "ALL": "ALL", "ANY": "ANY",
	"CASE": "CASE", "WHEN": "WHEN", "THEN": "THEN", "ELSE": "ELSE", "END": "END",
	"CAST": "CAST", "RETURNING": "RETURNING", "CONFLICT": "CONFLICT", "DO": "DO", "NOTHING": "NOTHING",
	"DEFAULT": "DEFAULT", "CONSTRAINT": "CONSTRAINT", "FOREIGN": "FOREIGN", "REFERENCES": "REFERENCES",
	"CHECK": "CHECK", "TRUNCATE": "TRUNCATE", "DATABASE": "DATABASE", "EXPLAIN": "EXPLAIN",
	"DISCARD": "DISCARD", "DEALLOCATE": "DEALLOCATE", "ARRAY": "ARRAY", "NULLS": "NULLS",
	"FIRST": "FIRST", "LAST": "LAST", "USING": "USING", "COPY": "COPY", "STDIN": "STDIN", "STDOUT": "STDOUT",
}
