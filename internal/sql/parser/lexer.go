package parser

import (
	"fmt"
	"strings"
	"unicode"
)

// TokenType represents lexical token types.
type TokenType int

const (
	TokenEOF TokenType = iota
	TokenIdent
	TokenString
	TokenNumber
	TokenKeyword
	TokenSymbol
	TokenParam
)

// Token represents a scanned SQL token.
type Token struct {
	Type  TokenType
	Value string
	Pos   int
}

// Lexer tokenizes SQL query strings.
type Lexer struct {
	input []rune
	pos   int
}

// NewLexer creates a new SQL lexer.
func NewLexer(input string) *Lexer {
	return &Lexer{
		input: []rune(input),
		pos:   0,
	}
}

// NextToken scans and returns the next token.
func (l *Lexer) NextToken() (Token, error) {
	l.skipWhitespace()
	if l.pos >= len(l.input) {
		return Token{Type: TokenEOF, Value: "", Pos: l.pos}, nil
	}

	ch := l.input[l.pos]
	start := l.pos

	// Parameter placeholders: $1, $2, ...
	if ch == '$' && l.peekDigit() {
		l.pos++
		numStart := l.pos
		for l.pos < len(l.input) && unicode.IsDigit(l.input[l.pos]) {
			l.pos++
		}
		return Token{Type: TokenParam, Value: string(l.input[numStart:l.pos]), Pos: start}, nil
	}

	// Dollar-quoted strings: $$...$$
	if ch == '$' && l.pos+1 < len(l.input) && l.input[l.pos+1] == '$' {
		return l.scanDollarString()
	}

	// PostgreSQL E'...' escaped string literals
	if (ch == 'E' || ch == 'e') && l.pos+1 < len(l.input) && l.input[l.pos+1] == '\'' {
		l.pos++
		return l.scanString()
	}

	// Symbols (including vector <=>, <->, <#> and ||, ::, ->, ->>, @>, etc.)
	if l.isSymbol(ch) {
		return l.scanSymbol()
	}

	// String literals: 'hello'
	if ch == '\'' {
		return l.scanString()
	}

	// Double-quoted identifiers: "col_name"
	if ch == '"' {
		return l.scanQuotedIdentifier()
	}

	// Numeric literals: 123, 45.67
	if unicode.IsDigit(ch) || (ch == '.' && l.peekDigit()) {
		return l.scanNumber()
	}

	// Identifiers and keywords
	if unicode.IsLetter(ch) || ch == '_' {
		return l.scanIdentOrKeyword()
	}

	return Token{}, fmt.Errorf("unexpected character %q at position %d", ch, start)
}

func (l *Lexer) skipWhitespace() {
	for l.pos < len(l.input) {
		ch := l.input[l.pos]
		if unicode.IsSpace(ch) {
			l.pos++
		} else if ch == '-' && l.pos+1 < len(l.input) && l.input[l.pos+1] == '-' {
			for l.pos < len(l.input) && l.input[l.pos] != '\n' {
				l.pos++
			}
		} else if ch == '/' && l.pos+1 < len(l.input) && l.input[l.pos+1] == '*' {
			l.pos += 2
			for l.pos+1 < len(l.input) && !(l.input[l.pos] == '*' && l.input[l.pos+1] == '/') {
				l.pos++
			}
			if l.pos+1 < len(l.input) {
				l.pos += 2
			}
		} else {
			break
		}
	}
}

func (l *Lexer) isSymbol(ch rune) bool {
	return strings.ContainsRune("(),;.*+-/%<>=!:[#]|@~?", ch)
}

func (l *Lexer) scanSymbol() (Token, error) {
	start := l.pos
	ch := l.input[l.pos]
	l.pos++

	if l.pos+1 < len(l.input) {
		three := string([]rune{ch, l.input[l.pos], l.input[l.pos+1]})
		if three == "<=>" || three == "<->" || three == "<#>" || three == "->>" || three == "!~*" {
			l.pos += 2
			return Token{Type: TokenSymbol, Value: three, Pos: start}, nil
		}
	}

	if l.pos < len(l.input) {
		next := l.input[l.pos]
		two := string([]rune{ch, next})
		if two == "!=" || two == "<=" || two == ">=" || two == "<>" || two == "::" ||
			two == "||" || two == "->" || two == "@>" || two == "<@" || two == "~*" || two == "!~" {
			l.pos++
			return Token{Type: TokenSymbol, Value: two, Pos: start}, nil
		}
	}

	return Token{Type: TokenSymbol, Value: string(ch), Pos: start}, nil
}

func (l *Lexer) scanDollarString() (Token, error) {
	start := l.pos
	l.pos += 2
	var sb strings.Builder
	for l.pos+1 < len(l.input) {
		if l.input[l.pos] == '$' && l.input[l.pos+1] == '$' {
			l.pos += 2
			return Token{Type: TokenString, Value: sb.String(), Pos: start}, nil
		}
		sb.WriteRune(l.input[l.pos])
		l.pos++
	}
	return Token{}, fmt.Errorf("unterminated dollar-quoted string at position %d", start)
}

func (l *Lexer) scanString() (Token, error) {
	start := l.pos
	l.pos++
	var sb strings.Builder

	for l.pos < len(l.input) {
		ch := l.input[l.pos]
		if ch == '\'' {
			if l.pos+1 < len(l.input) && l.input[l.pos+1] == '\'' {
				sb.WriteRune('\'')
				l.pos += 2
				continue
			}
			l.pos++
			return Token{Type: TokenString, Value: sb.String(), Pos: start}, nil
		}
		sb.WriteRune(ch)
		l.pos++
	}
	return Token{}, fmt.Errorf("unterminated string literal at position %d", start)
}

func (l *Lexer) scanQuotedIdentifier() (Token, error) {
	start := l.pos
	l.pos++
	var sb strings.Builder

	for l.pos < len(l.input) {
		ch := l.input[l.pos]
		if ch == '"' {
			if l.pos+1 < len(l.input) && l.input[l.pos+1] == '"' {
				sb.WriteRune('"')
				l.pos += 2
				continue
			}
			l.pos++
			return Token{Type: TokenIdent, Value: sb.String(), Pos: start}, nil
		}
		sb.WriteRune(ch)
		l.pos++
	}
	return Token{}, fmt.Errorf("unterminated quoted identifier at position %d", start)
}

func (l *Lexer) scanNumber() (Token, error) {
	start := l.pos
	hasDot := false
	for l.pos < len(l.input) {
		ch := l.input[l.pos]
		if ch == '.' {
			if hasDot {
				break
			}
			hasDot = true
			l.pos++
		} else if unicode.IsDigit(ch) {
			l.pos++
		} else {
			break
		}
	}
	return Token{Type: TokenNumber, Value: string(l.input[start:l.pos]), Pos: start}, nil
}

func (l *Lexer) scanIdentOrKeyword() (Token, error) {
	start := l.pos
	for l.pos < len(l.input) {
		ch := l.input[l.pos]
		if unicode.IsLetter(ch) || unicode.IsDigit(ch) || ch == '_' {
			l.pos++
		} else {
			break
		}
	}
	val := string(l.input[start:l.pos])
	upper := strings.ToUpper(val)
	if isKeyword(upper) {
		return Token{Type: TokenKeyword, Value: upper, Pos: start}, nil
	}
	return Token{Type: TokenIdent, Value: val, Pos: start}, nil
}

func (l *Lexer) peekDigit() bool {
	return l.pos+1 < len(l.input) && unicode.IsDigit(l.input[l.pos+1])
}

var keywords = map[string]bool{
	"SELECT": true, "FROM": true, "WHERE": true, "INSERT": true, "INTO": true,
	"VALUES": true, "CREATE": true, "TABLE": true, "DROP": true, "UPDATE": true,
	"SET": true, "DELETE": true, "AND": true, "OR": true, "NOT": true,
	"ORDER": true, "BY": true, "ASC": true, "DESC": true, "LIMIT": true,
	"OFFSET": true, "GROUP": true, "HAVING": true, "AS": true, "DISTINCT": true,
	"PRIMARY": true, "KEY": true, "NULL": true, "TRUE": true, "FALSE": true,
	"IS": true, "LIKE": true, "ILIKE": true, "BEGIN": true, "COMMIT": true, "ROLLBACK": true,
	"START": true, "TRANSACTION": true, "SHOW": true, "IF": true, "EXISTS": true,
	"JOIN": true, "INNER": true, "LEFT": true, "RIGHT": true, "FULL": true,
	"OUTER": true, "ON": true, "CROSS": true, "INDEX": true, "ALTER": true,
	"ADD": true, "COLUMN": true, "IN": true, "BETWEEN": true, "UNIQUE": true,
	"SAVEPOINT": true, "RELEASE": true, "TO": true, "VECTOR": true,
	"MIN": true, "MAX": true, "AVG": true, "SUM": true, "COUNT": true,
	"WITH": true, "RECURSIVE": true, "UNION": true, "ALL": true, "ANY": true,
	"CASE": true, "WHEN": true, "THEN": true, "ELSE": true, "END": true,
	"CAST": true, "RETURNING": true, "CONFLICT": true, "DO": true, "NOTHING": true,
	"DEFAULT": true, "CONSTRAINT": true, "FOREIGN": true, "REFERENCES": true,
	"CHECK": true, "TRUNCATE": true, "DATABASE": true, "EXPLAIN": true,
	"DISCARD": true, "DEALLOCATE": true, "ARRAY": true, "NULLS": true,
	"FIRST": true, "LAST": true, "USING": true, "COPY": true, "STDIN": true, "STDOUT": true,
}

func isKeyword(s string) bool {
	return keywords[s]
}
