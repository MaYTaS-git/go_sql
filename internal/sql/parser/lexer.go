package parser

import (
	"fmt"
	"strings"
	"unicode"
	"unicode/utf8"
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

// Lexer tokenizes SQL query strings with zero-copy UTF-8/ASCII scanning.
type Lexer struct {
	input string
	pos   int
}

// NewLexer creates a new SQL lexer without allocating a []rune slice.
func NewLexer(input string) *Lexer {
	return &Lexer{input: input}
}

// NextToken scans and returns the next token.
func (l *Lexer) NextToken() (Token, error) {
	l.skipWhitespace()
	if l.pos >= len(l.input) {
		return Token{Type: TokenEOF, Pos: l.pos}, nil
	}

	ch := l.input[l.pos]
	start := l.pos

	if ch == '$' && l.peekDigit() {
		l.pos++
		numStart := l.pos
		for l.pos < len(l.input) && l.input[l.pos] >= '0' && l.input[l.pos] <= '9' {
			l.pos++
		}
		return Token{Type: TokenParam, Value: l.input[numStart:l.pos], Pos: start}, nil
	}

	if ch == '$' && l.pos+1 < len(l.input) && l.input[l.pos+1] == '$' {
		return l.scanDollarString()
	}

	if (ch == 'E' || ch == 'e') && l.pos+1 < len(l.input) && l.input[l.pos+1] == '\'' {
		l.pos++
		return l.scanString()
	}

	if ch < 0x80 && isSymbolByte(ch) {
		return l.scanSymbol(), nil
	}

	if ch == '\'' {
		return l.scanString()
	}

	if ch == '"' {
		return l.scanQuotedIdentifier()
	}

	if (ch >= '0' && ch <= '9') || (ch == '.' && l.peekDigit()) {
		return l.scanNumber(), nil
	}

	if isIdentStartASCII(ch) || ch >= 0x80 {
		return l.scanIdentOrKeyword()
	}

	r, _ := utf8.DecodeRuneInString(l.input[l.pos:])
	return Token{}, fmt.Errorf("unexpected character %q at position %d", r, start)
}

func (l *Lexer) skipWhitespace() {
	n := len(l.input)
	for l.pos < n {
		ch := l.input[l.pos]
		if ch == ' ' || ch == '\t' || ch == '\n' || ch == '\r' || ch == '\f' || ch == '\v' {
			l.pos++
		} else if ch == '-' && l.pos+1 < n && l.input[l.pos+1] == '-' {
			l.pos += 2
			for l.pos < n && l.input[l.pos] != '\n' {
				l.pos++
			}
		} else if ch == '/' && l.pos+1 < n && l.input[l.pos+1] == '*' {
			l.pos += 2
			for l.pos+1 < n && !(l.input[l.pos] == '*' && l.input[l.pos+1] == '/') {
				l.pos++
			}
			if l.pos+1 < n {
				l.pos += 2
			}
		} else {
			break
		}
	}
}

func isSymbolByte(ch byte) bool {
	switch ch {
	case '(', ')', ',', ';', '.', '*', '+', '-', '/', '%', '<', '>', '=', '!', ':', '[', '#', ']', '|', '@', '~', '?':
		return true
	}
	return false
}

func (l *Lexer) scanSymbol() Token {
	start := l.pos
	n := len(l.input)
	l.pos++

	if l.pos+1 < n {
		three := l.input[start : l.pos+2]
		if three == "<=>" || three == "<->" || three == "<#>" || three == "->>" || three == "!~*" {
			l.pos += 2
			return Token{Type: TokenSymbol, Value: three, Pos: start}
		}
	}

	if l.pos < n {
		two := l.input[start : l.pos+1]
		if two == "!=" || two == "<=" || two == ">=" || two == "<>" || two == "::" ||
			two == "||" || two == "->" || two == "@>" || two == "<@" || two == "~*" || two == "!~" {
			l.pos++
			return Token{Type: TokenSymbol, Value: two, Pos: start}
		}
	}

	return Token{Type: TokenSymbol, Value: l.input[start:l.pos], Pos: start}
}

func (l *Lexer) scanDollarString() (Token, error) {
	start := l.pos
	l.pos += 2
	bodyStart := l.pos
	n := len(l.input)
	for l.pos+1 < n {
		if l.input[l.pos] == '$' && l.input[l.pos+1] == '$' {
			val := l.input[bodyStart:l.pos]
			l.pos += 2
			return Token{Type: TokenString, Value: val, Pos: start}, nil
		}
		l.pos++
	}
	return Token{}, fmt.Errorf("unterminated dollar-quoted string at position %d", start)
}

func (l *Lexer) scanString() (Token, error) {
	start := l.pos
	l.pos++
	bodyStart := l.pos
	hasEscape := false
	n := len(l.input)

	for l.pos < n {
		ch := l.input[l.pos]
		if ch == '\'' {
			if l.pos+1 < n && l.input[l.pos+1] == '\'' {
				hasEscape = true
				l.pos += 2
				continue
			}
			end := l.pos
			l.pos++
			if !hasEscape {
				return Token{Type: TokenString, Value: l.input[bodyStart:end], Pos: start}, nil
			}
			return Token{Type: TokenString, Value: strings.ReplaceAll(l.input[bodyStart:end], "''", "'"), Pos: start}, nil
		}
		l.pos++
	}
	return Token{}, fmt.Errorf("unterminated string literal at position %d", start)
}

func (l *Lexer) scanQuotedIdentifier() (Token, error) {
	start := l.pos
	l.pos++
	bodyStart := l.pos
	hasEscape := false
	n := len(l.input)

	for l.pos < n {
		ch := l.input[l.pos]
		if ch == '"' {
			if l.pos+1 < n && l.input[l.pos+1] == '"' {
				hasEscape = true
				l.pos += 2
				continue
			}
			end := l.pos
			l.pos++
			if !hasEscape {
				return Token{Type: TokenIdent, Value: l.input[bodyStart:end], Pos: start}, nil
			}
			return Token{Type: TokenIdent, Value: strings.ReplaceAll(l.input[bodyStart:end], `""`, `"`), Pos: start}, nil
		}
		l.pos++
	}
	return Token{}, fmt.Errorf("unterminated quoted identifier at position %d", start)
}

func (l *Lexer) scanNumber() Token {
	start := l.pos
	hasDot := false
	n := len(l.input)
	for l.pos < n {
		ch := l.input[l.pos]
		if ch == '.' {
			if hasDot {
				break
			}
			hasDot = true
			l.pos++
		} else if ch >= '0' && ch <= '9' {
			l.pos++
		} else {
			break
		}
	}
	return Token{Type: TokenNumber, Value: l.input[start:l.pos], Pos: start}
}

func (l *Lexer) scanIdentOrKeyword() (Token, error) {
	start := l.pos
	n := len(l.input)
	for l.pos < n {
		ch := l.input[l.pos]
		if isIdentCharASCII(ch) {
			l.pos++
			continue
		}
		if ch >= 0x80 {
			r, size := utf8.DecodeRuneInString(l.input[l.pos:])
			if unicode.IsLetter(r) || unicode.IsDigit(r) || r == '_' {
				l.pos += size
				continue
			}
		}
		break
	}
	val := l.input[start:l.pos]
	if canon, ok := lookupKeyword(val); ok {
		return Token{Type: TokenKeyword, Value: canon, Pos: start}, nil
	}
	return Token{Type: TokenIdent, Value: val, Pos: start}, nil
}

func (l *Lexer) peekDigit() bool {
	return l.pos+1 < len(l.input) && l.input[l.pos+1] >= '0' && l.input[l.pos+1] <= '9'
}

func isIdentStartASCII(ch byte) bool {
	return (ch >= 'a' && ch <= 'z') || (ch >= 'A' && ch <= 'Z') || ch == '_'
}

func isIdentCharASCII(ch byte) bool {
	return (ch >= 'a' && ch <= 'z') || (ch >= 'A' && ch <= 'Z') || (ch >= '0' && ch <= '9') || ch == '_'
}
