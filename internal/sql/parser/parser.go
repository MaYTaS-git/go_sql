package parser

import (
	"fmt"
	"strings"
)

// Parser parses SQL token streams into AST nodes.
type Parser struct {
	lexer      *Lexer
	cur        Token
	autoParam  int
	parseError error
}

// NewParser creates a new Parser for the SQL input.
func NewParser(input string) *Parser {
	p := &Parser{
		lexer: NewLexer(input),
	}
	p.nextToken()
	return p
}

// ParseSQL parses a single SQL statement.
func ParseSQL(sql string) (Statement, error) {
	p := NewParser(sql)
	if p.parseError != nil {
		return nil, p.parseError
	}
	return p.Parse()
}

// ParseAllSQL parses one or more semicolon-separated SQL statements.
func ParseAllSQL(sql string) ([]Statement, error) {
	p := NewParser(sql)
	if p.parseError != nil {
		return nil, p.parseError
	}
	var stmts []Statement
	for {
		for p.cur.Type == TokenSymbol && p.cur.Value == ";" {
			p.nextToken()
		}
		if p.cur.Type == TokenEOF {
			break
		}
		stmt, err := p.Parse()
		if err != nil {
			return nil, err
		}
		stmts = append(stmts, stmt)
		if p.cur.Type == TokenSymbol && p.cur.Value == ";" {
			p.nextToken()
			continue
		}
		if p.cur.Type == TokenEOF {
			break
		}
		return nil, fmt.Errorf("unexpected trailing token %q", p.cur.Value)
	}
	return stmts, nil
}

func (p *Parser) nextToken() {
	tok, err := p.lexer.NextToken()
	if err != nil && p.parseError == nil {
		p.parseError = err
	}
	p.cur = tok
}

func (p *Parser) expectKeyword(kw string) error {
	if p.cur.Type != TokenKeyword || !strings.EqualFold(p.cur.Value, kw) {
		return fmt.Errorf("expected keyword %q, got %q", kw, p.cur.Value)
	}
	p.nextToken()
	return nil
}

func (p *Parser) expectSymbol(sym string) error {
	if p.cur.Type != TokenSymbol || p.cur.Value != sym {
		return fmt.Errorf("expected symbol %q, got %q", sym, p.cur.Value)
	}
	p.nextToken()
	return nil
}

func (p *Parser) expectIdent() (string, error) {
	if p.cur.Type != TokenIdent && p.cur.Type != TokenKeyword {
		return "", fmt.Errorf("expected identifier, got %q", p.cur.Value)
	}
	val := p.cur.Value
	p.nextToken()
	return val, nil
}

func (p *Parser) parseQualifiedName() (string, string, error) {
	first, err := p.expectIdent()
	if err != nil {
		return "", "", err
	}
	if p.cur.Type == TokenSymbol && p.cur.Value == "." {
		p.nextToken()
		second, err := p.expectIdent()
		if err != nil {
			return "", "", err
		}
		return first, second, nil
	}
	return "", first, nil
}

// Parse parses a single statement starting at p.cur.
func (p *Parser) Parse() (Statement, error) {
	if p.parseError != nil {
		return nil, p.parseError
	}
	if p.cur.Type == TokenEOF {
		return nil, fmt.Errorf("empty statement")
	}

	if p.cur.Type == TokenKeyword {
		switch p.cur.Value {
		case "CREATE":
			return p.parseCreate()
		case "DROP":
			return p.parseDrop()
		case "ALTER":
			return p.parseAlter()
		case "TRUNCATE":
			return p.parseTruncate()
		case "INSERT":
			return p.parseInsert()
		case "SELECT", "WITH":
			return p.parseSelectWithCTE()
		case "UPDATE":
			return p.parseUpdate()
		case "DELETE":
			return p.parseDelete()
		case "BEGIN", "START":
			return p.parseTxn("BEGIN")
		case "COMMIT":
			return p.parseTxn("COMMIT")
		case "ROLLBACK":
			return p.parseRollback()
		case "SAVEPOINT":
			return p.parseSavepoint()
		case "RELEASE":
			return p.parseReleaseSavepoint()
		case "SET":
			return p.parseSet()
		case "SHOW":
			return p.parseShow()
		case "EXPLAIN":
			return p.parseExplain()
		case "DISCARD", "DEALLOCATE":
			return p.parseNoOp()
		case "COPY":
			return p.parseCopy()
		}
	}

	if p.cur.Type == TokenIdent && strings.EqualFold(p.cur.Value, "ANALYZE") {
		return p.parseAnalyze()
	}

	if p.cur.Type == TokenSymbol && p.cur.Value == "(" {
		return p.parseSelectWithCTE()
	}

	return nil, fmt.Errorf("unsupported or unexpected statement starting with %q", p.cur.Value)
}

func (p *Parser) parseInsert() (Statement, error) {
	p.nextToken() // skip INSERT
	if err := p.expectKeyword("INTO"); err != nil {
		return nil, err
	}

	schema, tblName, err := p.parseQualifiedName()
	if err != nil {
		return nil, err
	}

	var cols []string
	if p.cur.Type == TokenIdent && strings.EqualFold(p.cur.Value, "ANALYZE") {
		return p.parseAnalyze()
	}

	if p.cur.Type == TokenSymbol && p.cur.Value == "(" {
		p.nextToken()
		for {
			c, err := p.expectIdent()
			if err != nil {
				return nil, err
			}
			cols = append(cols, c)
			if p.cur.Type == TokenSymbol && p.cur.Value == "," {
				p.nextToken()
				continue
			}
			break
		}
		if err := p.expectSymbol(")"); err != nil {
			return nil, err
		}
	}

	if err := p.expectKeyword("VALUES"); err != nil {
		return nil, err
	}

	var allValues [][]Expression
	for {
		if err := p.expectSymbol("("); err != nil {
			return nil, err
		}
		var rowValues []Expression
		for {
			val, err := p.ParseExpression()
			if err != nil {
				return nil, err
			}
			rowValues = append(rowValues, val)
			if p.cur.Type == TokenSymbol && p.cur.Value == "," {
				p.nextToken()
				continue
			}
			break
		}
		if err := p.expectSymbol(")"); err != nil {
			return nil, err
		}
		allValues = append(allValues, rowValues)
		if p.cur.Type == TokenSymbol && p.cur.Value == "," {
			p.nextToken()
			continue
		}
		break
	}

	var upsert *UpsertClause
	if p.cur.Type == TokenKeyword && p.cur.Value == "ON" {
		upsert, err = p.parseOnConflict()
		if err != nil {
			return nil, err
		}
	}

	returning, err := p.parseOptionalReturning()
	if err != nil {
		return nil, err
	}

	return &InsertStmt{
		Schema:     schema,
		TableName:  tblName,
		Columns:    cols,
		Values:     allValues,
		OnConflict: upsert,
		Returning:  returning,
	}, nil
}
