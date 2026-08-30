package parser

import (
	"fmt"
	"strings"
)

// Parser parses SQL token streams into AST nodes.
type Parser struct {
	lexer *Lexer
	cur   Token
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
	return p.Parse()
}

func (p *Parser) nextToken() {
	tok, _ := p.lexer.NextToken()
	p.cur = tok
}

func (p *Parser) expectKeyword(kw string) error {
	if p.cur.Type != TokenKeyword || strings.ToUpper(p.cur.Value) != strings.ToUpper(kw) {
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

// Parse parses the statement.
func (p *Parser) Parse() (Statement, error) {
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
		case "INSERT":
			return p.parseInsert()
		case "SELECT":
			return p.parseSelect()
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
		}
	}

	return nil, fmt.Errorf("unsupported or unexpected statement starting with %q", p.cur.Value)
}

func (p *Parser) parseCreate() (Statement, error) {
	p.nextToken() // skip CREATE

	isUnique := false
	if p.cur.Type == TokenKeyword && p.cur.Value == "UNIQUE" {
		isUnique = true
		p.nextToken()
	}

	if p.cur.Type == TokenKeyword && p.cur.Value == "INDEX" {
		p.nextToken() // skip INDEX
		idxName, err := p.expectIdent()
		if err != nil {
			return nil, err
		}
		if err := p.expectKeyword("ON"); err != nil {
			return nil, err
		}
		tblName, err := p.expectIdent()
		if err != nil {
			return nil, err
		}
		if err := p.expectSymbol("("); err != nil {
			return nil, err
		}
		var cols []string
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
		return &CreateIndexStmt{IndexName: idxName, TableName: tblName, Columns: cols, IsUnique: isUnique}, nil
	}

	if err := p.expectKeyword("TABLE"); err != nil {
		return nil, err
	}

	ifNotExists := false
	if p.cur.Type == TokenKeyword && p.cur.Value == "IF" {
		p.nextToken()
		if err := p.expectKeyword("NOT"); err != nil {
			return nil, err
		}
		if err := p.expectKeyword("EXISTS"); err != nil {
			return nil, err
		}
		ifNotExists = true
	}

	tblName, err := p.expectIdent()
	if err != nil {
		return nil, err
	}

	if err := p.expectSymbol("("); err != nil {
		return nil, err
	}

	var cols []ColumnDef
	for {
		colName, err := p.expectIdent()
		if err != nil {
			return nil, err
		}

		typeTok, err := p.expectIdent()
		if err != nil {
			return nil, err
		}
		typeStr := typeTok
		// Optional length e.g. VARCHAR(255) or VECTOR(1536)
		if p.cur.Type == TokenSymbol && p.cur.Value == "(" {
			p.nextToken()
			if p.cur.Type == TokenNumber {
				typeStr += "(" + p.cur.Value + ")"
				p.nextToken()
			}
			if err := p.expectSymbol(")"); err != nil {
				return nil, err
			}
		}

		col := ColumnDef{Name: colName, Type: typeStr, Nullable: true}

		for p.cur.Type == TokenKeyword {
			if p.cur.Value == "PRIMARY" {
				p.nextToken()
				if err := p.expectKeyword("KEY"); err != nil {
					return nil, err
				}
				col.IsPrimaryKey = true
				col.Nullable = false
			} else if p.cur.Value == "NOT" {
				p.nextToken()
				if err := p.expectKeyword("NULL"); err != nil {
					return nil, err
				}
				col.Nullable = false
			} else if p.cur.Value == "NULL" {
				p.nextToken()
				col.Nullable = true
			} else {
				break
			}
		}

		cols = append(cols, col)

		if p.cur.Type == TokenSymbol && p.cur.Value == "," {
			p.nextToken()
			continue
		}
		break
	}

	if err := p.expectSymbol(")"); err != nil {
		return nil, err
	}

	return &CreateTableStmt{
		TableName:   tblName,
		IfNotExists: ifNotExists,
		Columns:     cols,
	}, nil
}

func (p *Parser) parseDrop() (Statement, error) {
	p.nextToken() // skip DROP

	if p.cur.Type == TokenKeyword && p.cur.Value == "INDEX" {
		p.nextToken() // skip INDEX
		ifExists := false
		if p.cur.Type == TokenKeyword && p.cur.Value == "IF" {
			p.nextToken()
			if err := p.expectKeyword("EXISTS"); err != nil {
				return nil, err
			}
			ifExists = true
		}
		name, err := p.expectIdent()
		if err != nil {
			return nil, err
		}
		return &DropIndexStmt{IndexName: name, IfExists: ifExists}, nil
	}

	if err := p.expectKeyword("TABLE"); err != nil {
		return nil, err
	}

	ifExists := false
	if p.cur.Type == TokenKeyword && p.cur.Value == "IF" {
		p.nextToken()
		if err := p.expectKeyword("EXISTS"); err != nil {
			return nil, err
		}
		ifExists = true
	}

	name, err := p.expectIdent()
	if err != nil {
		return nil, err
	}

	return &DropTableStmt{TableName: name, IfExists: ifExists}, nil
}

func (p *Parser) parseAlter() (Statement, error) {
	p.nextToken() // skip ALTER
	if err := p.expectKeyword("TABLE"); err != nil {
		return nil, err
	}
	tblName, err := p.expectIdent()
	if err != nil {
		return nil, err
	}

	if p.cur.Type == TokenKeyword && p.cur.Value == "ADD" {
		p.nextToken()
		if p.cur.Type == TokenKeyword && p.cur.Value == "COLUMN" {
			p.nextToken()
		}
		colName, err := p.expectIdent()
		if err != nil {
			return nil, err
		}
		typeTok, err := p.expectIdent()
		if err != nil {
			return nil, err
		}
		return &AlterTableStmt{
			TableName: tblName,
			Action:    "ADD_COLUMN",
			Column:    ColumnDef{Name: colName, Type: typeTok, Nullable: true},
		}, nil
	}

	if p.cur.Type == TokenKeyword && p.cur.Value == "DROP" {
		p.nextToken()
		if p.cur.Type == TokenKeyword && p.cur.Value == "COLUMN" {
			p.nextToken()
		}
		colName, err := p.expectIdent()
		if err != nil {
			return nil, err
		}
		return &AlterTableStmt{
			TableName:      tblName,
			Action:         "DROP_COLUMN",
			DropColumnName: colName,
		}, nil
	}

	return nil, fmt.Errorf("unsupported ALTER TABLE action: %q", p.cur.Value)
}

func (p *Parser) parseInsert() (Statement, error) {
	p.nextToken() // skip INSERT
	if err := p.expectKeyword("INTO"); err != nil {
		return nil, err
	}

	tblName, err := p.expectIdent()
	if err != nil {
		return nil, err
	}

	var cols []string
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

	return &InsertStmt{TableName: tblName, Columns: cols, Values: allValues}, nil
}

func (p *Parser) parseTxn(action string) (Statement, error) {
	p.nextToken()
	if p.cur.Type == TokenKeyword && p.cur.Value == "TRANSACTION" {
		p.nextToken()
	}
	return &TxnStmt{Action: action}, nil
}

func (p *Parser) parseRollback() (Statement, error) {
	p.nextToken() // skip ROLLBACK
	if p.cur.Type == TokenKeyword && p.cur.Value == "TO" {
		p.nextToken()
		if p.cur.Type == TokenKeyword && p.cur.Value == "SAVEPOINT" {
			p.nextToken()
		}
		name, err := p.expectIdent()
		if err != nil {
			return nil, err
		}
		return &TxnStmt{Action: "ROLLBACK_TO", Name: name}, nil
	}
	return &TxnStmt{Action: "ROLLBACK"}, nil
}

func (p *Parser) parseSavepoint() (Statement, error) {
	p.nextToken() // skip SAVEPOINT
	name, err := p.expectIdent()
	if err != nil {
		return nil, err
	}
	return &TxnStmt{Action: "SAVEPOINT", Name: name}, nil
}

func (p *Parser) parseReleaseSavepoint() (Statement, error) {
	p.nextToken() // skip RELEASE
	if p.cur.Type == TokenKeyword && p.cur.Value == "SAVEPOINT" {
		p.nextToken()
	}
	name, err := p.expectIdent()
	if err != nil {
		return nil, err
	}
	return &TxnStmt{Action: "RELEASE", Name: name}, nil
}

func (p *Parser) parseSet() (Statement, error) {
	p.nextToken() // skip SET
	name, err := p.expectIdent()
	if err != nil {
		return nil, err
	}
	if p.cur.Type == TokenSymbol && (p.cur.Value == "=" || p.cur.Value == "TO") {
		p.nextToken()
	} else if p.cur.Type == TokenKeyword && p.cur.Value == "TO" {
		p.nextToken()
	}
	val := p.cur.Value
	p.nextToken()
	return &SetStmt{Name: name, Value: val}, nil
}

func (p *Parser) parseShow() (Statement, error) {
	p.nextToken() // skip SHOW
	target, err := p.expectIdent()
	if err != nil {
		return nil, err
	}
	return &ShowStmt{Target: target}, nil
}
