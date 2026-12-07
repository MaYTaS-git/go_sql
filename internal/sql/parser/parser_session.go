package parser

import (
	"fmt"
	"strings"
)

func (p *Parser) parseIfNotExists() bool {
	if p.cur.Type == TokenKeyword && p.cur.Value == "IF" {
		p.nextToken()
		_ = p.expectKeyword("NOT")
		_ = p.expectKeyword("EXISTS")
		return true
	}
	return false
}

func (p *Parser) parseIfExists() bool {
	if p.cur.Type == TokenKeyword && p.cur.Value == "IF" {
		p.nextToken()
		_ = p.expectKeyword("EXISTS")
		return true
	}
	return false
}

func (p *Parser) parseDrop() (Statement, error) {
	p.nextToken() // skip DROP
	if p.cur.Type == TokenKeyword && p.cur.Value == "DATABASE" {
		p.nextToken()
		ifExists := p.parseIfExists()
		name, err := p.expectIdent()
		if err != nil {
			return nil, err
		}
		return &DropDatabaseStmt{DatabaseName: name, IfExists: ifExists}, nil
	}
	if p.cur.Type == TokenKeyword && p.cur.Value == "INDEX" {
		p.nextToken()
		ifExists := p.parseIfExists()
		name, err := p.expectIdent()
		if err != nil {
			return nil, err
		}
		return &DropIndexStmt{IndexName: name, IfExists: ifExists}, nil
	}
	if err := p.expectKeyword("TABLE"); err != nil {
		return nil, err
	}
	ifExists := p.parseIfExists()
	schema, name, err := p.parseQualifiedName()
	if err != nil {
		return nil, err
	}
	return &DropTableStmt{Schema: schema, TableName: name, IfExists: ifExists}, nil
}

func (p *Parser) parseAlter() (Statement, error) {
	p.nextToken() // skip ALTER
	if err := p.expectKeyword("TABLE"); err != nil {
		return nil, err
	}
	_, tblName, err := p.parseQualifiedName()
	if err != nil {
		return nil, err
	}
	if p.cur.Type == TokenKeyword && p.cur.Value == "ADD" {
		p.nextToken()
		if p.cur.Type == TokenKeyword && p.cur.Value == "COLUMN" {
			p.nextToken()
		}
		col, err := p.parseColumnDef()
		if err != nil {
			return nil, err
		}
		return &AlterTableStmt{TableName: tblName, Action: "ADD_COLUMN", Column: col}, nil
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
		return &AlterTableStmt{TableName: tblName, Action: "DROP_COLUMN", DropColumnName: colName}, nil
	}
	return nil, fmt.Errorf("unsupported ALTER TABLE action: %q", p.cur.Value)
}

func (p *Parser) parseTruncate() (Statement, error) {
	p.nextToken() // skip TRUNCATE
	if p.cur.Type == TokenKeyword && p.cur.Value == "TABLE" {
		p.nextToken()
	}
	schema, name, err := p.parseQualifiedName()
	if err != nil {
		return nil, err
	}
	return &TruncateStmt{Schema: schema, TableName: name}, nil
}

func (p *Parser) parseTxn(action string) (Statement, error) {
	p.nextToken()
	for p.cur.Type != TokenEOF && !(p.cur.Type == TokenSymbol && p.cur.Value == ";") {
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
	for p.cur.Type != TokenEOF && !(p.cur.Type == TokenSymbol && p.cur.Value == ";") {
		p.nextToken()
	}
	return &TxnStmt{Action: "ROLLBACK"}, nil
}

func (p *Parser) parseSavepoint() (Statement, error) {
	p.nextToken()
	name, err := p.expectIdent()
	if err != nil {
		return nil, err
	}
	return &TxnStmt{Action: "SAVEPOINT", Name: name}, nil
}

func (p *Parser) parseReleaseSavepoint() (Statement, error) {
	p.nextToken()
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
	var tokens []string
	for p.cur.Type != TokenEOF && !(p.cur.Type == TokenSymbol && p.cur.Value == ";") {
		tokens = append(tokens, p.cur.Value)
		p.nextToken()
	}
	if len(tokens) == 0 {
		return &SetStmt{}, nil
	}
	name := strings.ToLower(tokens[0])
	val := ""
	if len(tokens) >= 2 {
		if tokens[1] == "=" || strings.EqualFold(tokens[1], "TO") {
			val = strings.Join(tokens[2:], " ")
		} else {
			val = strings.Join(tokens[1:], " ")
		}
	}
	return &SetStmt{Name: name, Value: val}, nil
}

func (p *Parser) parseShow() (Statement, error) {
	p.nextToken() // skip SHOW
	var parts []string
	for p.cur.Type != TokenEOF && !(p.cur.Type == TokenSymbol && p.cur.Value == ";") {
		parts = append(parts, strings.ToLower(p.cur.Value))
		p.nextToken()
	}
	return &ShowStmt{Target: strings.Join(parts, " ")}, nil
}

func (p *Parser) parseExplain() (Statement, error) {
	p.nextToken()
	analyze := false
	if p.cur.Type == TokenIdent && strings.EqualFold(p.cur.Value, "ANALYZE") {
		analyze = true
		p.nextToken()
	}
	inner, err := p.Parse()
	if err != nil {
		return nil, err
	}
	return &ExplainStmt{Analyze: analyze, Inner: inner}, nil
}

func (p *Parser) parseNoOp() (Statement, error) {
	tag := strings.ToUpper(p.cur.Value)
	for p.cur.Type != TokenEOF && !(p.cur.Type == TokenSymbol && p.cur.Value == ";") {
		p.nextToken()
	}
	return &NoOpStmt{Tag: tag}, nil
}

func (p *Parser) parseDeallocate() (Statement, error) {
	p.nextToken() // DEALLOCATE
	if (p.cur.Type == TokenKeyword || p.cur.Type == TokenIdent) && strings.EqualFold(p.cur.Value, "PREPARE") {
		p.nextToken()
	}
	if p.cur.Type == TokenKeyword && strings.EqualFold(p.cur.Value, "ALL") {
		p.nextToken()
		return &DeallocateStmt{All: true}, nil
	}
	if p.cur.Type == TokenEOF || (p.cur.Type == TokenSymbol && p.cur.Value == ";") {
		return nil, fmt.Errorf("syntax error at or near end of DEALLOCATE: expected statement name or ALL")
	}
	name := p.cur.Value
	p.nextToken()
	return &DeallocateStmt{Name: name}, nil
}

func (p *Parser) parseOptionalShardBy() ([]string, error) {
	if !((p.cur.Type == TokenIdent || p.cur.Type == TokenKeyword) && strings.EqualFold(p.cur.Value, "SHARD")) {
		return nil, nil
	}
	p.nextToken()
	if err := p.expectKeyword("BY"); err != nil {
		return nil, err
	}
	if p.cur.Type == TokenSymbol && p.cur.Value == "(" {
		return p.parseIdentListParens()
	}
	c, err := p.expectIdent()
	if err != nil {
		return nil, err
	}
	return []string{c}, nil
}

func (p *Parser) parseCopy() (Statement, error) {
	p.nextToken() // COPY
	_, tbl, err := p.parseQualifiedName()
	if err != nil {
		return nil, err
	}
	var cols []string
	if p.cur.Type == TokenSymbol && p.cur.Value == "(" {
		cols, err = p.parseIdentListParens()
		if err != nil {
			return nil, err
		}
	}
	fromStdin := false
	if p.cur.Type == TokenKeyword && p.cur.Value == "FROM" {
		fromStdin = true
		p.nextToken()
		if p.cur.Type == TokenKeyword && p.cur.Value == "STDIN" {
			p.nextToken()
		}
	}
	delim := "\t"
	for p.cur.Type != TokenEOF && !(p.cur.Type == TokenSymbol && p.cur.Value == ";") {
		if strings.EqualFold(p.cur.Value, "CSV") {
			delim = ","
		} else if strings.EqualFold(p.cur.Value, "DELIMITER") {
			p.nextToken()
			if p.cur.Type == TokenString && len(p.cur.Value) > 0 {
				delim = p.cur.Value
			}
		}
		p.nextToken()
	}
	return &CopyStmt{TableName: tbl, Columns: cols, FromStdin: fromStdin, Delimiter: delim}, nil
}

func (p *Parser) parseAnalyze() (Statement, error) {
	p.nextToken() // ANALYZE
	if p.cur.Type == TokenEOF || (p.cur.Type == TokenSymbol && p.cur.Value == ";") {
		return &AnalyzeStmt{}, nil
	}
	schema, tbl, err := p.parseQualifiedName()
	if err != nil {
		return nil, err
	}
	return &AnalyzeStmt{Schema: schema, TableName: tbl}, nil
}
