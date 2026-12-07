package parser

import (
	"fmt"
	"strings"
)

func (p *Parser) parseCreate() (Statement, error) {
	p.nextToken() // skip CREATE

	if p.cur.Type == TokenKeyword && p.cur.Value == "DATABASE" {
		p.nextToken()
		ifNotExists := p.parseIfNotExists()
		name, err := p.expectIdent()
		if err != nil {
			return nil, err
		}
		return &CreateDatabaseStmt{DatabaseName: name, IfNotExists: ifNotExists}, nil
	}

	isUnique := false
	if p.cur.Type == TokenKeyword && p.cur.Value == "UNIQUE" {
		isUnique = true
		p.nextToken()
	}
	if p.cur.Type == TokenKeyword && p.cur.Value == "INDEX" {
		return p.parseCreateIndex(isUnique)
	}
	if err := p.expectKeyword("TABLE"); err != nil {
		return nil, err
	}

	ifNotExists := p.parseIfNotExists()
	schema, tblName, err := p.parseQualifiedName()
	if err != nil {
		return nil, err
	}
	if err := p.expectSymbol("("); err != nil {
		return nil, err
	}

	var cols []ColumnDef
	var tablePKs []string
	for {
		if p.cur.Type == TokenKeyword && (p.cur.Value == "CONSTRAINT" || p.cur.Value == "PRIMARY" || p.cur.Value == "UNIQUE" || p.cur.Value == "FOREIGN" || p.cur.Value == "CHECK") {
			pks, err := p.parseTableConstraint()
			if err != nil {
				return nil, err
			}
			tablePKs = append(tablePKs, pks...)
		} else {
			col, err := p.parseColumnDef()
			if err != nil {
				return nil, err
			}
			cols = append(cols, col)
		}
		if p.cur.Type == TokenSymbol && p.cur.Value == "," {
			p.nextToken()
			continue
		}
		break
	}
	if err := p.expectSymbol(")"); err != nil {
		return nil, err
	}

	for _, pkName := range tablePKs {
		for i := range cols {
			if strings.EqualFold(cols[i].Name, pkName) {
				cols[i].IsPrimaryKey = true
				cols[i].Nullable = false
			}
		}
	}

	shardBy, err := p.parseOptionalShardBy()
	if err != nil {
		return nil, err
	}

	return &CreateTableStmt{
		Schema:      schema,
		TableName:   tblName,
		IfNotExists: ifNotExists,
		Columns:     cols,
		PrimaryKeys: tablePKs,
		ShardBy:     shardBy,
	}, nil
}

func (p *Parser) parseCreateIndex(isUnique bool) (Statement, error) {
	p.nextToken() // skip INDEX
	ifNotExists := p.parseIfNotExists()
	idxName, err := p.expectIdent()
	if err != nil {
		return nil, err
	}
	if err := p.expectKeyword("ON"); err != nil {
		return nil, err
	}
	_, tblName, err := p.parseQualifiedName()
	if err != nil {
		return nil, err
	}
	using := ""
	if p.cur.Type == TokenKeyword && p.cur.Value == "USING" {
		p.nextToken()
		using, _ = p.expectIdent()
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
		for p.cur.Type == TokenKeyword && (p.cur.Value == "ASC" || p.cur.Value == "DESC") {
			p.nextToken()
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
	return &CreateIndexStmt{IndexName: idxName, TableName: tblName, Columns: cols, IsUnique: isUnique, IfNotExists: ifNotExists, Using: using}, nil
}

func (p *Parser) parseColumnDef() (ColumnDef, error) {
	colName, err := p.expectIdent()
	if err != nil {
		return ColumnDef{}, err
	}
	typeStr, err := p.parseDataType()
	if err != nil {
		return ColumnDef{}, err
	}
	upperType := strings.ToUpper(typeStr)
	isSerial := upperType == "SERIAL" || upperType == "BIGSERIAL" || upperType == "SMALLSERIAL"
	col := ColumnDef{Name: colName, Type: typeStr, Nullable: !isSerial, IsSerial: isSerial}

	for p.cur.Type == TokenKeyword {
		switch p.cur.Value {
		case "PRIMARY":
			p.nextToken()
			if err := p.expectKeyword("KEY"); err != nil {
				return ColumnDef{}, err
			}
			col.IsPrimaryKey = true
			col.Nullable = false
		case "NOT":
			p.nextToken()
			if err := p.expectKeyword("NULL"); err != nil {
				return ColumnDef{}, err
			}
			col.Nullable = false
		case "NULL":
			p.nextToken()
			col.Nullable = true
		case "UNIQUE":
			p.nextToken()
			col.IsUnique = true
		case "DEFAULT":
			p.nextToken()
			defExpr, err := p.parsePrimaryExpr()
			if err != nil {
				return ColumnDef{}, err
			}
			col.DefaultValue = defExpr
		case "REFERENCES":
			p.skipParenOrClause()
		default:
			return col, nil
		}
	}
	return col, nil
}

func (p *Parser) parseDataType() (string, error) {
	first, err := p.expectIdent()
	if err != nil {
		return "", err
	}
	upper := strings.ToUpper(first)
	if upper == "DOUBLE" && p.cur.Type == TokenIdent && strings.EqualFold(p.cur.Value, "PRECISION") {
		p.nextToken()
		upper = "DOUBLE PRECISION"
	} else if upper == "CHARACTER" && p.cur.Type == TokenIdent && strings.EqualFold(p.cur.Value, "VARYING") {
		p.nextToken()
		upper = "CHARACTER VARYING"
	} else if (upper == "TIMESTAMP" || upper == "TIME") && p.cur.Type == TokenKeyword && p.cur.Value == "WITH" {
		p.nextToken()
		_, _ = p.expectIdent()
		_, _ = p.expectIdent()
		upper += " WITH TIME ZONE"
	} else if (upper == "TIMESTAMP" || upper == "TIME") && p.cur.Type == TokenIdent && strings.EqualFold(p.cur.Value, "WITHOUT") {
		p.nextToken()
		_, _ = p.expectIdent()
		_, _ = p.expectIdent()
		upper += " WITHOUT TIME ZONE"
	}
	if p.cur.Type == TokenSymbol && p.cur.Value == "(" {
		p.nextToken()
		var parts []string
		for !(p.cur.Type == TokenSymbol && p.cur.Value == ")") && p.cur.Type != TokenEOF {
			parts = append(parts, p.cur.Value)
			p.nextToken()
		}
		if err := p.expectSymbol(")"); err != nil {
			return "", err
		}
		upper += "(" + strings.Join(parts, "") + ")"
	}
	if p.cur.Type == TokenSymbol && p.cur.Value == "[" {
		p.nextToken()
		_ = p.expectSymbol("]")
		upper += "[]"
	}
	return upper, nil
}

func (p *Parser) parseTableConstraint() ([]string, error) {
	if p.cur.Type == TokenKeyword && p.cur.Value == "CONSTRAINT" {
		p.nextToken()
		_, _ = p.expectIdent()
	}
	if p.cur.Type == TokenKeyword && p.cur.Value == "PRIMARY" {
		p.nextToken()
		if err := p.expectKeyword("KEY"); err != nil {
			return nil, err
		}
		return p.parseIdentListParens()
	}
	if p.cur.Type == TokenKeyword && p.cur.Value == "UNIQUE" {
		p.nextToken()
		_, err := p.parseIdentListParens()
		return nil, err
	}
	if p.cur.Type == TokenKeyword && (p.cur.Value == "FOREIGN" || p.cur.Value == "CHECK") {
		p.skipParenOrClause()
		return nil, nil
	}
	return nil, fmt.Errorf("unexpected table constraint %q", p.cur.Value)
}

func (p *Parser) parseIdentListParens() ([]string, error) {
	if err := p.expectSymbol("("); err != nil {
		return nil, err
	}
	var res []string
	for {
		c, err := p.expectIdent()
		if err != nil {
			return nil, err
		}
		res = append(res, c)
		if p.cur.Type == TokenSymbol && p.cur.Value == "," {
			p.nextToken()
			continue
		}
		break
	}
	if err := p.expectSymbol(")"); err != nil {
		return nil, err
	}
	return res, nil
}

func (p *Parser) skipParenOrClause() {
	depth := 0
	for p.cur.Type != TokenEOF {
		if p.cur.Type == TokenSymbol && p.cur.Value == "(" {
			depth++
			p.nextToken()
			continue
		}
		if p.cur.Type == TokenSymbol && p.cur.Value == ")" {
			if depth == 0 {
				return
			}
			depth--
			p.nextToken()
			continue
		}
		if depth == 0 && p.cur.Type == TokenSymbol && (p.cur.Value == "," || p.cur.Value == ";") {
			return
		}
		p.nextToken()
	}
}
