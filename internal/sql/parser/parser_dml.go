package parser

import "strings"

func (p *Parser) parseUpdate() (Statement, error) {
	p.nextToken() // skip UPDATE
	schema, tblName, err := p.parseQualifiedName()
	if err != nil {
		return nil, err
	}
	if err := p.expectKeyword("SET"); err != nil {
		return nil, err
	}
	assignments, err := p.parseAssignments()
	if err != nil {
		return nil, err
	}
	var whereExpr Expression
	if p.cur.Type == TokenKeyword && p.cur.Value == "WHERE" {
		p.nextToken()
		whereExpr, err = p.ParseExpression()
		if err != nil {
			return nil, err
		}
	}
	returning, err := p.parseOptionalReturning()
	if err != nil {
		return nil, err
	}
	return &UpdateStmt{Schema: schema, TableName: tblName, Assignments: assignments, Where: whereExpr, Returning: returning}, nil
}

func (p *Parser) parseAssignments() ([]Assignment, error) {
	var assignments []Assignment
	for {
		colName, err := p.expectIdent()
		if err != nil {
			return nil, err
		}
		if err := p.expectSymbol("="); err != nil {
			return nil, err
		}
		valExpr, err := p.ParseExpression()
		if err != nil {
			return nil, err
		}
		assignments = append(assignments, Assignment{Column: strings.ToLower(colName), Value: valExpr})
		if p.cur.Type == TokenSymbol && p.cur.Value == "," {
			p.nextToken()
			continue
		}
		break
	}
	return assignments, nil
}

func (p *Parser) parseDelete() (Statement, error) {
	p.nextToken() // skip DELETE
	if p.cur.Type == TokenKeyword && p.cur.Value == "FROM" {
		p.nextToken()
	}
	schema, tblName, err := p.parseQualifiedName()
	if err != nil {
		return nil, err
	}
	var whereExpr Expression
	if p.cur.Type == TokenKeyword && p.cur.Value == "WHERE" {
		p.nextToken()
		whereExpr, err = p.ParseExpression()
		if err != nil {
			return nil, err
		}
	}
	returning, err := p.parseOptionalReturning()
	if err != nil {
		return nil, err
	}
	return &DeleteStmt{Schema: schema, TableName: tblName, Where: whereExpr, Returning: returning}, nil
}

func (p *Parser) parseOptionalReturning() ([]SelectItem, error) {
	if !(p.cur.Type == TokenKeyword && p.cur.Value == "RETURNING") {
		return nil, nil
	}
	p.nextToken()
	var items []SelectItem
	for {
		if p.cur.Type == TokenSymbol && p.cur.Value == "*" {
			items = append(items, SelectItem{IsAll: true})
			p.nextToken()
		} else {
			expr, err := p.ParseExpression()
			if err != nil {
				return nil, err
			}
			items = append(items, SelectItem{Expr: expr, Alias: p.parseOptionalAlias()})
		}
		if p.cur.Type == TokenSymbol && p.cur.Value == "," {
			p.nextToken()
			continue
		}
		break
	}
	return items, nil
}

func (p *Parser) parseOnConflict() (*UpsertClause, error) {
	p.nextToken() // ON
	if err := p.expectKeyword("CONFLICT"); err != nil {
		return nil, err
	}
	u := &UpsertClause{}
	if p.cur.Type == TokenSymbol && p.cur.Value == "(" {
		p.nextToken()
		for {
			c, err := p.expectIdent()
			if err != nil {
				return nil, err
			}
			u.TargetCols = append(u.TargetCols, c)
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
	if err := p.expectKeyword("DO"); err != nil {
		return nil, err
	}
	if p.cur.Type == TokenKeyword && p.cur.Value == "NOTHING" {
		p.nextToken()
		u.DoNothing = true
		return u, nil
	}
	if err := p.expectKeyword("UPDATE"); err != nil {
		return nil, err
	}
	if err := p.expectKeyword("SET"); err != nil {
		return nil, err
	}
	assigns, err := p.parseAssignments()
	if err != nil {
		return nil, err
	}
	u.Assignments = assigns
	return u, nil
}
