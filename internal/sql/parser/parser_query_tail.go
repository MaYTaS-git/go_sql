package parser

import "strings"

func (p *Parser) parseSelectTail(sel *SelectStmt) (Statement, error) {
	if p.cur.Type == TokenKeyword && p.cur.Value == "UNION" {
		p.nextToken()
		unionAll := false
		if p.cur.Type == TokenKeyword && p.cur.Value == "ALL" {
			unionAll = true
			p.nextToken()
		}
		nextSel, err := p.parseSelect()
		if err != nil {
			return nil, err
		}
		sel.Union = nextSel.(*SelectStmt)
		sel.UnionAll = unionAll
	}
	if p.cur.Type == TokenKeyword && p.cur.Value == "ORDER" {
		p.nextToken()
		if err := p.expectKeyword("BY"); err != nil {
			return nil, err
		}
		for {
			ordExpr, err := p.ParseExpression()
			if err != nil {
				return nil, err
			}
			desc := false
			if p.cur.Type == TokenKeyword && p.cur.Value == "DESC" {
				desc = true
				p.nextToken()
			} else if p.cur.Type == TokenKeyword && p.cur.Value == "ASC" {
				p.nextToken()
			}
			if p.cur.Type == TokenKeyword && p.cur.Value == "NULLS" {
				p.nextToken()
				if p.cur.Type == TokenKeyword && (p.cur.Value == "FIRST" || p.cur.Value == "LAST") {
					p.nextToken()
				}
			}
			sel.OrderBy = append(sel.OrderBy, OrderByItem{Expr: ordExpr, Desc: desc})
			if p.cur.Type == TokenSymbol && p.cur.Value == "," {
				p.nextToken()
				continue
			}
			break
		}
	}
	if p.cur.Type == TokenKeyword && p.cur.Value == "LIMIT" {
		p.nextToken()
		var err error
		sel.Limit, err = p.ParseExpression()
		if err != nil {
			return nil, err
		}
	}
	if p.cur.Type == TokenKeyword && p.cur.Value == "OFFSET" {
		p.nextToken()
		var err error
		sel.Offset, err = p.ParseExpression()
		if err != nil {
			return nil, err
		}
	}
	return sel, nil
}

func (p *Parser) parseOptionalAlias() string {
	if p.cur.Type == TokenKeyword && p.cur.Value == "AS" {
		p.nextToken()
		isKW := p.cur.Type == TokenKeyword
		alias, _ := p.expectIdent()
		if isKW {
			return strings.ToLower(alias)
		}
		return alias
	}
	if p.cur.Type == TokenIdent && !isReservedKeyword(p.cur.Value) {
		alias := p.cur.Value
		p.nextToken()
		return alias
	}
	return ""
}

func (p *Parser) parseOptionalTableAlias() string {
	if p.cur.Type == TokenKeyword && p.cur.Value == "AS" {
		p.nextToken()
		isKW := p.cur.Type == TokenKeyword
		alias, _ := p.expectIdent()
		if isKW {
			return strings.ToLower(alias)
		}
		return alias
	}
	if p.cur.Type == TokenIdent && !isReservedKeyword(p.cur.Value) {
		alias := p.cur.Value
		p.nextToken()
		return alias
	}
	return ""
}

func isReservedKeyword(val string) bool {
	switch strings.ToUpper(val) {
	case "WHERE", "JOIN", "INNER", "LEFT", "RIGHT", "FULL", "CROSS", "OUTER",
		"GROUP", "HAVING", "ORDER", "LIMIT", "OFFSET", "SET", "VALUES", "FROM",
		"ON", "UNION", "RETURNING", "CONFLICT":
		return true
	}
	return false
}
