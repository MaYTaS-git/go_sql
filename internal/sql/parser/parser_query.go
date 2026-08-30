package parser

import (
	"strings"
)

func (p *Parser) parseSelect() (Statement, error) {
	p.nextToken() // skip SELECT

	distinct := false
	if p.cur.Type == TokenKeyword && p.cur.Value == "DISTINCT" {
		distinct = true
		p.nextToken()
	}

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
			alias := ""
			if p.cur.Type == TokenKeyword && p.cur.Value == "AS" {
				p.nextToken()
				alias, err = p.expectIdent()
				if err != nil {
					return nil, err
				}
			} else if p.cur.Type == TokenIdent && !isReservedKeyword(p.cur.Value) {
				alias = p.cur.Value
				p.nextToken()
			}
			items = append(items, SelectItem{Expr: expr, Alias: alias})
		}

		if p.cur.Type == TokenSymbol && p.cur.Value == "," {
			p.nextToken()
			continue
		}
		break
	}

	fromTable := ""
	fromAlias := ""
	if p.cur.Type == TokenKeyword && p.cur.Value == "FROM" {
		p.nextToken()
		var err error
		fromTable, err = p.expectIdent()
		if err != nil {
			return nil, err
		}
		if p.cur.Type == TokenKeyword && p.cur.Value == "AS" {
			p.nextToken()
			fromAlias, _ = p.expectIdent()
		} else if p.cur.Type == TokenIdent && !isReservedKeyword(p.cur.Value) {
			fromAlias = p.cur.Value
			p.nextToken()
		}
	}

	// Parse JOIN clauses: [INNER | LEFT | RIGHT | CROSS] JOIN table [AS alias] ON expr
	var joins []JoinClause
	for {
		joinType := "INNER"
		if p.cur.Type == TokenKeyword && (p.cur.Value == "INNER" || p.cur.Value == "LEFT" || p.cur.Value == "RIGHT" || p.cur.Value == "CROSS") {
			joinType = p.cur.Value
			p.nextToken()
			if p.cur.Type == TokenKeyword && p.cur.Value == "OUTER" {
				p.nextToken()
			}
		}

		if p.cur.Type == TokenKeyword && p.cur.Value == "JOIN" {
			p.nextToken()
			jTable, err := p.expectIdent()
			if err != nil {
				return nil, err
			}
			jAlias := ""
			if p.cur.Type == TokenKeyword && p.cur.Value == "AS" {
				p.nextToken()
				jAlias, _ = p.expectIdent()
			} else if p.cur.Type == TokenIdent && !isReservedKeyword(p.cur.Value) {
				jAlias = p.cur.Value
				p.nextToken()
			}

			var onExpr Expression
			if p.cur.Type == TokenKeyword && p.cur.Value == "ON" {
				p.nextToken()
				onExpr, err = p.ParseExpression()
				if err != nil {
					return nil, err
				}
			}

			joins = append(joins, JoinClause{
				Type:  joinType,
				Table: jTable,
				Alias: jAlias,
				On:    onExpr,
			})
			continue
		}
		break
	}

	var whereExpr Expression
	if p.cur.Type == TokenKeyword && p.cur.Value == "WHERE" {
		p.nextToken()
		var err error
		whereExpr, err = p.ParseExpression()
		if err != nil {
			return nil, err
		}
	}

	var groupBy []Expression
	if p.cur.Type == TokenKeyword && p.cur.Value == "GROUP" {
		p.nextToken()
		if err := p.expectKeyword("BY"); err != nil {
			return nil, err
		}
		for {
			grp, err := p.ParseExpression()
			if err != nil {
				return nil, err
			}
			groupBy = append(groupBy, grp)
			if p.cur.Type == TokenSymbol && p.cur.Value == "," {
				p.nextToken()
				continue
			}
			break
		}
	}

	var havingExpr Expression
	if p.cur.Type == TokenKeyword && p.cur.Value == "HAVING" {
		p.nextToken()
		var err error
		havingExpr, err = p.ParseExpression()
		if err != nil {
			return nil, err
		}
	}

	var orderBy []OrderByItem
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
			orderBy = append(orderBy, OrderByItem{Expr: ordExpr, Desc: desc})
			if p.cur.Type == TokenSymbol && p.cur.Value == "," {
				p.nextToken()
				continue
			}
			break
		}
	}

	var limitExpr Expression
	if p.cur.Type == TokenKeyword && p.cur.Value == "LIMIT" {
		p.nextToken()
		var err error
		limitExpr, err = p.ParseExpression()
		if err != nil {
			return nil, err
		}
	}

	var offsetExpr Expression
	if p.cur.Type == TokenKeyword && p.cur.Value == "OFFSET" {
		p.nextToken()
		var err error
		offsetExpr, err = p.ParseExpression()
		if err != nil {
			return nil, err
		}
	}

	return &SelectStmt{
		Distinct:  distinct,
		Items:     items,
		From:      fromTable,
		FromAlias: fromAlias,
		Joins:     joins,
		Where:     whereExpr,
		GroupBy:   groupBy,
		Having:    havingExpr,
		OrderBy:   orderBy,
		Limit:     limitExpr,
		Offset:    offsetExpr,
	}, nil
}

func (p *Parser) parseUpdate() (Statement, error) {
	p.nextToken() // skip UPDATE
	tblName, err := p.expectIdent()
	if err != nil {
		return nil, err
	}

	if err := p.expectKeyword("SET"); err != nil {
		return nil, err
	}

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
		assignments = append(assignments, Assignment{
			Column: strings.ToLower(colName),
			Value:  valExpr,
		})

		if p.cur.Type == TokenSymbol && p.cur.Value == "," {
			p.nextToken()
			continue
		}
		break
	}

	var whereExpr Expression
	if p.cur.Type == TokenKeyword && p.cur.Value == "WHERE" {
		p.nextToken()
		whereExpr, err = p.ParseExpression()
		if err != nil {
			return nil, err
		}
	}

	return &UpdateStmt{
		TableName:   tblName,
		Assignments: assignments,
		Where:       whereExpr,
	}, nil
}

func (p *Parser) parseDelete() (Statement, error) {
	p.nextToken() // skip DELETE
	if p.cur.Type == TokenKeyword && p.cur.Value == "FROM" {
		p.nextToken()
	}

	tblName, err := p.expectIdent()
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

	return &DeleteStmt{
		TableName: tblName,
		Where:     whereExpr,
	}, nil
}

func isReservedKeyword(val string) bool {
	upper := strings.ToUpper(val)
	switch upper {
	case "WHERE", "JOIN", "INNER", "LEFT", "RIGHT", "GROUP", "HAVING", "ORDER", "LIMIT", "OFFSET", "SET", "VALUES", "FROM", "ON":
		return true
	}
	return false
}
