package parser

import "strings"

func (p *Parser) parseSelectWithCTE() (Statement, error) {
	var ctes []CTE
	if p.cur.Type == TokenKeyword && p.cur.Value == "WITH" {
		p.nextToken()
		if p.cur.Type == TokenKeyword && p.cur.Value == "RECURSIVE" {
			p.nextToken()
		}
		for {
			cteName, err := p.expectIdent()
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
			if err := p.expectKeyword("AS"); err != nil {
				return nil, err
			}
			if p.cur.Type == TokenIdent && strings.EqualFold(p.cur.Value, "MATERIALIZED") {
				p.nextToken()
			}
			if err := p.expectSymbol("("); err != nil {
				return nil, err
			}
			sub, err := p.parseSelectWithCTE()
			if err != nil {
				return nil, err
			}
			if err := p.expectSymbol(")"); err != nil {
				return nil, err
			}
			ctes = append(ctes, CTE{Name: cteName, Cols: cols, Query: sub.(*SelectStmt)})
			if p.cur.Type == TokenSymbol && p.cur.Value == "," {
				p.nextToken()
				continue
			}
			break
		}
	}
	stmt, err := p.parseSelect()
	if err != nil {
		return nil, err
	}
	sel := stmt.(*SelectStmt)
	sel.CTEs = ctes
	return sel, nil
}

func (p *Parser) parseSelect() (Statement, error) {
	if p.cur.Type == TokenSymbol && p.cur.Value == "(" {
		p.nextToken()
		inner, err := p.parseSelectWithCTE()
		if err != nil {
			return nil, err
		}
		if err := p.expectSymbol(")"); err != nil {
			return nil, err
		}
		return p.parseSelectTail(inner.(*SelectStmt))
	}
	if err := p.expectKeyword("SELECT"); err != nil {
		return nil, err
	}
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
			if colRef, ok := expr.(*ColumnRefExpr); ok && p.cur.Type == TokenSymbol && p.cur.Value == "." {
				// handled below if table.* wasn't consumed as ColumnRef
				_ = colRef
			}
			alias := p.parseOptionalAlias()
			items = append(items, SelectItem{Expr: expr, Alias: alias})
		}
		if p.cur.Type == TokenSymbol && p.cur.Value == "," {
			p.nextToken()
			continue
		}
		break
	}

	var fromSchema, fromTable, fromAlias string
	var fromSub *SelectStmt
	if p.cur.Type == TokenKeyword && p.cur.Value == "FROM" {
		p.nextToken()
		if p.cur.Type == TokenSymbol && p.cur.Value == "(" {
			p.nextToken()
			sub, err := p.parseSelectWithCTE()
			if err != nil {
				return nil, err
			}
			if err := p.expectSymbol(")"); err != nil {
				return nil, err
			}
			fromSub = sub.(*SelectStmt)
		} else {
			var err error
			fromSchema, fromTable, err = p.parseQualifiedName()
			if err != nil {
				return nil, err
			}
			if p.cur.Type == TokenSymbol && p.cur.Value == "(" {
				fnExpr, err := p.parseFuncCall(fromSchema, fromTable)
				if err != nil {
					return nil, err
				}
				fnAlias := strings.ToLower(fromTable)
				fromSub = &SelectStmt{
					Items: []SelectItem{{Expr: fnExpr, Alias: fnAlias}},
				}
				fromSchema = ""
				fromTable = ""
			}
		}
		fromAlias = p.parseOptionalTableAlias()
	}

	var joins []JoinClause
	for {
		joinType := "INNER"
		if p.cur.Type == TokenKeyword && (p.cur.Value == "INNER" || p.cur.Value == "LEFT" || p.cur.Value == "RIGHT" || p.cur.Value == "FULL" || p.cur.Value == "CROSS") {
			joinType = p.cur.Value
			p.nextToken()
			if p.cur.Type == TokenKeyword && p.cur.Value == "OUTER" {
				p.nextToken()
			}
		}
		if p.cur.Type == TokenKeyword && p.cur.Value == "JOIN" {
			p.nextToken()
			var jSchema, jTable string
			var jSub *SelectStmt
			var err error
			if p.cur.Type == TokenSymbol && p.cur.Value == "(" {
				p.nextToken()
				sub, err := p.parseSelectWithCTE()
				if err != nil {
					return nil, err
				}
				if err := p.expectSymbol(")"); err != nil {
					return nil, err
				}
				jSub = sub.(*SelectStmt)
			} else {
				jSchema, jTable, err = p.parseQualifiedName()
				if err != nil {
					return nil, err
				}
			}
			jAlias := p.parseOptionalTableAlias()
			var onExpr Expression
			if p.cur.Type == TokenKeyword && p.cur.Value == "ON" {
				p.nextToken()
				onExpr, err = p.ParseExpression()
				if err != nil {
					return nil, err
				}
			} else if p.cur.Type == TokenKeyword && p.cur.Value == "USING" {
				p.nextToken()
				uCols, err := p.parseIdentListParens()
				if err != nil {
					return nil, err
				}
				leftName := fromAlias
				if leftName == "" {
					leftName = fromTable
				}
				rightName := jAlias
				if rightName == "" {
					rightName = jTable
				}
				for _, uc := range uCols {
					eq := &BinaryOpExpr{
						Left:  &ColumnRefExpr{Table: leftName, Name: uc},
						Op:    "=",
						Right: &ColumnRefExpr{Table: rightName, Name: uc},
					}
					if onExpr == nil {
						onExpr = eq
					} else {
						onExpr = &BinaryOpExpr{Left: onExpr, Op: "AND", Right: eq}
					}
				}
			}
			joins = append(joins, JoinClause{Type: joinType, Schema: jSchema, Table: jTable, FromSubquery: jSub, Alias: jAlias, On: onExpr})
			continue
		}
		if p.cur.Type == TokenSymbol && p.cur.Value == "," {
			p.nextToken()
			var jSchema, jTable string
			var jSub *SelectStmt
			var err error
			if p.cur.Type == TokenSymbol && p.cur.Value == "(" {
				p.nextToken()
				sub, err := p.parseSelectWithCTE()
				if err != nil {
					return nil, err
				}
				if err := p.expectSymbol(")"); err != nil {
					return nil, err
				}
				jSub = sub.(*SelectStmt)
			} else {
				jSchema, jTable, err = p.parseQualifiedName()
				if err != nil {
					return nil, err
				}
			}
			jAlias := p.parseOptionalTableAlias()
			joins = append(joins, JoinClause{Type: "CROSS", Schema: jSchema, Table: jTable, FromSubquery: jSub, Alias: jAlias})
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

	sel := &SelectStmt{
		Distinct:     distinct,
		Items:        items,
		FromSchema:   fromSchema,
		From:         fromTable,
		FromSubquery: fromSub,
		FromAlias:    fromAlias,
		Joins:        joins,
		Where:        whereExpr,
		GroupBy:      groupBy,
		Having:       havingExpr,
	}
	return p.parseSelectTail(sel)
}
