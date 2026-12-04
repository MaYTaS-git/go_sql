package parser

import "fmt"

func (p *Parser) parseComparisonExpr() (Expression, error) {
	left, err := p.parseVectorDistExpr()
	if err != nil {
		return nil, err
	}

	if p.cur.Type == TokenKeyword && p.cur.Value == "IS" {
		p.nextToken()
		isNot := false
		if p.cur.Type == TokenKeyword && p.cur.Value == "NOT" {
			isNot = true
			p.nextToken()
		}
		if p.cur.Type == TokenKeyword && p.cur.Value == "NULL" {
			p.nextToken()
			return &IsNullExpr{Expr: left, Not: isNot}, nil
		}
		if p.cur.Type == TokenKeyword && p.cur.Value == "DISTINCT" {
			p.nextToken()
			_ = p.expectKeyword("FROM")
			right, err := p.parseVectorDistExpr()
			if err != nil {
				return nil, err
			}
			op := "IS DISTINCT FROM"
			if isNot {
				op = "IS NOT DISTINCT FROM"
			}
			return &BinaryOpExpr{Left: left, Op: op, Right: right}, nil
		}
		if p.cur.Type == TokenKeyword && (p.cur.Value == "TRUE" || p.cur.Value == "FALSE") {
			b := p.cur.Value == "TRUE"
			p.nextToken()
			op := "="
			if isNot {
				op = "!="
			}
			return &BinaryOpExpr{Left: left, Op: op, Right: &LiteralExpr{Value: b}}, nil
		}
		return nil, fmt.Errorf("expected NULL after IS [NOT]")
	}

	isNot := false
	if p.cur.Type == TokenKeyword && p.cur.Value == "NOT" {
		isNot = true
		p.nextToken()
	}

	if p.cur.Type == TokenKeyword && p.cur.Value == "IN" {
		p.nextToken()
		if err := p.expectSymbol("("); err != nil {
			return nil, err
		}
		if p.cur.Type == TokenKeyword && (p.cur.Value == "SELECT" || p.cur.Value == "WITH") {
			sub, err := p.parseSelectWithCTE()
			if err != nil {
				return nil, err
			}
			if err := p.expectSymbol(")"); err != nil {
				return nil, err
			}
			return &InExpr{Expr: left, Subquery: sub.(*SelectStmt), Not: isNot}, nil
		}
		var vals []Expression
		for {
			v, err := p.ParseExpression()
			if err != nil {
				return nil, err
			}
			vals = append(vals, v)
			if p.cur.Type == TokenSymbol && p.cur.Value == "," {
				p.nextToken()
				continue
			}
			break
		}
		if err := p.expectSymbol(")"); err != nil {
			return nil, err
		}
		return &InExpr{Expr: left, Values: vals, Not: isNot}, nil
	}

	if p.cur.Type == TokenKeyword && p.cur.Value == "BETWEEN" {
		p.nextToken()
		low, err := p.parseAddSubExpr()
		if err != nil {
			return nil, err
		}
		if err := p.expectKeyword("AND"); err != nil {
			return nil, err
		}
		high, err := p.parseAddSubExpr()
		if err != nil {
			return nil, err
		}
		return &BetweenExpr{Expr: left, Low: low, High: high, Not: isNot}, nil
	}

	if p.cur.Type == TokenKeyword && (p.cur.Value == "LIKE" || p.cur.Value == "ILIKE") {
		op := p.cur.Value
		p.nextToken()
		right, err := p.parseAddSubExpr()
		if err != nil {
			return nil, err
		}
		expr := Expression(&BinaryOpExpr{Left: left, Op: op, Right: right})
		if isNot {
			expr = &UnaryOpExpr{Op: "NOT", Expr: expr}
		}
		return expr, nil
	}

	if p.cur.Type == TokenSymbol {
		op := p.cur.Value
		if op == "=" || op == "!=" || op == "<>" || op == "<" || op == "<=" || op == ">" || op == ">=" || op == "~" || op == "~*" || op == "!~" || op == "!~*" {
			p.nextToken()
			if p.cur.Type == TokenKeyword && (p.cur.Value == "ANY" || p.cur.Value == "ALL") {
				isAll := p.cur.Value == "ALL"
				p.nextToken()
				if err := p.expectSymbol("("); err != nil {
					return nil, err
				}
				right, err := p.ParseExpression()
				if err != nil {
					return nil, err
				}
				if err := p.expectSymbol(")"); err != nil {
					return nil, err
				}
				return &AnyAllExpr{Left: left, Op: op, Right: right, IsAll: isAll}, nil
			}
			right, err := p.parseVectorDistExpr()
			if err != nil {
				return nil, err
			}
			return &BinaryOpExpr{Left: left, Op: op, Right: right}, nil
		}
	}

	return left, nil
}
