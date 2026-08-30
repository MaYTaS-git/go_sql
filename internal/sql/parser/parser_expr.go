package parser

import (
	"fmt"
	"strconv"
	"strings"
)

// ParseExpression parses a generic SQL expression with operator precedence.
func (p *Parser) ParseExpression() (Expression, error) {
	return p.parseOrExpr()
}

func (p *Parser) parseOrExpr() (Expression, error) {
	left, err := p.parseAndExpr()
	if err != nil {
		return nil, err
	}

	for p.cur.Type == TokenKeyword && p.cur.Value == "OR" {
		p.nextToken()
		right, err := p.parseAndExpr()
		if err != nil {
			return nil, err
		}
		left = &BinaryOpExpr{Left: left, Op: "OR", Right: right}
	}
	return left, nil
}

func (p *Parser) parseAndExpr() (Expression, error) {
	left, err := p.parseNotExpr()
	if err != nil {
		return nil, err
	}

	for p.cur.Type == TokenKeyword && p.cur.Value == "AND" {
		p.nextToken()
		right, err := p.parseNotExpr()
		if err != nil {
			return nil, err
		}
		left = &BinaryOpExpr{Left: left, Op: "AND", Right: right}
	}
	return left, nil
}

func (p *Parser) parseNotExpr() (Expression, error) {
	if p.cur.Type == TokenKeyword && p.cur.Value == "NOT" {
		p.nextToken()
		sub, err := p.parseComparisonExpr()
		if err != nil {
			return nil, err
		}
		return &UnaryOpExpr{Op: "NOT", Expr: sub}, nil
	}
	return p.parseComparisonExpr()
}

func (p *Parser) parseComparisonExpr() (Expression, error) {
	left, err := p.parseAddSubExpr()
	if err != nil {
		return nil, err
	}

	if p.cur.Type == TokenKeyword && p.cur.Value == "IS" {
		p.nextToken()
		if p.cur.Type == TokenKeyword && p.cur.Value == "NOT" {
			p.nextToken()
			if p.cur.Type == TokenKeyword && p.cur.Value == "NULL" {
				p.nextToken()
				return &BinaryOpExpr{Left: left, Op: "IS NOT", Right: &LiteralExpr{Value: nil}}, nil
			}
			return nil, fmt.Errorf("expected NULL after IS NOT")
		}
		if p.cur.Type == TokenKeyword && p.cur.Value == "NULL" {
			p.nextToken()
			return &BinaryOpExpr{Left: left, Op: "IS", Right: &LiteralExpr{Value: nil}}, nil
		}
		return nil, fmt.Errorf("expected NULL or NOT NULL after IS")
	}

	if p.cur.Type == TokenKeyword && p.cur.Value == "LIKE" {
		p.nextToken()
		right, err := p.parseAddSubExpr()
		if err != nil {
			return nil, err
		}
		return &BinaryOpExpr{Left: left, Op: "LIKE", Right: right}, nil
	}

	if p.cur.Type == TokenSymbol {
		op := p.cur.Value
		if op == "=" || op == "!=" || op == "<>" || op == "<" || op == "<=" || op == ">" || op == ">=" {
			p.nextToken()
			right, err := p.parseAddSubExpr()
			if err != nil {
				return nil, err
			}
			return &BinaryOpExpr{Left: left, Op: op, Right: right}, nil
		}
	}

	return left, nil
}

func (p *Parser) parseAddSubExpr() (Expression, error) {
	left, err := p.parseMulDivExpr()
	if err != nil {
		return nil, err
	}

	for p.cur.Type == TokenSymbol && (p.cur.Value == "+" || p.cur.Value == "-") {
		op := p.cur.Value
		p.nextToken()
		right, err := p.parseMulDivExpr()
		if err != nil {
			return nil, err
		}
		left = &BinaryOpExpr{Left: left, Op: op, Right: right}
	}
	return left, nil
}

func (p *Parser) parseMulDivExpr() (Expression, error) {
	left, err := p.parsePrimaryExpr()
	if err != nil {
		return nil, err
	}

	for p.cur.Type == TokenSymbol && (p.cur.Value == "*" || p.cur.Value == "/" || p.cur.Value == "%") {
		op := p.cur.Value
		p.nextToken()
		right, err := p.parsePrimaryExpr()
		if err != nil {
			return nil, err
		}
		left = &BinaryOpExpr{Left: left, Op: op, Right: right}
	}
	return left, nil
}

func (p *Parser) parsePrimaryExpr() (Expression, error) {
	// Parenthesized sub-expression
	if p.cur.Type == TokenSymbol && p.cur.Value == "(" {
		p.nextToken()
		expr, err := p.ParseExpression()
		if err != nil {
			return nil, err
		}
		if err := p.expectSymbol(")"); err != nil {
			return nil, err
		}
		return expr, nil
	}

	// Literals
	if p.cur.Type == TokenString {
		val := p.cur.Value
		p.nextToken()
		return &LiteralExpr{Value: val}, nil
	}
	if p.cur.Type == TokenNumber {
		valStr := p.cur.Value
		p.nextToken()
		if strings.Contains(valStr, ".") {
			f, err := strconv.ParseFloat(valStr, 64)
			if err != nil {
				return nil, err
			}
			return &LiteralExpr{Value: f}, nil
		}
		n, err := strconv.ParseInt(valStr, 10, 64)
		if err != nil {
			return nil, err
		}
		return &LiteralExpr{Value: n}, nil
	}
	if p.cur.Type == TokenKeyword {
		switch p.cur.Value {
		case "NULL":
			p.nextToken()
			return &LiteralExpr{Value: nil}, nil
		case "TRUE":
			p.nextToken()
			return &LiteralExpr{Value: true}, nil
		case "FALSE":
			p.nextToken()
			return &LiteralExpr{Value: false}, nil
		}
	}

	// Function call or column identifier
	if p.cur.Type == TokenIdent || p.cur.Type == TokenKeyword {
		name := p.cur.Value
		p.nextToken()

		// Check if function call: name(...)
		if p.cur.Type == TokenSymbol && p.cur.Value == "(" {
			return p.parseFuncCall(name)
		}

		return &ColumnRefExpr{Name: name}, nil
	}

	return nil, fmt.Errorf("unexpected token in expression: %s (%q)", p.cur.Value, p.cur.Value)
}

func (p *Parser) parseFuncCall(name string) (Expression, error) {
	p.nextToken() // skip '('

	fn := &FuncCallExpr{Name: strings.ToUpper(name)}
	if p.cur.Type == TokenSymbol && p.cur.Value == "*" {
		fn.IsStar = true
		p.nextToken()
		if err := p.expectSymbol(")"); err != nil {
			return nil, err
		}
		return fn, nil
	}

	if p.cur.Type == TokenSymbol && p.cur.Value == ")" {
		p.nextToken()
		return fn, nil
	}

	if p.cur.Type == TokenKeyword && p.cur.Value == "DISTINCT" {
		fn.Distinct = true
		p.nextToken()
	}

	for {
		arg, err := p.ParseExpression()
		if err != nil {
			return nil, err
		}
		fn.Args = append(fn.Args, arg)

		if p.cur.Type == TokenSymbol && p.cur.Value == "," {
			p.nextToken()
			continue
		}
		break
	}

	if err := p.expectSymbol(")"); err != nil {
		return nil, err
	}
	return fn, nil
}
