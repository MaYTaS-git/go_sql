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
	left, err := p.parseVectorDistExpr()
	if err != nil {
		return nil, err
	}

	// IS [NOT] NULL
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
		return nil, fmt.Errorf("expected NULL after IS [NOT]")
	}

	// [NOT] IN (val1, val2, ...)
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

	// [NOT] BETWEEN low AND high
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

	// LIKE
	if p.cur.Type == TokenKeyword && p.cur.Value == "LIKE" {
		p.nextToken()
		right, err := p.parseAddSubExpr()
		if err != nil {
			return nil, err
		}
		return &BinaryOpExpr{Left: left, Op: "LIKE", Right: right}, nil
	}

	// Standard comparison operators (=, !=, <, <=, >, >=)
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

// parseVectorDistExpr handles vector operators: <=> (cosine), <-> (L2), <#> (inner product)
func (p *Parser) parseVectorDistExpr() (Expression, error) {
	left, err := p.parseAddSubExpr()
	if err != nil {
		return nil, err
	}

	for p.cur.Type == TokenSymbol && (p.cur.Value == "<=>" || p.cur.Value == "<->" || p.cur.Value == "<#>") {
		op := p.cur.Value
		p.nextToken()
		right, err := p.parseAddSubExpr()
		if err != nil {
			return nil, err
		}
		left = &BinaryOpExpr{Left: left, Op: op, Right: right}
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

	// Vector literal: '[0.1, 0.2, 0.3]' or [0.1, 0.2, 0.3]
	if p.cur.Type == TokenSymbol && p.cur.Value == "[" {
		p.nextToken()
		var vals []float64
		for {
			if p.cur.Type == TokenNumber {
				f, err := strconv.ParseFloat(p.cur.Value, 64)
				if err != nil {
					return nil, err
				}
				vals = append(vals, f)
				p.nextToken()
			}
			if p.cur.Type == TokenSymbol && p.cur.Value == "," {
				p.nextToken()
				continue
			}
			break
		}
		if err := p.expectSymbol("]"); err != nil {
			return nil, err
		}
		return &VectorLiteralExpr{Values: vals}, nil
	}

	// Literals
	if p.cur.Type == TokenString {
		val := p.cur.Value
		p.nextToken()
		// Check if string is a vector literal format '[0.1, 0.2, 0.3]'
		if strings.HasPrefix(val, "[") && strings.HasSuffix(val, "]") {
			if vec, ok := parseVectorString(val); ok {
				return &VectorLiteralExpr{Values: vec}, nil
			}
		}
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

	// Function call or column identifier (supports table.column qualification)
	if p.cur.Type == TokenIdent || p.cur.Type == TokenKeyword {
		name := p.cur.Value
		p.nextToken()

		// Check if qualified identifier: table.column
		if p.cur.Type == TokenSymbol && p.cur.Value == "." {
			p.nextToken()
			colName, err := p.expectIdent()
			if err != nil {
				return nil, err
			}
			return &ColumnRefExpr{Table: name, Name: colName}, nil
		}

		// Check if function call: name(...)
		if p.cur.Type == TokenSymbol && p.cur.Value == "(" {
			return p.parseFuncCall(name)
		}

		return &ColumnRefExpr{Name: name}, nil
	}

	return nil, fmt.Errorf("unexpected token in expression: %s (%q)", p.cur.Value, p.cur.Value)
}

func parseVectorString(s string) ([]float64, bool) {
	trimmed := strings.Trim(s, "[]")
	parts := strings.Split(trimmed, ",")
	res := make([]float64, 0, len(parts))
	for _, p := range parts {
		f, err := strconv.ParseFloat(strings.TrimSpace(p), 64)
		if err != nil {
			return nil, false
		}
		res = append(res, f)
	}
	return res, true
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
