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
		sub, err := p.parseNotExpr()
		if err != nil {
			return nil, err
		}
		return &UnaryOpExpr{Op: "NOT", Expr: sub}, nil
	}
	return p.parseComparisonExpr()
}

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
	for p.cur.Type == TokenSymbol && (p.cur.Value == "+" || p.cur.Value == "-" || p.cur.Value == "||" || p.cur.Value == "->" || p.cur.Value == "->>") {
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
	left, err := p.parseUnaryExpr()
	if err != nil {
		return nil, err
	}
	for p.cur.Type == TokenSymbol && (p.cur.Value == "*" || p.cur.Value == "/" || p.cur.Value == "%") {
		op := p.cur.Value
		p.nextToken()
		right, err := p.parseUnaryExpr()
		if err != nil {
			return nil, err
		}
		left = &BinaryOpExpr{Left: left, Op: op, Right: right}
	}
	return left, nil
}

func (p *Parser) parseUnaryExpr() (Expression, error) {
	if p.cur.Type == TokenSymbol && (p.cur.Value == "-" || p.cur.Value == "+") {
		op := p.cur.Value
		p.nextToken()
		sub, err := p.parseCastExpr()
		if err != nil {
			return nil, err
		}
		if op == "+" {
			return sub, nil
		}
		return &UnaryOpExpr{Op: "-", Expr: sub}, nil
	}
	return p.parseCastExpr()
}

func (p *Parser) parseCastExpr() (Expression, error) {
	expr, err := p.parsePrimaryExpr()
	if err != nil {
		return nil, err
	}
	for p.cur.Type == TokenSymbol && p.cur.Value == "::" {
		p.nextToken()
		dt, err := p.parseDataType()
		if err != nil {
			return nil, err
		}
		expr = &CastExpr{Expr: expr, TargetType: dt}
	}
	return expr, nil
}

func (p *Parser) parsePrimaryExpr() (Expression, error) {
	if p.cur.Type == TokenSymbol && p.cur.Value == "(" {
		p.nextToken()
		if p.cur.Type == TokenKeyword && (p.cur.Value == "SELECT" || p.cur.Value == "WITH") {
			sub, err := p.parseSelectWithCTE()
			if err != nil {
				return nil, err
			}
			if err := p.expectSymbol(")"); err != nil {
				return nil, err
			}
			return &SubqueryExpr{Query: sub.(*SelectStmt)}, nil
		}
		expr, err := p.ParseExpression()
		if err != nil {
			return nil, err
		}
		if err := p.expectSymbol(")"); err != nil {
			return nil, err
		}
		return expr, nil
	}

	if p.cur.Type == TokenParam {
		idx, _ := strconv.Atoi(p.cur.Value)
		p.nextToken()
		return &ParamExpr{Index: idx}, nil
	}
	if p.cur.Type == TokenSymbol && p.cur.Value == "?" {
		p.nextToken()
		p.autoParam++
		return &ParamExpr{Index: p.autoParam}, nil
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
		case "CAST":
			return p.parseCastFunc()
		case "CASE":
			return p.parseCaseExpr()
		case "EXISTS":
			p.nextToken()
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
			return &SubqueryExpr{Query: sub.(*SelectStmt), Exists: true}, nil
		case "ARRAY":
			p.nextToken()
			return p.parseArrayLiteral()
		}
	}

	if p.cur.Type == TokenSymbol && p.cur.Value == "[" {
		return p.parseBracketVector()
	}

	if p.cur.Type == TokenString {
		val := p.cur.Value
		p.nextToken()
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

	if p.cur.Type == TokenIdent || p.cur.Type == TokenKeyword {
		name := p.cur.Value
		p.nextToken()
		if p.cur.Type == TokenSymbol && p.cur.Value == "." {
			p.nextToken()
			if p.cur.Type == TokenSymbol && p.cur.Value == "*" {
				p.nextToken()
				return &ColumnRefExpr{Table: name, Name: "*"}, nil
			}
			colName, err := p.expectIdent()
			if err != nil {
				return nil, err
			}
			if p.cur.Type == TokenSymbol && p.cur.Value == "." {
				p.nextToken()
				if p.cur.Type == TokenSymbol && p.cur.Value == "*" {
					p.nextToken()
					return &ColumnRefExpr{Schema: name, Table: colName, Name: "*"}, nil
				}
				third, err := p.expectIdent()
				if err != nil {
					return nil, err
				}
				return &ColumnRefExpr{Schema: name, Table: colName, Name: third}, nil
			}
			if p.cur.Type == TokenSymbol && p.cur.Value == "(" {
				return p.parseFuncCall(name, colName)
			}
			return &ColumnRefExpr{Table: name, Name: colName}, nil
		}
		if p.cur.Type == TokenSymbol && p.cur.Value == "(" {
			return p.parseFuncCall("", name)
		}
		return &ColumnRefExpr{Name: name}, nil
	}

	return nil, fmt.Errorf("unexpected token in expression: %s (%q)", p.cur.Value, p.cur.Value)
}
