package parser

import (
	"strconv"
	"strings"
)

func (p *Parser) parseCastFunc() (Expression, error) {
	p.nextToken() // CAST
	if err := p.expectSymbol("("); err != nil {
		return nil, err
	}
	expr, err := p.ParseExpression()
	if err != nil {
		return nil, err
	}
	if err := p.expectKeyword("AS"); err != nil {
		return nil, err
	}
	dt, err := p.parseDataType()
	if err != nil {
		return nil, err
	}
	if err := p.expectSymbol(")"); err != nil {
		return nil, err
	}
	return &CastExpr{Expr: expr, TargetType: dt}, nil
}

func (p *Parser) parseCaseExpr() (Expression, error) {
	p.nextToken() // CASE
	c := &CaseExpr{}
	if !(p.cur.Type == TokenKeyword && p.cur.Value == "WHEN") {
		arg, err := p.ParseExpression()
		if err != nil {
			return nil, err
		}
		c.Arg = arg
	}
	for p.cur.Type == TokenKeyword && p.cur.Value == "WHEN" {
		p.nextToken()
		cond, err := p.ParseExpression()
		if err != nil {
			return nil, err
		}
		if err := p.expectKeyword("THEN"); err != nil {
			return nil, err
		}
		thenExpr, err := p.ParseExpression()
		if err != nil {
			return nil, err
		}
		c.Whens = append(c.Whens, CaseWhen{Cond: cond, Then: thenExpr})
	}
	if p.cur.Type == TokenKeyword && p.cur.Value == "ELSE" {
		p.nextToken()
		elseExpr, err := p.ParseExpression()
		if err != nil {
			return nil, err
		}
		c.Else = elseExpr
	}
	if err := p.expectKeyword("END"); err != nil {
		return nil, err
	}
	return c, nil
}

func (p *Parser) parseArrayLiteral() (Expression, error) {
	if err := p.expectSymbol("["); err != nil {
		return nil, err
	}
	var elems []Expression
	if !(p.cur.Type == TokenSymbol && p.cur.Value == "]") {
		for {
			e, err := p.ParseExpression()
			if err != nil {
				return nil, err
			}
			elems = append(elems, e)
			if p.cur.Type == TokenSymbol && p.cur.Value == "," {
				p.nextToken()
				continue
			}
			break
		}
	}
	if err := p.expectSymbol("]"); err != nil {
		return nil, err
	}
	return &ArrayExpr{Elements: elems}, nil
}

func (p *Parser) parseBracketVector() (Expression, error) {
	p.nextToken() // [
	var vals []float64
	for !(p.cur.Type == TokenSymbol && p.cur.Value == "]") && p.cur.Type != TokenEOF {
		neg := false
		if p.cur.Type == TokenSymbol && p.cur.Value == "-" {
			neg = true
			p.nextToken()
		}
		if p.cur.Type == TokenNumber {
			f, err := strconv.ParseFloat(p.cur.Value, 64)
			if err != nil {
				return nil, err
			}
			if neg {
				f = -f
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

func parseVectorString(s string) ([]float64, bool) {
	trimmed := strings.Trim(s, "[]")
	if strings.TrimSpace(trimmed) == "" {
		return nil, false
	}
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

func (p *Parser) parseFuncCall(schema, name string) (Expression, error) {
	p.nextToken() // skip '('
	fn := &FuncCallExpr{Schema: schema, Name: strings.ToUpper(name)}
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
