package parser

import (
	"strconv"
	"strings"
)

func (p *Parser) parseInsertValuesFast() ([][]Expression, [][]any, error) {
	var rawStack [64]any
	rawSlab := rawStack[:0]
	rowCount := 0
	colCount := -1

	for {
		if err := p.expectSymbol("("); err != nil {
			return nil, nil, err
		}
		rowStart := len(rawSlab)
		for {
			val, ok, err := p.tryParseFastLiteralCell()
			if err != nil {
				return nil, nil, err
			}
			if !ok {
				allValues := buildPartialValuesFromSlab(rawSlab[:rowStart], colCount)
				curRow := make([]Expression, 0, len(rawSlab)-rowStart+2)
				for _, rv := range rawSlab[rowStart:] {
					curRow = append(curRow, &LiteralExpr{Value: rv})
				}
				return p.parseRemainingInsertValues(allValues, curRow)
			}
			rawSlab = append(rawSlab, val)
			if p.cur.Type == TokenSymbol && p.cur.Value == "," {
				p.nextToken()
				continue
			}
			break
		}
		if err := p.expectSymbol(")"); err != nil {
			return nil, nil, err
		}
		thisCols := len(rawSlab) - rowStart
		if colCount < 0 {
			colCount = thisCols
		} else if thisCols != colCount {
			allValues := buildPartialValuesFromSlab(rawSlab[:rowStart], colCount)
			curRow := make([]Expression, thisCols)
			for i, rv := range rawSlab[rowStart:] {
				curRow[i] = &LiteralExpr{Value: rv}
			}
			allValues = append(allValues, curRow)
			if p.cur.Type == TokenSymbol && p.cur.Value == "," {
				p.nextToken()
				return p.parseRemainingInsertTuples(allValues)
			}
			return allValues, nil, nil
		}
		rowCount++
		if p.cur.Type == TokenSymbol && p.cur.Value == "," {
			p.nextToken()
			continue
		}
		break
	}

	if rowCount <= 1 {
		return buildPartialValuesFromSlab(rawSlab, colCount), nil, nil
	}
	rawTuples := make([][]any, rowCount)
	for i := 0; i < rowCount; i++ {
		off := i * colCount
		rawTuples[i] = rawSlab[off : off+colCount : off+colCount]
	}
	return nil, rawTuples, nil
}

func (p *Parser) tryParseFastLiteralCell() (any, bool, error) {
	savedLex := *p.lexer
	savedCur := p.cur

	var val any
	switch p.cur.Type {
	case TokenNumber:
		s := p.cur.Value
		p.nextToken()
		v, err := parseFastNumber(s, false)
		if err != nil {
			return nil, false, err
		}
		val = v
	case TokenSymbol:
		if p.cur.Value != "-" && p.cur.Value != "+" {
			return nil, false, nil
		}
		neg := p.cur.Value == "-"
		p.nextToken()
		if p.cur.Type != TokenNumber {
			*p.lexer = savedLex
			p.cur = savedCur
			return nil, false, nil
		}
		s := p.cur.Value
		p.nextToken()
		v, err := parseFastNumber(s, neg)
		if err != nil {
			return nil, false, err
		}
		val = v
	case TokenString:
		s := p.cur.Value
		if strings.HasPrefix(s, "[") && strings.HasSuffix(s, "]") {
			return nil, false, nil
		}
		p.nextToken()
		val = s
	case TokenKeyword:
		switch p.cur.Value {
		case "NULL":
			val = nil
			p.nextToken()
		case "TRUE":
			val = true
			p.nextToken()
		case "FALSE":
			val = false
			p.nextToken()
		default:
			return nil, false, nil
		}
	default:
		return nil, false, nil
	}

	if p.cur.Type == TokenSymbol && (p.cur.Value == "," || p.cur.Value == ")") {
		return val, true, nil
	}
	*p.lexer = savedLex
	p.cur = savedCur
	return nil, false, nil
}

func parseFastNumber(s string, neg bool) (any, error) {
	if neg {
		s = "-" + s
	}
	if strings.Contains(s, ".") {
		return strconv.ParseFloat(s, 64)
	}
	return strconv.ParseInt(s, 10, 64)
}

func buildPartialValuesFromSlab(slab []any, colCount int) [][]Expression {
	if colCount <= 0 || len(slab) == 0 {
		return nil
	}
	rows := len(slab) / colCount
	allValues := make([][]Expression, rows)
	exprs := make([]Expression, len(slab))
	lits := make([]LiteralExpr, len(slab))
	for i, v := range slab {
		lits[i].Value = v
		exprs[i] = &lits[i]
	}
	for r := 0; r < rows; r++ {
		off := r * colCount
		allValues[r] = exprs[off : off+colCount : off+colCount]
	}
	return allValues
}

func rawTuplesToExprs(raw [][]any) [][]Expression {
	if len(raw) == 0 {
		return nil
	}
	cols := len(raw[0])
	allValues := make([][]Expression, len(raw))
	for r, row := range raw {
		exprs := make([]Expression, len(row))
		lits := make([]LiteralExpr, len(row))
		for c, v := range row {
			lits[c].Value = v
			exprs[c] = &lits[c]
		}
		_ = cols
		allValues[r] = exprs
	}
	return allValues
}

func (p *Parser) parseRemainingInsertValues(allValues [][]Expression, rowValues []Expression) ([][]Expression, [][]any, error) {
	for {
		val, err := p.ParseExpression()
		if err != nil {
			return nil, nil, err
		}
		rowValues = append(rowValues, val)
		if p.cur.Type == TokenSymbol && p.cur.Value == "," {
			p.nextToken()
			continue
		}
		break
	}
	if err := p.expectSymbol(")"); err != nil {
		return nil, nil, err
	}
	allValues = append(allValues, rowValues)
	if p.cur.Type == TokenSymbol && p.cur.Value == "," {
		p.nextToken()
		return p.parseRemainingInsertTuples(allValues)
	}
	return allValues, nil, nil
}

func (p *Parser) parseRemainingInsertTuples(allValues [][]Expression) ([][]Expression, [][]any, error) {
	for {
		if err := p.expectSymbol("("); err != nil {
			return nil, nil, err
		}
		var rowValues []Expression
		for {
			val, err := p.ParseExpression()
			if err != nil {
				return nil, nil, err
			}
			rowValues = append(rowValues, val)
			if p.cur.Type == TokenSymbol && p.cur.Value == "," {
				p.nextToken()
				continue
			}
			break
		}
		if err := p.expectSymbol(")"); err != nil {
			return nil, nil, err
		}
		allValues = append(allValues, rowValues)
		if p.cur.Type == TokenSymbol && p.cur.Value == "," {
			p.nextToken()
			continue
		}
		break
	}
	return allValues, nil, nil
}
