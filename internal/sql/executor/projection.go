package executor

import (
	"fmt"
	"strings"

	"gosql/internal/catalog"
	"gosql/internal/sql/parser"
)

// ProjectionExecutor evaluates expressions to construct the final output tuple columns.
type ProjectionExecutor struct {
	child        Executor
	selectItems  []parser.SelectItem
	schema       []catalog.Column
	outChunk     *BatchChunk
	inRow        []any
	outRow       []any
	passthrough  bool
	simpleColMap []int // when every item is a direct column ref, maps outCol -> childCol
}

// NewProjectionExecutor creates a new projection operator.
func NewProjectionExecutor(child Executor, items []parser.SelectItem) *ProjectionExecutor {
	childSchema := child.Schema()
	var outSchema []catalog.Column
	var colMap []int
	allSimple := true
	isPassThrough := len(items) == 1 && items[0].IsAll

	for idx, item := range items {
		if item.IsAll {
			for ci, c := range childSchema {
				outSchema = append(outSchema, c)
				colMap = append(colMap, ci)
			}
			continue
		}
		if colRef, ok := item.Expr.(*parser.ColumnRefExpr); ok && colRef.Name == "*" {
			for ci, c := range childSchema {
				outSchema = append(outSchema, c)
				colMap = append(colMap, ci)
			}
			isPassThrough = false
			continue
		}

		name := item.Alias
		colType := catalog.TypeUnknown
		if colRef, ok := item.Expr.(*parser.ColumnRefExpr); ok {
			if name == "" {
				name = colRef.Name
			}
			cIdx := resolveColumnIndex(childSchema, colRef.Table, colRef.Name)
			if cIdx >= 0 {
				colType = childSchema[cIdx].Type
				colMap = append(colMap, cIdx)
			} else {
				allSimple = false
			}
		} else {
			allSimple = false
			colType = inferExprType(item.Expr, childSchema)
			if name == "" {
				if fn, ok := item.Expr.(*parser.FuncCallExpr); ok {
					name = strings.ToLower(fn.Name)
				} else {
					name = fmt.Sprintf("col_%d", idx+1)
				}
			}
		}

		outSchema = append(outSchema, catalog.Column{
			ID:   uint32(idx + 1),
			Name: name,
			Type: colType,
		})
	}

	if !allSimple || len(colMap) != len(outSchema) {
		colMap = nil
	}

	return &ProjectionExecutor{
		child:        child,
		selectItems:  items,
		schema:       outSchema,
		inRow:        make([]any, len(childSchema)),
		outRow:       make([]any, len(outSchema)),
		passthrough:  isPassThrough,
		simpleColMap: colMap,
	}
}

func inferExprType(expr parser.Expression, schema []catalog.Column) catalog.DataType {
	switch e := expr.(type) {
	case *parser.LiteralExpr:
		switch e.Value.(type) {
		case int64, int:
			return catalog.TypeInt64
		case float64:
			return catalog.TypeFloat64
		case bool:
			return catalog.TypeBool
		case string:
			return catalog.TypeString
		}
	case *parser.FuncCallExpr:
		switch strings.ToUpper(e.Name) {
		case "COUNT", "LENGTH", "CHAR_LENGTH", "ARRAY_LENGTH":
			return catalog.TypeInt64
		case "SUM", "AVG", "COSINE_DISTANCE", "L2_DISTANCE", "INNER_PRODUCT", "SQRT", "ABS", "ROUND", "FLOOR", "CEIL":
			return catalog.TypeFloat64
		case "VERSION", "CURRENT_SCHEMA", "CURRENT_DATABASE", "CURRENT_SETTING", "FORMAT_TYPE", "PG_TYPEOF", "LOWER", "UPPER", "TRIM", "SUBSTRING", "REPLACE", "CONCAT", "PG_GET_INDEXDEF", "PG_GET_EXPR", "PG_GET_USERBYID":
			return catalog.TypeString
		case "PG_TABLE_IS_VISIBLE":
			return catalog.TypeBool
		}
	case *parser.CastExpr:
		if dt, err := catalog.ParseDataType(e.TargetType); err == nil {
			return dt
		}
	}
	return catalog.TypeUnknown
}

func (p *ProjectionExecutor) Init() error {
	return p.child.Init()
}

func (p *ProjectionExecutor) Schema() []catalog.Column {
	return p.schema
}

func (p *ProjectionExecutor) Next() (*BatchChunk, error) {
	inChunk, err := p.child.Next()
	if err != nil || inChunk == nil {
		return nil, err
	}

	if p.passthrough {
		return inChunk, nil
	}

	if p.outChunk == nil {
		p.outChunk = AllocChunk(p.schema)
	} else {
		p.outChunk.Reset()
	}

	// Zero-box columnar slice copy when projecting pure columns
	if p.simpleColMap != nil {
		copyProjectedColumns(inChunk, p.outChunk, p.simpleColMap)
		return p.outChunk, nil
	}

	childSchema := p.child.Schema()
	for i := 0; i < inChunk.Length; i++ {
		inChunk.GetRow(i, p.inRow)
		p.evalRowToOut(childSchema)
		p.outChunk.AppendRow(p.outRow)
	}
	return p.outChunk, nil
}

func copyProjectedColumns(in, out *BatchChunk, colMap []int) {
	n := in.Length
	for outIdx, inIdx := range colMap {
		src := &in.Columns[inIdx]
		dst := &out.Columns[outIdx]
		for rowIdx := range n {
			actual := rowIdx
			if in.HasSel {
				actual = int(in.SelVector[rowIdx])
			}
			dst.Nulls[rowIdx] = src.Nulls[actual]
			if !src.Nulls[actual] {
				switch dst.Type {
				case catalog.TypeBool:
					dst.Bools[rowIdx] = src.Bools[actual]
				case catalog.TypeInt16, catalog.TypeInt32, catalog.TypeInt64, catalog.TypeTimestamp:
					dst.Int64s[rowIdx] = src.Int64s[actual]
				case catalog.TypeFloat32, catalog.TypeFloat64:
					dst.Float64s[rowIdx] = src.Float64s[actual]
				case catalog.TypeString, catalog.TypeJSON, catalog.TypeUUID, catalog.TypeNumeric:
					dst.Strings[rowIdx] = src.Strings[actual]
				case catalog.TypeBytes:
					dst.Bytes[rowIdx] = src.Bytes[actual]
				case catalog.TypeVector:
					dst.Vectors[rowIdx] = src.Vectors[actual]
				default:
					dst.Int64s[rowIdx] = src.Int64s[actual]
					dst.Float64s[rowIdx] = src.Float64s[actual]
					dst.Strings[rowIdx] = src.Strings[actual]
					dst.Bools[rowIdx] = src.Bools[actual]
					dst.Bytes[rowIdx] = src.Bytes[actual]
					dst.Vectors[rowIdx] = src.Vectors[actual]
				}
			}
		}
	}
	out.Length = n
	out.RawLen = n
}

func (p *ProjectionExecutor) evalRowToOut(childSchema []catalog.Column) {
	outIdx := 0
	for _, item := range p.selectItems {
		if item.IsAll {
			for _, val := range p.inRow {
				if outIdx < len(p.outRow) {
					p.outRow[outIdx] = val
					outIdx++
				}
			}
			continue
		}
		val, err := EvalRow(item.Expr, childSchema, p.inRow)
		if err != nil {
			val = nil
		}
		if outIdx < len(p.outRow) {
			p.outRow[outIdx] = val
			outIdx++
		}
	}
}

func (p *ProjectionExecutor) Close() error {
	if p.outChunk != nil {
		FreeChunk(p.outChunk)
		p.outChunk = nil
	}
	return p.child.Close()
}
