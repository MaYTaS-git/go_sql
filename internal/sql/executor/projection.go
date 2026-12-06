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
	projKernels  []projKernel
	missingCol   string
}

// NewProjectionExecutor creates a new projection operator.
func NewProjectionExecutor(child Executor, items []parser.SelectItem) *ProjectionExecutor {
	childSchema := child.Schema()
	var outSchema []catalog.Column
	var colMap []int
	allSimple := true
	isPassThrough := len(items) == 1 && items[0].IsAll

	var missingCol string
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
				if missingCol == "" {
					missingCol = colRef.Name
				}
			}
		} else {
			allSimple = false
			if missingCol == "" {
				if m := findMissingColInExpr(item.Expr, childSchema); m != "" {
					missingCol = m
				}
			}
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
	var kernels []projKernel
	if !isPassThrough && colMap == nil {
		kernels = compileProjKernels(items, childSchema, outSchema)
	}

	return &ProjectionExecutor{
		child:        child,
		selectItems:  items,
		schema:       outSchema,
		inRow:        make([]any, len(childSchema)),
		outRow:       make([]any, len(outSchema)),
		passthrough:  isPassThrough,
		simpleColMap: colMap,
		projKernels:  kernels,
		missingCol:   missingCol,
	}
}

func inferExprType(expr parser.Expression, schema []catalog.Column) catalog.DataType {
	switch e := expr.(type) {
	case *parser.ColumnRefExpr:
		if ci := resolveColumnIndex(schema, e.Table, e.Name); ci >= 0 {
			return schema[ci].Type
		}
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
	case *parser.BinaryOpExpr:
		switch e.Op {
		case "<=>", "<->", "<#>", "/":
			return catalog.TypeFloat64
		case "||":
			return catalog.TypeString
		case "+", "-", "*":
			lt := inferExprType(e.Left, schema)
			rt := inferExprType(e.Right, schema)
			if isFloatType(lt) || isFloatType(rt) {
				return catalog.TypeFloat64
			}
			if isIntType(lt) && isIntType(rt) {
				return catalog.TypeInt64
			}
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
	case *parser.CaseExpr:
		for _, w := range e.Whens {
			if dt := inferExprType(w.Then, schema); dt != catalog.TypeUnknown {
				return dt
			}
		}
		if e.Else != nil {
			return inferExprType(e.Else, schema)
		}
	}
	return catalog.TypeUnknown
}

func (p *ProjectionExecutor) Init() error {
	if p.missingCol != "" {
		return fmt.Errorf("column %q does not exist", p.missingCol)
	}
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
	if p.projKernels != nil {
		for outIdx, k := range p.projKernels {
			if err := k.evalProj(inChunk, &p.outChunk.Columns[outIdx]); err != nil {
				return nil, err
			}
		}
		p.outChunk.Length = inChunk.Length
		p.outChunk.RawLen = inChunk.Length
		return p.outChunk, nil
	}

	childSchema := p.child.Schema()
	for i := 0; i < inChunk.Length; i++ {
		inChunk.GetRow(i, p.inRow)
		if err := p.evalRowToOut(childSchema); err != nil {
			return nil, err
		}
		p.outChunk.AppendRow(p.outRow)
	}
	return p.outChunk, nil
}

func copyProjectedColumns(in, out *BatchChunk, colMap []int) {
	n := in.Length
	for outIdx, inIdx := range colMap {
		copyColumnSlice(&in.Columns[inIdx], &out.Columns[outIdx], in)
	}
	out.Length = n
	out.RawLen = n
}

func (p *ProjectionExecutor) evalRowToOut(childSchema []catalog.Column) error {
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
			return err
		}
		if outIdx < len(p.outRow) {
			p.outRow[outIdx] = val
			outIdx++
		}
	}
	return nil
}

func (p *ProjectionExecutor) Close() error {
	if p.outChunk != nil {
		FreeChunk(p.outChunk)
		p.outChunk = nil
	}
	return p.child.Close()
}
