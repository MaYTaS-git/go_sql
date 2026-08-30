package executor

import (
	"fmt"
	"strings"

	"gosql/internal/catalog"
	"gosql/internal/sql/parser"
)

// ProjectionExecutor evaluates expressions to construct the final output tuple columns.
type ProjectionExecutor struct {
	child       Executor
	selectItems []parser.SelectItem
	schema      []catalog.Column
	outChunk    *BatchChunk
	inRow       []any
	outRow      []any
}

// NewProjectionExecutor creates a new projection operator.
func NewProjectionExecutor(child Executor, items []parser.SelectItem) *ProjectionExecutor {
	childSchema := child.Schema()
	var outSchema []catalog.Column

	for idx, item := range items {
		if item.IsAll {
			outSchema = append(outSchema, childSchema...)
			continue
		}
		name := item.Alias
		colType := catalog.TypeUnknown

		if colRef, ok := item.Expr.(*parser.ColumnRefExpr); ok {
			if name == "" {
				name = colRef.Name
			}
			for _, c := range childSchema {
				if strings.EqualFold(c.Name, colRef.Name) {
					colType = c.Type
					break
				}
			}
		} else if name == "" {
			name = fmt.Sprintf("col_%d", idx+1)
		}

		outSchema = append(outSchema, catalog.Column{
			ID:   uint32(idx + 1),
			Name: name,
			Type: colType,
		})
	}

	return &ProjectionExecutor{
		child:       child,
		selectItems: items,
		schema:      outSchema,
		inRow:       make([]any, len(childSchema)),
		outRow:      make([]any, len(outSchema)),
	}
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

	if p.outChunk == nil {
		p.outChunk = AllocChunk(p.schema)
	} else {
		p.outChunk.Reset()
	}

	childSchema := p.child.Schema()

	for i := 0; i < inChunk.Length; i++ {
		inChunk.GetRow(i, p.inRow)
		p.evalRowToOut(childSchema)
		p.outChunk.AppendRow(p.outRow)
	}

	return p.outChunk, nil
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
