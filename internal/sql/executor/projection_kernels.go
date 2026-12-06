package executor

import (
	"math"
	"strings"

	"gosql/internal/catalog"
	"gosql/internal/sql/parser"
)

type projKernel interface {
	evalProj(in *BatchChunk, out *ColumnVector) error
}

func compileProjKernels(items []parser.SelectItem, inSchema, outSchema []catalog.Column) []projKernel {
	if len(items) != len(outSchema) {
		return nil
	}
	kernels := make([]projKernel, len(items))
	for i, it := range items {
		if it.IsAll {
			return nil
		}
		k := compileSingleProjKernel(it.Expr, inSchema, outSchema[i].Type)
		if k == nil {
			return nil
		}
		kernels[i] = k
	}
	return kernels
}

func compileSingleProjKernel(expr parser.Expression, inSchema []catalog.Column, outType catalog.DataType) projKernel {
	switch e := expr.(type) {
	case *parser.ColumnRefExpr:
		if e.Name == "*" {
			return nil
		}
		if ci := resolveColumnIndex(inSchema, e.Table, e.Name); ci >= 0 {
			return &projColPass{inCol: ci}
		}
	case *parser.LiteralExpr:
		return &projLitKernel{val: e.Value, outType: outType}
	case *parser.FuncCallExpr:
		name := strings.ToUpper(e.Name)
		if (name == "UPPER" || name == "LOWER") && len(e.Args) == 1 {
			if cr, ok := e.Args[0].(*parser.ColumnRefExpr); ok {
				if ci := resolveColumnIndex(inSchema, cr.Table, cr.Name); ci >= 0 && isStrCol(inSchema[ci].Type) {
					return &projStrCaseKernel{inCol: ci, upper: name == "UPPER"}
				}
			}
		}
		if (name == "COSINE_DISTANCE" || name == "L2_DISTANCE" || name == "INNER_PRODUCT") && len(e.Args) == 2 {
			if k := compileVecDistProj(name, e.Args[0], e.Args[1], inSchema); k != nil {
				return k
			}
		}
	case *parser.BinaryOpExpr:
		if e.Op == "<=>" || e.Op == "<->" || e.Op == "<#>" {
			opName := "COSINE_DISTANCE"
			if e.Op == "<->" {
				opName = "L2_DISTANCE"
			} else if e.Op == "<#>" {
				opName = "NEG_INNER_PRODUCT"
			}
			if k := compileVecDistProj(opName, e.Left, e.Right, inSchema); k != nil {
				return k
			}
		}
		if e.Op == "+" || e.Op == "-" || e.Op == "*" || e.Op == "/" {
			return compileArithProj(e, inSchema, outType)
		}
	}
	return nil
}

func isStrCol(dt catalog.DataType) bool {
	return dt == catalog.TypeString || dt == catalog.TypeJSON || dt == catalog.TypeUUID || dt == catalog.TypeNumeric
}

func compileVecDistProj(opName string, left, right parser.Expression, inSchema []catalog.Column) projKernel {
	var colExpr *parser.ColumnRefExpr
	var vecExpr parser.Expression
	if cr, ok := left.(*parser.ColumnRefExpr); ok {
		colExpr, vecExpr = cr, right
	} else if cr, ok := right.(*parser.ColumnRefExpr); ok {
		colExpr, vecExpr = cr, left
	}
	if colExpr == nil {
		return nil
	}
	ci := resolveColumnIndex(inSchema, colExpr.Table, colExpr.Name)
	if ci < 0 || inSchema[ci].Type != catalog.TypeVector {
		return nil
	}
	var qVec []float64
	switch v := vecExpr.(type) {
	case *parser.VectorLiteralExpr:
		qVec = v.Values
	case *parser.LiteralExpr:
		parsed, err := ToVector(v.Value)
		if err != nil {
			return nil
		}
		qVec = parsed
	default:
		return nil
	}
	var normSq float64
	for _, x := range qVec {
		normSq += x * x
	}
	return &projVecDistKernel{
		inCol:     ci,
		op:        opName,
		qVec:      qVec,
		sqrtNormB: math.Sqrt(normSq),
	}
}

func compileArithProj(e *parser.BinaryOpExpr, inSchema []catalog.Column, outType catalog.DataType) projKernel {
	lc, lIsCol := e.Left.(*parser.ColumnRefExpr)
	rc, rIsCol := e.Right.(*parser.ColumnRefExpr)
	ll, lIsLit := e.Left.(*parser.LiteralExpr)
	rl, rIsLit := e.Right.(*parser.LiteralExpr)

	if lIsCol && rIsLit {
		ci := resolveColumnIndex(inSchema, lc.Table, lc.Name)
		if ci < 0 {
			return nil
		}
		if outType == catalog.TypeInt64 && isIntType(inSchema[ci].Type) && e.Op != "/" {
			if iv, ok := toInt64Lit(rl.Value); ok {
				return &projIntColLit{inCol: ci, op: e.Op, lit: iv}
			}
		}
		if fv, ok := toFloat64(rl.Value); ok && (isFloatType(inSchema[ci].Type) || isIntType(inSchema[ci].Type)) {
			return &projFloatColLit{inCol: ci, inIsInt: isIntType(inSchema[ci].Type), op: e.Op, lit: fv}
		}
	} else if rIsCol && lIsLit {
		ci := resolveColumnIndex(inSchema, rc.Table, rc.Name)
		if ci < 0 {
			return nil
		}
		if outType == catalog.TypeInt64 && isIntType(inSchema[ci].Type) && e.Op != "/" {
			if iv, ok := toInt64Lit(ll.Value); ok {
				return &projIntLitCol{inCol: ci, op: e.Op, lit: iv}
			}
		}
		if fv, ok := toFloat64(ll.Value); ok && (isFloatType(inSchema[ci].Type) || isIntType(inSchema[ci].Type)) {
			return &projFloatLitCol{inCol: ci, inIsInt: isIntType(inSchema[ci].Type), op: e.Op, lit: fv}
		}
	} else if lIsCol && rIsCol {
		c1 := resolveColumnIndex(inSchema, lc.Table, lc.Name)
		c2 := resolveColumnIndex(inSchema, rc.Table, rc.Name)
		if c1 < 0 || c2 < 0 {
			return nil
		}
		t1, t2 := inSchema[c1].Type, inSchema[c2].Type
		if outType == catalog.TypeInt64 && isIntType(t1) && isIntType(t2) && e.Op != "/" {
			return &projIntColCol{c1: c1, c2: c2, op: e.Op}
		}
		if (isFloatType(t1) || isIntType(t1)) && (isFloatType(t2) || isIntType(t2)) {
			return &projFloatColCol{c1: c1, c2: c2, int1: isIntType(t1), int2: isIntType(t2), op: e.Op}
		}
	}
	return nil
}

type projColPass struct{ inCol int }

func (k *projColPass) evalProj(in *BatchChunk, out *ColumnVector) error {
	copyColumnSlice(&in.Columns[k.inCol], out, in)
	return nil
}

type projLitKernel struct {
	val     any
	outType catalog.DataType
}

func (k *projLitKernel) evalProj(in *BatchChunk, out *ColumnVector) error {
	n := in.Length
	if k.val == nil {
		for i := range n {
			out.Nulls[i] = true
		}
		return nil
	}
	clear(out.Nulls[:n])
	switch k.outType {
	case catalog.TypeInt64, catalog.TypeInt32, catalog.TypeInt16, catalog.TypeTimestamp:
		v, _ := toInt64Lit(k.val)
		for i := range n {
			out.Int64s[i] = v
		}
	case catalog.TypeFloat64, catalog.TypeFloat32:
		v, _ := toFloat64(k.val)
		for i := range n {
			out.Float64s[i] = v
		}
	case catalog.TypeBool:
		v, _ := k.val.(bool)
		for i := range n {
			out.Bools[i] = v
		}
	default:
		s, _ := k.val.(string)
		for i := range n {
			out.Strings[i] = s
		}
	}
	return nil
}

type projStrCaseKernel struct {
	inCol int
	upper bool
}

func (k *projStrCaseKernel) evalProj(in *BatchChunk, out *ColumnVector) error {
	src := &in.Columns[k.inCol]
	n := in.Length
	for i := range n {
		actual := i
		if in.HasSel {
			actual = int(in.SelVector[i])
		}
		if src.Nulls[actual] {
			out.Nulls[i] = true
			continue
		}
		out.Nulls[i] = false
		if k.upper {
			out.Strings[i] = strings.ToUpper(src.Strings[actual])
		} else {
			out.Strings[i] = strings.ToLower(src.Strings[actual])
		}
	}
	return nil
}

type projVecDistKernel struct {
	inCol     int
	op        string
	qVec      []float64
	sqrtNormB float64
}

func (k *projVecDistKernel) evalProj(in *BatchChunk, out *ColumnVector) error {
	src := &in.Columns[k.inCol]
	n := in.Length
	for i := range n {
		actual := i
		if in.HasSel {
			actual = int(in.SelVector[i])
		}
		if src.Nulls[actual] {
			out.Nulls[i] = true
			continue
		}
		out.Nulls[i] = false
		vec := src.Vectors[actual]
		switch k.op {
		case "COSINE_DISTANCE":
			out.Float64s[i] = CosineDistancePreNorm(vec, k.qVec, k.sqrtNormB)
		case "L2_DISTANCE":
			out.Float64s[i] = L2Distance(vec, k.qVec)
		case "NEG_INNER_PRODUCT":
			out.Float64s[i] = -InnerProduct(vec, k.qVec)
		default:
			out.Float64s[i] = InnerProduct(vec, k.qVec)
		}
	}
	return nil
}
