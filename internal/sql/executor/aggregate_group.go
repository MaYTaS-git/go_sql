package executor

import (
	"strings"

	"gosql/internal/catalog"
	"gosql/internal/sql/parser"
)

const (
	aggFnNone uint8 = iota
	aggFnGroupKey
	aggFnCountStar
	aggFnCountCol
	aggFnSum
	aggFnAvg
	aggFnMin
	aggFnMax
)

type fastGroupSpec struct {
	grpCol   int
	grpType  catalog.DataType
	isIntKey bool
	isStrKey bool
	fnKinds  []uint8
	argCols  []int
	argTypes []catalog.DataType
	schema   []catalog.Column
	items    []parser.SelectItem
}

type fastGroupAcc struct {
	count  int64
	sum    float64
	hasSum bool
	minI   int64
	maxI   int64
	minF   float64
	maxF   float64
	minS   string
	maxS   string
	hasMM  bool
}

type fastGroupTable struct {
	spec     *fastGroupSpec
	numItems int
	numSlots int
	intTbl   fastIntMap
	strTbl   fastStrMap
	keysI    []int64
	keysS    []string
	accFlat  []fastGroupAcc
	slab     strSlab
	hasNull  bool
	nullAcc  []fastGroupAcc
}

func compileFastGroupSpec(groupBy []parser.Expression, items []parser.SelectItem, childSchema, outSchema []catalog.Column) (*fastGroupSpec, bool) {
	if len(groupBy) != 1 {
		return nil, false
	}
	cr, ok := groupBy[0].(*parser.ColumnRefExpr)
	if !ok {
		return nil, false
	}
	grpCol := resolveColumnIndex(childSchema, cr.Table, cr.Name)
	if grpCol < 0 {
		return nil, false
	}
	grpType := childSchema[grpCol].Type
	isInt := isIntType(grpType) || grpType == catalog.TypeBool
	isStr := isStrCol(grpType)
	if !isInt && !isStr {
		return nil, false
	}

	fnKinds := make([]uint8, len(items))
	argCols := make([]int, len(items))
	argTypes := make([]catalog.DataType, len(items))

	for i, it := range items {
		argCols[i] = -1
		if cRef, ok := it.Expr.(*parser.ColumnRefExpr); ok {
			ci := resolveColumnIndex(childSchema, cRef.Table, cRef.Name)
			if ci != grpCol {
				return nil, false
			}
			fnKinds[i] = aggFnGroupKey
			argCols[i] = grpCol
			argTypes[i] = grpType
			continue
		}
		fn, ok := it.Expr.(*parser.FuncCallExpr)
		if !ok || fn.Distinct || !isAggregateFunc(fn.Name) {
			return nil, false
		}
		upper := strings.ToUpper(fn.Name)
		if upper == "ARRAY_AGG" {
			return nil, false
		}
		if upper == "COUNT" && (fn.IsStar || len(fn.Args) == 0) {
			fnKinds[i] = aggFnCountStar
			continue
		}
		if len(fn.Args) != 1 {
			return nil, false
		}
		argRef, ok := fn.Args[0].(*parser.ColumnRefExpr)
		if !ok {
			return nil, false
		}
		ac := resolveColumnIndex(childSchema, argRef.Table, argRef.Name)
		if ac < 0 {
			return nil, false
		}
		at := childSchema[ac].Type
		if !(isIntType(at) || isFloatType(at) || (upper == "COUNT" && (isStrCol(at) || at == catalog.TypeBool)) || ((upper == "MIN" || upper == "MAX") && isStrCol(at))) {
			return nil, false
		}
		argCols[i] = ac
		argTypes[i] = at
		switch upper {
		case "COUNT":
			fnKinds[i] = aggFnCountCol
		case "SUM":
			fnKinds[i] = aggFnSum
		case "AVG":
			fnKinds[i] = aggFnAvg
		case "MIN":
			fnKinds[i] = aggFnMin
		case "MAX":
			fnKinds[i] = aggFnMax
		default:
			return nil, false
		}
	}

	return &fastGroupSpec{
		grpCol:   grpCol,
		grpType:  grpType,
		isIntKey: isInt,
		isStrKey: isStr,
		fnKinds:  fnKinds,
		argCols:  argCols,
		argTypes: argTypes,
		schema:   outSchema,
		items:    items,
	}, true
}

func newFastGroupTable(spec *fastGroupSpec) *fastGroupTable {
	t := &fastGroupTable{spec: spec, numItems: len(spec.fnKinds)}
	if spec.isIntKey {
		t.intTbl.init(64)
	} else {
		t.strTbl.init(64)
	}
	return t
}

func (t *fastGroupTable) rowCount() int {
	n := t.numSlots
	if t.hasNull {
		n++
	}
	return n
}

func (t *fastGroupTable) resetForSpill() {
	t.keysI, t.keysS, t.accFlat = nil, nil, nil
	t.intTbl.entries, t.strTbl.entries = nil, nil
	t.slab = strSlab{}
	t.nullAcc = nil
	t.numSlots = 0
	t.hasNull = false
}

func (t *fastGroupTable) ensureNullAcc() {
	if !t.hasNull {
		t.hasNull = true
		t.nullAcc = make([]fastGroupAcc, t.numItems)
	}
}
