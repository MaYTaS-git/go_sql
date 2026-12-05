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
	grpCol    int
	grpType   catalog.DataType
	isIntKey  bool
	isStrKey  bool
	fnKinds   []uint8
	argCols   []int
	argTypes  []catalog.DataType
	schema    []catalog.Column
	items     []parser.SelectItem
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

type fastGroupSlot struct {
	keyI int64
	keyS string
	accs []fastGroupAcc
}

type fastGroupTable struct {
	spec    *fastGroupSpec
	intMap  map[int64]int32
	strMap  map[string]int32
	slots   []fastGroupSlot
	hasNull bool
	nullAcc []fastGroupAcc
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
	t := &fastGroupTable{spec: spec}
	if spec.isIntKey {
		t.intMap = make(map[int64]int32, 64)
	} else {
		t.strMap = make(map[string]int32, 64)
	}
	return t
}

func (t *fastGroupTable) accumulateChunk(chunk *BatchChunk) {
	n := chunk.Length
	if n == 0 {
		return
	}
	spec := t.spec
	gVec := &chunk.Columns[spec.grpCol]
	gNulls := gVec.Nulls
	numItems := len(spec.fnKinds)

	for rowIdx := 0; rowIdx < n; rowIdx++ {
		actual := rowIdx
		if chunk.HasSel {
			actual = int(chunk.SelVector[rowIdx])
		}
		var accs []fastGroupAcc
		if gNulls[actual] {
			if !t.hasNull {
				t.hasNull = true
				t.nullAcc = make([]fastGroupAcc, numItems)
			}
			accs = t.nullAcc
		} else if spec.isIntKey {
			var k int64
			if spec.grpType == catalog.TypeBool {
				if gVec.Bools[actual] {
					k = 1
				}
			} else {
				k = gVec.Int64s[actual]
			}
			gIdx, ok := t.intMap[k]
			if !ok {
				gIdx = int32(len(t.slots))
				t.intMap[k] = gIdx
				t.slots = append(t.slots, fastGroupSlot{keyI: k, accs: make([]fastGroupAcc, numItems)})
			}
			accs = t.slots[gIdx].accs
		} else {
			k := gVec.Strings[actual]
			gIdx, ok := t.strMap[k]
			if !ok {
				kc := strings.Clone(k)
				gIdx = int32(len(t.slots))
				t.strMap[kc] = gIdx
				t.slots = append(t.slots, fastGroupSlot{keyS: kc, accs: make([]fastGroupAcc, numItems)})
			}
			accs = t.slots[gIdx].accs
		}

		for si := 0; si < numItems; si++ {
			fn := spec.fnKinds[si]
			if fn == aggFnGroupKey {
				continue
			}
			acc := &accs[si]
			if fn == aggFnCountStar {
				acc.count++
				continue
			}
			cv := &chunk.Columns[spec.argCols[si]]
			if cv.Nulls[actual] {
				continue
			}
			dt := spec.argTypes[si]
			switch fn {
			case aggFnCountCol:
				acc.count++
			case aggFnSum, aggFnAvg:
				if isFloatType(dt) {
					acc.sum += cv.Float64s[actual]
				} else {
					acc.sum += float64(cv.Int64s[actual])
				}
				acc.count++
				acc.hasSum = true
			case aggFnMin:
				accMin(acc, cv, actual, dt)
			case aggFnMax:
				accMax(acc, cv, actual, dt)
			}
		}
	}
}

func accMin(acc *fastGroupAcc, cv *ColumnVector, row int, dt catalog.DataType) {
	if isIntType(dt) {
		v := cv.Int64s[row]
		if !acc.hasMM || v < acc.minI {
			acc.minI, acc.hasMM = v, true
		}
	} else if isFloatType(dt) {
		v := cv.Float64s[row]
		if !acc.hasMM || v < acc.minF {
			acc.minF, acc.hasMM = v, true
		}
	} else {
		v := cv.Strings[row]
		if !acc.hasMM || v < acc.minS {
			acc.minS, acc.hasMM = strings.Clone(v), true
		}
	}
}

func accMax(acc *fastGroupAcc, cv *ColumnVector, row int, dt catalog.DataType) {
	if isIntType(dt) {
		v := cv.Int64s[row]
		if !acc.hasMM || v > acc.maxI {
			acc.maxI, acc.hasMM = v, true
		}
	} else if isFloatType(dt) {
		v := cv.Float64s[row]
		if !acc.hasMM || v > acc.maxF {
			acc.maxF, acc.hasMM = v, true
		}
	} else {
		v := cv.Strings[row]
		if !acc.hasMM || v > acc.maxS {
			acc.maxS, acc.hasMM = strings.Clone(v), true
		}
	}
}
