package executor

import (
	"math"

	"gosql/internal/catalog"
	"gosql/internal/sql/parser"
)

func (t *fastGroupTable) mergeFrom(other *fastGroupTable) {
	if other == nil {
		return
	}
	numItems := len(t.spec.fnKinds)
	if other.hasNull {
		if !t.hasNull {
			t.hasNull = true
			t.nullAcc = other.nullAcc
		} else {
			mergeGroupAccSlices(t.spec, t.nullAcc, other.nullAcc)
		}
	}
	for i := range other.slots {
		os := &other.slots[i]
		var dstAcc []fastGroupAcc
		if t.spec.isIntKey {
			if gi, ok := t.intMap[os.keyI]; ok {
				dstAcc = t.slots[gi].accs
			} else {
				gi = int32(len(t.slots))
				t.intMap[os.keyI] = gi
				cp := make([]fastGroupAcc, numItems)
				copy(cp, os.accs)
				t.slots = append(t.slots, fastGroupSlot{keyI: os.keyI, accs: cp})
				continue
			}
		} else {
			if gi, ok := t.strMap[os.keyS]; ok {
				dstAcc = t.slots[gi].accs
			} else {
				gi = int32(len(t.slots))
				t.strMap[os.keyS] = gi
				cp := make([]fastGroupAcc, numItems)
				copy(cp, os.accs)
				t.slots = append(t.slots, fastGroupSlot{keyS: os.keyS, accs: cp})
				continue
			}
		}
		mergeGroupAccSlices(t.spec, dstAcc, os.accs)
	}
}

func mergeGroupAccSlices(spec *fastGroupSpec, dst, src []fastGroupAcc) {
	for i, fn := range spec.fnKinds {
		if fn == aggFnGroupKey {
			continue
		}
		d, s := &dst[i], &src[i]
		d.count += s.count
		if s.hasSum {
			d.sum += s.sum
			d.hasSum = true
		}
		if s.hasMM {
			dt := spec.argTypes[i]
			if !d.hasMM {
				d.hasMM = true
				d.minI, d.maxI = s.minI, s.maxI
				d.minF, d.maxF = s.minF, s.maxF
				d.minS, d.maxS = s.minS, s.maxS
			} else if isIntType(dt) {
				if s.minI < d.minI {
					d.minI = s.minI
				}
				if s.maxI > d.maxI {
					d.maxI = s.maxI
				}
			} else if isFloatType(dt) {
				if s.minF < d.minF {
					d.minF = s.minF
				}
				if s.maxF > d.maxF {
					d.maxF = s.maxF
				}
			} else {
				if s.minS < d.minS {
					d.minS = s.minS
				}
				if s.maxS > d.maxS {
					d.maxS = s.maxS
				}
			}
		}
	}
}

func (t *fastGroupTable) materialize(having parser.Expression) [][]any {
	var rows [][]any
	emit := func(isNull bool, keyI int64, keyS string, accs []fastGroupAcc) {
		out := buildFastGroupRow(t.spec, isNull, keyI, keyS, accs)
		if having != nil {
			res, err := EvalRow(having, t.spec.schema, out)
			if err != nil {
				return
			}
			b, ok := toBool(res)
			if !ok || !b {
				return
			}
		}
		rows = append(rows, out)
	}
	for i := range t.slots {
		sl := &t.slots[i]
		emit(false, sl.keyI, sl.keyS, sl.accs)
	}
	if t.hasNull {
		emit(true, 0, "", t.nullAcc)
	}
	return rows
}

func buildFastGroupRow(spec *fastGroupSpec, isNull bool, keyI int64, keyS string, accs []fastGroupAcc) []any {
	out := make([]any, len(spec.fnKinds))
	for i, fn := range spec.fnKinds {
		if fn == aggFnGroupKey {
			if isNull {
				out[i] = nil
			} else if spec.isIntKey {
				if spec.grpType == catalog.TypeBool {
					out[i] = keyI != 0
				} else {
					out[i] = keyI
				}
			} else {
				out[i] = keyS
			}
			continue
		}
		acc := &accs[i]
		switch fn {
		case aggFnCountStar, aggFnCountCol:
			out[i] = acc.count
		case aggFnSum:
			if !acc.hasSum {
				out[i] = nil
			} else if !math.IsNaN(acc.sum) {
				out[i] = acc.sum
			}
		case aggFnAvg:
			if acc.count == 0 {
				out[i] = nil
			} else {
				out[i] = acc.sum / float64(acc.count)
			}
		case aggFnMin:
			if !acc.hasMM {
				out[i] = nil
			} else if isIntType(spec.argTypes[i]) {
				out[i] = acc.minI
			} else if isFloatType(spec.argTypes[i]) {
				out[i] = acc.minF
			} else {
				out[i] = acc.minS
			}
		case aggFnMax:
			if !acc.hasMM {
				out[i] = nil
			} else if isIntType(spec.argTypes[i]) {
				out[i] = acc.maxI
			} else if isFloatType(spec.argTypes[i]) {
				out[i] = acc.maxF
			} else {
				out[i] = acc.maxS
			}
		}
	}
	return out
}
