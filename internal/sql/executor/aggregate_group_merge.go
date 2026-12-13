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
	ni := t.numItems
	if other.hasNull {
		if !t.hasNull {
			t.ensureNullAcc()
		}
		mergeGroupAccSlices(t.spec, t.nullAcc, other.nullAcc, &t.slab)
	}
	for i := 0; i < other.numSlots; i++ {
		srcAcc := other.accFlat[i*ni : (i+1)*ni]
		var gi int32
		var existed bool
		if t.spec.isIntKey {
			gi, existed = t.getOrInsertIntFlag(other.keysI[i])
		} else {
			gi, existed = t.getOrInsertStrFlag(other.keysS[i])
		}
		dstAcc := t.accFlat[int(gi)*ni : (int(gi)+1)*ni]
		if !existed {
			copy(dstAcc, srcAcc)
			t.internAccStrings(dstAcc)
			continue
		}
		mergeGroupAccSlices(t.spec, dstAcc, srcAcc, &t.slab)
	}
}

func (t *fastGroupTable) internAccStrings(accs []fastGroupAcc) {
	for i, fn := range t.spec.fnKinds {
		if (fn == aggFnMin || fn == aggFnMax) && accs[i].hasMM && isStrCol(t.spec.argTypes[i]) {
			if fn == aggFnMin {
				accs[i].minS = t.slab.intern(accs[i].minS)
			} else {
				accs[i].maxS = t.slab.intern(accs[i].maxS)
			}
		}
	}
}

func mergeGroupAccSlices(spec *fastGroupSpec, dst, src []fastGroupAcc, slab *strSlab) {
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
				if isStrCol(dt) {
					d.minS = slab.intern(s.minS)
					d.maxS = slab.intern(s.maxS)
				}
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
					d.minS = slab.intern(s.minS)
				}
				if s.maxS > d.maxS {
					d.maxS = slab.intern(s.maxS)
				}
			}
		}
	}
}

func (t *fastGroupTable) materialize(having parser.Expression) [][]any {
	rows := make([][]any, 0, t.rowCount())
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
	ni := t.numItems
	for i := 0; i < t.numSlots; i++ {
		var keyI int64
		var keyS string
		if t.spec.isIntKey {
			keyI = t.keysI[i]
		} else {
			keyS = t.keysS[i]
		}
		emit(false, keyI, keyS, t.accFlat[i*ni:(i+1)*ni])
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
