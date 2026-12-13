package executor

import (
	"unsafe"

	"gosql/internal/catalog"
)

func (gs *groupAggSpillState) writeSavedGroup(key string, grp *aggGroup) error {
	p := hashKeyString(key)
	rec := make([]any, 0, 4+len(grp.firstRow)+len(grp.states)*7)
	rec = append(rec, "__GSTATE__", key, int64(len(grp.firstRow)))
	rec = append(rec, grp.firstRow...)
	rec = append(rec, int64(len(grp.states)))
	for i := range grp.states {
		st := &grp.states[i]
		rec = append(rec, st.fnName, st.count, st.sum, st.hasSum, st.minVal, st.maxVal, int64(len(st.arrVals)))
		rec = append(rec, st.arrVals...)
	}
	return gs.writers[p].writeRow(rec)
}

func convertFastGroupAccs(spec *fastGroupSpec, accs []fastGroupAcc, baseStates []aggItemState) []aggItemState {
	states := make([]aggItemState, len(baseStates))
	for i := range states {
		states[i] = baseStates[i]
		if i >= len(spec.fnKinds) || spec.fnKinds[i] == aggFnGroupKey {
			continue
		}
		acc := &accs[i]
		states[i].count = acc.count
		states[i].sum = acc.sum
		states[i].hasSum = acc.hasSum
		if acc.hasMM {
			dt := spec.argTypes[i]
			if spec.fnKinds[i] == aggFnMin {
				if isIntType(dt) {
					states[i].minVal = acc.minI
				} else if isFloatType(dt) {
					states[i].minVal = acc.minF
				} else {
					states[i].minVal = acc.minS
				}
			} else if spec.fnKinds[i] == aggFnMax {
				if isIntType(dt) {
					states[i].maxVal = acc.maxI
				} else if isFloatType(dt) {
					states[i].maxVal = acc.maxF
				} else {
					states[i].maxVal = acc.maxS
				}
			}
		}
	}
	return states
}

func spillFastGroupTable(gs *groupAggSpillState, tbl *fastGroupTable, a *AggregateExecutor, childSchema []catalog.Column) error {
	spec := tbl.spec
	baseStates := a.initGroupStates(childSchema)
	var keyBuf [64]byte
	var keyTmp [1]any
	flushOne := func(keyVal any, accs []fastGroupAcc) error {
		row := make([]any, len(childSchema))
		row[spec.grpCol] = keyVal
		keyTmp[0] = keyVal
		key := string(appendDistinctKey(keyBuf[:0], keyTmp[:]))
		return gs.writeSavedGroup(key, &aggGroup{
			firstRow: row,
			states:   convertFastGroupAccs(spec, accs, baseStates),
		})
	}
	if tbl.hasNull {
		if err := flushOne(nil, tbl.nullAcc); err != nil {
			return err
		}
	}
	ni := tbl.numItems
	for i := 0; i < tbl.numSlots; i++ {
		accs := tbl.accFlat[i*ni : (i+1)*ni]
		var kv any
		if spec.isIntKey {
			if spec.grpType == catalog.TypeBool {
				kv = tbl.keysI[i] != 0
			} else {
				kv = tbl.keysI[i]
			}
		} else {
			kv = tbl.keysS[i]
		}
		if err := flushOne(kv, accs); err != nil {
			return err
		}
	}
	tbl.resetForSpill()
	return nil
}

func (a *AggregateExecutor) runFastGroupBudget(spec *fastGroupSpec, childSchema []catalog.Column, budget int64) error {
	tbl := newFastGroupTable(spec)
	var gs *groupAggSpillState
	rowBuf := make([]any, len(childSchema))
	keyBytes := make([]byte, 0, 64)
	var keyTmp [1]any
	for {
		chunk, err := a.child.Next()
		if err != nil {
			gs.close()
			return err
		}
		if chunk == nil {
			break
		}
		if gs != nil {
			for r := 0; r < chunk.Length; r++ {
				chunk.GetRow(r, rowBuf)
				keyTmp[0] = rowBuf[spec.grpCol]
				keyBytes = appendDistinctKey(keyBytes[:0], keyTmp[:])
				if err := gs.writeRawRow(string(keyBytes), rowBuf); err != nil {
					gs.close()
					return err
				}
			}
			continue
		}
		tbl.accumulateChunk(chunk)
		if int64(tbl.numSlots)*96 > budget {
			if gs, err = newGroupAggSpill(len(childSchema)); err != nil {
				return err
			}
			if err := spillFastGroupTable(gs, tbl, a, childSchema); err != nil {
				gs.close()
				return err
			}
		}
	}
	if gs != nil {
		gs.closeWriters()
		gs.childSchema = childSchema
		a.spill = gs
		return nil
	}
	if a.having != nil {
		a.rows = tbl.materialize(a.having)
		return nil
	}
	a.fastTbl = tbl
	a.fastPos = 0
	return nil
}

func (a *AggregateExecutor) runGenericGroupBudget(childSchema []catalog.Column, budget int64) error {
	groups := make(map[string]*aggGroup)
	groupOrder := make([]string, 0, 64)
	rowBuf := make([]any, len(childSchema))
	keyVals := make([]any, len(a.groupBy))
	keyBytes := make([]byte, 0, 64)
	var gs *groupAggSpillState

	for {
		chunk, err := a.child.Next()
		if err != nil {
			gs.close()
			return err
		}
		if chunk == nil {
			break
		}
		for r := 0; r < chunk.Length; r++ {
			chunk.GetRow(r, rowBuf)
			for gi, gExpr := range a.groupBy {
				keyVals[gi], _ = EvalRow(gExpr, childSchema, rowBuf)
			}
			keyBytes = appendDistinctKey(keyBytes[:0], keyVals)
			keyView := unsafe.String(unsafe.SliceData(keyBytes), len(keyBytes))
			if gs != nil {
				if err := gs.writeRawRow(string(keyBytes), rowBuf); err != nil {
					gs.close()
					return err
				}
				continue
			}
			grp, ok := groups[keyView]
			if !ok {
				keyOwned := string(keyBytes)
				rowCopy := make([]any, len(rowBuf))
				copy(rowCopy, rowBuf)
				CloneRowStrings(rowCopy)
				grp = &aggGroup{firstRow: rowCopy, states: a.initGroupStates(childSchema)}
				groups[keyOwned] = grp
				groupOrder = append(groupOrder, keyOwned)
				if int64(len(groups))*160 > budget {
					if gs, err = newGroupAggSpill(len(childSchema)); err != nil {
						return err
					}
					for k2, g2 := range groups {
						if err := gs.writeSavedGroup(k2, g2); err != nil {
							gs.close()
							return err
						}
					}
					groups, groupOrder = nil, nil
					continue
				}
			}
			for si := range grp.states {
				st := &grp.states[si]
				if st.fnName == "" {
					continue
				}
				if st.fnName == "COUNT" && (st.isStar || st.argExpr == nil) {
					st.count++
					continue
				}
				if v, err := EvalRow(st.argExpr, childSchema, rowBuf); err == nil {
					accumulateValue(st, v)
				}
			}
		}
	}
	if gs != nil {
		gs.closeWriters()
		gs.childSchema = childSchema
		a.spill = gs
		return nil
	}
	for _, key := range groupOrder {
		grp := groups[key]
		outRow, evalSchema, evalRow := finalizeGroupCompoundRow(a.items, a.compound, childSchema, grp.firstRow, grp.states)
		if a.having != nil {
			hExpr, hSchema, hRow := a.having, a.schema, outRow
			if a.compound != nil && a.compound.evalHaving != nil {
				hExpr, hSchema, hRow = a.compound.evalHaving, evalSchema, evalRow
			}
			res, err := EvalRow(hExpr, hSchema, hRow)
			if err != nil {
				continue
			}
			if b, ok := toBool(res); !ok || !b {
				continue
			}
		}
		a.rows = append(a.rows, outRow)
	}
	return nil
}
