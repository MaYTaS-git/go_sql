package executor

import (
	"encoding/binary"
	"math"
	"unsafe"

	"gosql/internal/catalog"
)

// DistinctExecutor deduplicates output rows while preserving order.
type DistinctExecutor struct {
	child    Executor
	seen     map[string]struct{}
	seenInt  map[int64]struct{}
	seenStr  map[string]struct{}
	strSlab  []byte
	sawNull  bool
	outChunk *BatchChunk
	rowBuf   []any
	keyBuf   []byte
	spill    *distinctSpillState
}

// NewDistinctExecutor creates a DISTINCT filter operator.
func NewDistinctExecutor(child Executor) *DistinctExecutor {
	return &DistinctExecutor{
		child:  child,
		rowBuf: make([]any, len(child.Schema())),
	}
}

func (d *DistinctExecutor) Init() error {
	if d.spill != nil {
		d.spill.close()
		d.spill = nil
	}
	d.seen = make(map[string]struct{})
	d.seenInt = make(map[int64]struct{})
	d.seenStr = make(map[string]struct{})
	d.strSlab = nil
	d.sawNull = false
	return d.child.Init()
}

func (d *DistinctExecutor) Schema() []catalog.Column { return d.child.Schema() }

func (d *DistinctExecutor) Next() (*BatchChunk, error) {
	if d.outChunk == nil {
		d.outChunk = AllocChunk(d.child.Schema())
	}
	if d.spill != nil {
		return d.spill.nextChunk(d.outChunk)
	}
	schema := d.child.Schema()
	singleInt := len(schema) == 1 && isIntType(schema[0].Type)
	singleStr := len(schema) == 1 && isStrCol(schema[0].Type)
	budget := QuerySpillBudget()

	for {
		chunk, err := d.child.Next()
		if err != nil || chunk == nil {
			return nil, err
		}
		d.outChunk.Reset()
		if singleInt {
			d.dedupIntCol(chunk)
		} else if singleStr {
			d.dedupStrCol(chunk)
		} else {
			for i := 0; i < chunk.Length; i++ {
				chunk.GetRow(i, d.rowBuf)
				d.keyBuf = appendDistinctKey(d.keyBuf[:0], d.rowBuf)
				if _, ok := d.seen[string(d.keyBuf)]; ok {
					continue
				}
				d.seen[string(d.keyBuf)] = struct{}{}
				CloneRowStrings(d.rowBuf)
				d.outChunk.AppendRow(d.rowBuf)
			}
		}
		if int64(len(d.seenInt)+len(d.seenStr)+len(d.seen))*64 > budget {
			ds, err := initDistinctSpill(d, nil, 0)
			if err != nil {
				return nil, err
			}
			d.spill = ds
			if d.outChunk.Length > 0 {
				return d.outChunk, nil
			}
			return d.spill.nextChunk(d.outChunk)
		}
		if d.outChunk.Length > 0 {
			return d.outChunk, nil
		}
	}
}

func (d *DistinctExecutor) dedupIntCol(chunk *BatchChunk) {
	cv := &chunk.Columns[0]
	outCol := &d.outChunk.Columns[0]
	outN := 0
	for i := 0; i < chunk.Length; i++ {
		actual := i
		if chunk.HasSel {
			actual = int(chunk.SelVector[i])
		}
		if cv.Nulls[actual] {
			if d.sawNull {
				continue
			}
			d.sawNull = true
			outCol.Nulls[outN] = true
			outN++
			continue
		}
		v := cv.Int64s[actual]
		if _, ok := d.seenInt[v]; ok {
			continue
		}
		d.seenInt[v] = struct{}{}
		outCol.Nulls[outN] = false
		outCol.Int64s[outN] = v
		outN++
	}
	d.outChunk.Length = outN
	d.outChunk.RawLen = outN
}

func (d *DistinctExecutor) dedupStrCol(chunk *BatchChunk) {
	cv := &chunk.Columns[0]
	outCol := &d.outChunk.Columns[0]
	outN := 0
	for i := 0; i < chunk.Length; i++ {
		actual := i
		if chunk.HasSel {
			actual = int(chunk.SelVector[i])
		}
		if cv.Nulls[actual] {
			if d.sawNull {
				continue
			}
			d.sawNull = true
			outCol.Nulls[outN] = true
			outN++
			continue
		}
		v := cv.Strings[actual]
		if _, ok := d.seenStr[v]; ok {
			continue
		}
		vc := allocDistinctStr(&d.strSlab, v)
		d.seenStr[vc] = struct{}{}
		outCol.Nulls[outN] = false
		outCol.Strings[outN] = vc
		outN++
	}
	d.outChunk.Length = outN
	d.outChunk.RawLen = outN
}

func allocDistinctStr(slab *[]byte, s string) string {
	if len(s) == 0 {
		return ""
	}
	cur := *slab
	if len(cur)+len(s) > cap(cur) {
		newCap := 16384
		if len(s) > newCap {
			newCap = len(s)
		}
		cur = make([]byte, 0, newCap)
	}
	start := len(cur)
	cur = append(cur, s...)
	*slab = cur
	return unsafe.String(&cur[start], len(s))
}

func (d *DistinctExecutor) Close() error {
	if d.spill != nil {
		d.spill.close()
		d.spill = nil
	}
	if d.outChunk != nil {
		FreeChunk(d.outChunk)
		d.outChunk = nil
	}
	return d.child.Close()
}

func appendDistinctKey(buf []byte, row []any) []byte {
	for _, v := range row {
		if v == nil {
			buf = append(buf, 0)
			continue
		}
		switch x := v.(type) {
		case bool:
			if x {
				buf = append(buf, 1, 1)
			} else {
				buf = append(buf, 1, 0)
			}
		case int64:
			buf = append(buf, 2)
			buf = binary.LittleEndian.AppendUint64(buf, uint64(x))
		case int:
			buf = append(buf, 2)
			buf = binary.LittleEndian.AppendUint64(buf, uint64(x))
		case float64:
			buf = append(buf, 3)
			buf = binary.LittleEndian.AppendUint64(buf, math.Float64bits(x))
		case string:
			buf = append(buf, 4)
			buf = binary.LittleEndian.AppendUint32(buf, uint32(len(x)))
			buf = append(buf, x...)
		case []byte:
			buf = append(buf, 5)
			buf = binary.LittleEndian.AppendUint32(buf, uint32(len(x)))
			buf = append(buf, x...)
		default:
			buf = append(buf, 6)
		}
	}
	return buf
}
