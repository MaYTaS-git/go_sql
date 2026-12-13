package executor

import (
	"fmt"
	"strings"
)

func toFloat64(v any) (float64, bool) {
	switch n := v.(type) {
	case int:
		return float64(n), true
	case int32:
		return float64(n), true
	case int64:
		return float64(n), true
	case float32:
		return float64(n), true
	case float64:
		return n, true
	default:
		return 0, false
	}
}

// CompareValues compares two SQL runtime values cleanly using numeric and lexical ordering rules.
func CompareValues(a, b any) int {
	return compareValues(a, b)
}

func compareValues(a, b any) int {
	if a == nil && b == nil {
		return 0
	}
	if a == nil {
		return -1
	}
	if b == nil {
		return 1
	}

	if ia, ok := a.(int64); ok {
		if ib, ok := b.(int64); ok {
			if ia < ib {
				return -1
			}
			if ia > ib {
				return 1
			}
			return 0
		}
	}
	if sa, ok := a.(string); ok {
		if sb, ok := b.(string); ok {
			return strings.Compare(sa, sb)
		}
	}
	if fa, ok := a.(float64); ok {
		if fb, ok := b.(float64); ok {
			if fa < fb {
				return -1
			}
			if fa > fb {
				return 1
			}
			return 0
		}
	}
	if ba, ok := a.(bool); ok {
		if bb, ok := b.(bool); ok {
			if ba == bb {
				return 0
			}
			if !ba {
				return -1
			}
			return 1
		}
	}

	fa, okA := toFloat64(a)
	fb, okB := toFloat64(b)
	if okA && okB {
		if fa < fb {
			return -1
		} else if fa > fb {
			return 1
		}
		return 0
	}

	return strings.Compare(valueToString(a), valueToString(b))
}

func addValues(a, b any) (any, error) {
	if a == nil || b == nil {
		return nil, nil
	}
	ia, okIa := a.(int64)
	ib, okIb := b.(int64)
	if okIa && okIb {
		return ia + ib, nil
	}

	fa, okFa := toFloat64(a)
	fb, okFb := toFloat64(b)
	if okFa && okFb {
		return fa + fb, nil
	}

	return nil, fmt.Errorf("cannot add %T and %T", a, b)
}

func subValues(a, b any) (any, error) {
	if a == nil || b == nil {
		return nil, nil
	}
	ia, okIa := a.(int64)
	ib, okIb := b.(int64)
	if okIa && okIb {
		return ia - ib, nil
	}

	fa, okFa := toFloat64(a)
	fb, okFb := toFloat64(b)
	if okFa && okFb {
		return fa - fb, nil
	}

	return nil, fmt.Errorf("cannot subtract %T and %T", a, b)
}

func mulValues(a, b any) (any, error) {
	if a == nil || b == nil {
		return nil, nil
	}
	ia, okIa := a.(int64)
	ib, okIb := b.(int64)
	if okIa && okIb {
		return ia * ib, nil
	}

	fa, okFa := toFloat64(a)
	fb, okFb := toFloat64(b)
	if okFa && okFb {
		return fa * fb, nil
	}

	return nil, fmt.Errorf("cannot multiply %T and %T", a, b)
}

func divValues(a, b any) (any, error) {
	if a == nil || b == nil {
		return nil, nil
	}
	fa, okFa := toFloat64(a)
	fb, okFb := toFloat64(b)
	if okFa && okFb {
		if fb == 0 {
			return nil, fmt.Errorf("division by zero")
		}
		return fa / fb, nil
	}

	return nil, fmt.Errorf("cannot divide %T and %T", a, b)
}

func negate(v any) (any, error) {
	if v == nil {
		return nil, nil
	}
	switch val := v.(type) {
	case int64:
		return -val, nil
	case float64:
		return -val, nil
	default:
		return nil, fmt.Errorf("cannot negate %T", v)
	}
}
