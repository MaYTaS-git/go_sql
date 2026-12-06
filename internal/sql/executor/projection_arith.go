package executor

import (
	"errors"

	"gosql/internal/catalog"
)

var errDivZero = errors.New("division by zero")

func copyColumnSlice(src, dst *ColumnVector, in *BatchChunk) {
	n := in.Length
	if !in.HasSel {
		copy(dst.Nulls[:n], src.Nulls[:n])
		switch dst.Type {
		case catalog.TypeBool:
			copy(dst.Bools[:n], src.Bools[:n])
		case catalog.TypeInt16, catalog.TypeInt32, catalog.TypeInt64, catalog.TypeTimestamp:
			copy(dst.Int64s[:n], src.Int64s[:n])
		case catalog.TypeFloat32, catalog.TypeFloat64:
			copy(dst.Float64s[:n], src.Float64s[:n])
		case catalog.TypeString, catalog.TypeJSON, catalog.TypeUUID, catalog.TypeNumeric:
			copy(dst.Strings[:n], src.Strings[:n])
		case catalog.TypeBytes:
			copy(dst.Bytes[:n], src.Bytes[:n])
		case catalog.TypeVector:
			copy(dst.Vectors[:n], src.Vectors[:n])
		default:
			copy(dst.Int64s[:n], src.Int64s[:n])
			copy(dst.Float64s[:n], src.Float64s[:n])
			copy(dst.Strings[:n], src.Strings[:n])
			copy(dst.Bools[:n], src.Bools[:n])
			copy(dst.Bytes[:n], src.Bytes[:n])
			copy(dst.Vectors[:n], src.Vectors[:n])
		}
		return
	}
	sel := in.SelVector[:n]
	for rowIdx, actual := range sel {
		dst.Nulls[rowIdx] = src.Nulls[actual]
		if src.Nulls[actual] {
			continue
		}
		switch dst.Type {
		case catalog.TypeBool:
			dst.Bools[rowIdx] = src.Bools[actual]
		case catalog.TypeInt16, catalog.TypeInt32, catalog.TypeInt64, catalog.TypeTimestamp:
			dst.Int64s[rowIdx] = src.Int64s[actual]
		case catalog.TypeFloat32, catalog.TypeFloat64:
			dst.Float64s[rowIdx] = src.Float64s[actual]
		case catalog.TypeString, catalog.TypeJSON, catalog.TypeUUID, catalog.TypeNumeric:
			dst.Strings[rowIdx] = src.Strings[actual]
		case catalog.TypeBytes:
			dst.Bytes[rowIdx] = src.Bytes[actual]
		case catalog.TypeVector:
			dst.Vectors[rowIdx] = src.Vectors[actual]
		default:
			dst.Int64s[rowIdx] = src.Int64s[actual]
			dst.Float64s[rowIdx] = src.Float64s[actual]
			dst.Strings[rowIdx] = src.Strings[actual]
			dst.Bools[rowIdx] = src.Bools[actual]
			dst.Bytes[rowIdx] = src.Bytes[actual]
			dst.Vectors[rowIdx] = src.Vectors[actual]
		}
	}
}

type projIntColLit struct {
	inCol int
	op    string
	lit   int64
}

func (k *projIntColLit) evalProj(in *BatchChunk, out *ColumnVector) error {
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
		v := src.Int64s[actual]
		switch k.op {
		case "+":
			out.Int64s[i] = v + k.lit
		case "-":
			out.Int64s[i] = v - k.lit
		case "*":
			out.Int64s[i] = v * k.lit
		}
	}
	return nil
}

type projIntLitCol struct {
	inCol int
	op    string
	lit   int64
}

func (k *projIntLitCol) evalProj(in *BatchChunk, out *ColumnVector) error {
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
		v := src.Int64s[actual]
		switch k.op {
		case "+":
			out.Int64s[i] = k.lit + v
		case "-":
			out.Int64s[i] = k.lit - v
		case "*":
			out.Int64s[i] = k.lit * v
		}
	}
	return nil
}

type projIntColCol struct {
	c1, c2 int
	op     string
}

func (k *projIntColCol) evalProj(in *BatchChunk, out *ColumnVector) error {
	s1, s2 := &in.Columns[k.c1], &in.Columns[k.c2]
	n := in.Length
	for i := range n {
		actual := i
		if in.HasSel {
			actual = int(in.SelVector[i])
		}
		if s1.Nulls[actual] || s2.Nulls[actual] {
			out.Nulls[i] = true
			continue
		}
		out.Nulls[i] = false
		a, b := s1.Int64s[actual], s2.Int64s[actual]
		switch k.op {
		case "+":
			out.Int64s[i] = a + b
		case "-":
			out.Int64s[i] = a - b
		case "*":
			out.Int64s[i] = a * b
		}
	}
	return nil
}

type projFloatColLit struct {
	inCol   int
	inIsInt bool
	op      string
	lit     float64
}

func (k *projFloatColLit) evalProj(in *BatchChunk, out *ColumnVector) error {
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
		var v float64
		if k.inIsInt {
			v = float64(src.Int64s[actual])
		} else {
			v = src.Float64s[actual]
		}
		if k.op == "/" && k.lit == 0 {
			return errDivZero
		}
		out.Nulls[i] = false
		switch k.op {
		case "+":
			out.Float64s[i] = v + k.lit
		case "-":
			out.Float64s[i] = v - k.lit
		case "*":
			out.Float64s[i] = v * k.lit
		case "/":
			out.Float64s[i] = v / k.lit
		}
	}
	return nil
}

type projFloatLitCol struct {
	inCol   int
	inIsInt bool
	op      string
	lit     float64
}

func (k *projFloatLitCol) evalProj(in *BatchChunk, out *ColumnVector) error {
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
		var v float64
		if k.inIsInt {
			v = float64(src.Int64s[actual])
		} else {
			v = src.Float64s[actual]
		}
		if k.op == "/" && v == 0 {
			return errDivZero
		}
		out.Nulls[i] = false
		switch k.op {
		case "+":
			out.Float64s[i] = k.lit + v
		case "-":
			out.Float64s[i] = k.lit - v
		case "*":
			out.Float64s[i] = k.lit * v
		case "/":
			out.Float64s[i] = k.lit / v
		}
	}
	return nil
}

type projFloatColCol struct {
	c1, c2     int
	int1, int2 bool
	op         string
}

func (k *projFloatColCol) evalProj(in *BatchChunk, out *ColumnVector) error {
	s1, s2 := &in.Columns[k.c1], &in.Columns[k.c2]
	n := in.Length
	for i := range n {
		actual := i
		if in.HasSel {
			actual = int(in.SelVector[i])
		}
		if s1.Nulls[actual] || s2.Nulls[actual] {
			out.Nulls[i] = true
			continue
		}
		var a, b float64
		if k.int1 {
			a = float64(s1.Int64s[actual])
		} else {
			a = s1.Float64s[actual]
		}
		if k.int2 {
			b = float64(s2.Int64s[actual])
		} else {
			b = s2.Float64s[actual]
		}
		if k.op == "/" && b == 0 {
			return errDivZero
		}
		out.Nulls[i] = false
		switch k.op {
		case "+":
			out.Float64s[i] = a + b
		case "-":
			out.Float64s[i] = a - b
		case "*":
			out.Float64s[i] = a * b
		case "/":
			out.Float64s[i] = a / b
		}
	}
	return nil
}
