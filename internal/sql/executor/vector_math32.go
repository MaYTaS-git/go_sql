package executor

import "math"

// InnerProduct32 computes an 8x-unrolled float32 dot product for L1-friendly HNSW scoring.
func InnerProduct32(a, b []float32) float32 {
	n := len(a)
	if n != len(b) || n == 0 {
		return 0
	}
	var d0, d1, d2, d3, d4, d5, d6, d7 float32
	i := 0
	for ; i+8 <= n; i += 8 {
		wa := a[i : i+8 : i+8]
		wb := b[i : i+8 : i+8]
		d0 += wa[0] * wb[0]
		d1 += wa[1] * wb[1]
		d2 += wa[2] * wb[2]
		d3 += wa[3] * wb[3]
		d4 += wa[4] * wb[4]
		d5 += wa[5] * wb[5]
		d6 += wa[6] * wb[6]
		d7 += wa[7] * wb[7]
	}
	dot := ((d0 + d1) + (d2 + d3)) + ((d4 + d5) + (d6 + d7))
	for ; i < n; i++ {
		dot += a[i] * b[i]
	}
	return dot
}

// L2DistanceSquared32 computes an 8x-unrolled squared Euclidean distance over float32 slices.
func L2DistanceSquared32(a, b []float32) float32 {
	n := len(a)
	if n != len(b) || n == 0 {
		return math.MaxFloat32
	}
	var s0, s1, s2, s3 float32
	i := 0
	for ; i+4 <= n; i += 4 {
		wa := a[i : i+4 : i+4]
		wb := b[i : i+4 : i+4]
		d0 := wa[0] - wb[0]
		d1 := wa[1] - wb[1]
		d2 := wa[2] - wb[2]
		d3 := wa[3] - wb[3]
		s0 += d0 * d0
		s1 += d1 * d1
		s2 += d2 * d2
		s3 += d3 * d3
	}
	sumSq := (s0 + s1) + (s2 + s3)
	for ; i < n; i++ {
		d := a[i] - b[i]
		sumSq += d * d
	}
	return sumSq
}

func normalizeVec32Into(dst []float32, src []float64) {
	var norm float64
	for _, x := range src {
		norm += x * x
	}
	if norm <= 0 {
		convertVec32Into(dst, src)
		return
	}
	inv := 1.0 / math.Sqrt(norm)
	for i, x := range src {
		dst[i] = float32(x * inv)
	}
}

func convertVec32Into(dst []float32, src []float64) {
	for i, x := range src {
		dst[i] = float32(x)
	}
}
