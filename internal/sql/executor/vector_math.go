package executor

import (
	"fmt"
	"math"
	"strconv"
	"strings"
)

// CosineDistance computes the cosine distance (1 - cosine_similarity) between two vectors.
func CosineDistance(a, b []float64) float64 {
	n := len(a)
	if n != len(b) || n == 0 {
		return 1.0
	}
	var dot0, dot1, dot2, dot3 float64
	var na0, na1, na2, na3 float64
	var nb0, nb1, nb2, nb3 float64
	i := 0
	for ; i+4 <= n; i += 4 {
		a0, a1, a2, a3 := a[i], a[i+1], a[i+2], a[i+3]
		b0, b1, b2, b3 := b[i], b[i+1], b[i+2], b[i+3]
		dot0 += a0 * b0
		dot1 += a1 * b1
		dot2 += a2 * b2
		dot3 += a3 * b3
		na0 += a0 * a0
		na1 += a1 * a1
		na2 += a2 * a2
		na3 += a3 * a3
		nb0 += b0 * b0
		nb1 += b1 * b1
		nb2 += b2 * b2
		nb3 += b3 * b3
	}
	dot := (dot0 + dot1) + (dot2 + dot3)
	normA := (na0 + na1) + (na2 + na3)
	normB := (nb0 + nb1) + (nb2 + nb3)
	for ; i < n; i++ {
		ai, bi := a[i], b[i]
		dot += ai * bi
		normA += ai * ai
		normB += bi * bi
	}
	if normA == 0 || normB == 0 {
		return 1.0
	}
	sim := dot / (math.Sqrt(normA) * math.Sqrt(normB))
	if sim > 1.0 {
		sim = 1.0
	} else if sim < -1.0 {
		sim = -1.0
	}
	return 1.0 - sim
}

// CosineDistancePreNorm computes cosine distance using a precomputed Sqrt(normB) for constant query vectors.
func CosineDistancePreNorm(a, b []float64, sqrtNormB float64) float64 {
	n := len(a)
	if n != len(b) || n == 0 || sqrtNormB == 0 {
		return 1.0
	}
	var dot0, dot1, dot2, dot3 float64
	var na0, na1, na2, na3 float64
	i := 0
	for ; i+4 <= n; i += 4 {
		a0, a1, a2, a3 := a[i], a[i+1], a[i+2], a[i+3]
		dot0 += a0 * b[i]
		dot1 += a1 * b[i+1]
		dot2 += a2 * b[i+2]
		dot3 += a3 * b[i+3]
		na0 += a0 * a0
		na1 += a1 * a1
		na2 += a2 * a2
		na3 += a3 * a3
	}
	dot := (dot0 + dot1) + (dot2 + dot3)
	normA := (na0 + na1) + (na2 + na3)
	for ; i < n; i++ {
		ai := a[i]
		dot += ai * b[i]
		normA += ai * ai
	}
	if normA == 0 {
		return 1.0
	}
	sim := dot / (math.Sqrt(normA) * sqrtNormB)
	if sim > 1.0 {
		sim = 1.0
	} else if sim < -1.0 {
		sim = -1.0
	}
	return 1.0 - sim
}

// L2DistanceSquared computes the squared Euclidean distance (4x unrolled) without Sqrt.
func L2DistanceSquared(a, b []float64) float64 {
	n := len(a)
	if n != len(b) || n == 0 {
		return math.MaxFloat64
	}
	var s0, s1, s2, s3 float64
	i := 0
	for ; i+4 <= n; i += 4 {
		d0 := a[i] - b[i]
		d1 := a[i+1] - b[i+1]
		d2 := a[i+2] - b[i+2]
		d3 := a[i+3] - b[i+3]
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

// L2Distance computes the Euclidean (L2) distance between two vectors.
func L2Distance(a, b []float64) float64 {
	s := L2DistanceSquared(a, b)
	if s == math.MaxFloat64 {
		return math.MaxFloat64
	}
	return math.Sqrt(s)
}

// InnerProduct computes the dot product between two vectors (4x unrolled).
func InnerProduct(a, b []float64) float64 {
	n := len(a)
	if n != len(b) || n == 0 {
		return 0
	}
	var d0, d1, d2, d3 float64
	i := 0
	for ; i+4 <= n; i += 4 {
		d0 += a[i] * b[i]
		d1 += a[i+1] * b[i+1]
		d2 += a[i+2] * b[i+2]
		d3 += a[i+3] * b[i+3]
	}
	dot := (d0 + d1) + (d2 + d3)
	for ; i < n; i++ {
		dot += a[i] * b[i]
	}
	return dot
}

// ToVector attempts to convert various Go types into a []float64 vector.
func ToVector(v any) ([]float64, error) {
	switch val := v.(type) {
	case []float64:
		return val, nil
	case string:
		return ParseVector(val)
	case []any:
		vec := make([]float64, len(val))
		for i, item := range val {
			f, ok := toFloat64(item)
			if !ok {
				return nil, fmt.Errorf("cannot convert array element to float64: %v", item)
			}
			vec[i] = f
		}
		return vec, nil
	default:
		return nil, fmt.Errorf("cannot convert %T to vector", v)
	}
}

// ParseVector parses a string formatted as '[0.1, 0.2, 0.3]' into []float64.
func ParseVector(s string) ([]float64, error) {
	trimmed := strings.Trim(strings.TrimSpace(s), "[]")
	if trimmed == "" {
		return []float64{}, nil
	}
	parts := strings.Split(trimmed, ",")
	res := make([]float64, len(parts))
	for i, p := range parts {
		f, err := strconv.ParseFloat(strings.TrimSpace(p), 64)
		if err != nil {
			return nil, fmt.Errorf("invalid vector element %q: %w", p, err)
		}
		res[i] = f
	}
	return res, nil
}
