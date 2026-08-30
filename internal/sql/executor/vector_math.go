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

	var dot, normA, normB float64
	for i := 0; i < n; i++ {
		ai := a[i]
		bi := b[i]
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

// L2Distance computes the Euclidean (L2) distance between two vectors.
func L2Distance(a, b []float64) float64 {
	n := len(a)
	if n != len(b) || n == 0 {
		return math.MaxFloat64
	}

	var sumSq float64
	for i := 0; i < n; i++ {
		diff := a[i] - b[i]
		sumSq += diff * diff
	}
	return math.Sqrt(sumSq)
}

// InnerProduct computes the negative inner product for vector ordering.
func InnerProduct(a, b []float64) float64 {
	n := len(a)
	if n != len(b) || n == 0 {
		return 0
	}

	var dot float64
	for i := 0; i < n; i++ {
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
