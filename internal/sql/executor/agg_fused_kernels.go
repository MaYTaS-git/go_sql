package executor

import "math"

func fusedCountFloat(vals []float64, op string, t float64) int64 {
	return fusedCountCmp(vals, op, t)
}

func fusedCountInt(vals []int64, op string, t int64) int64 {
	return fusedCountCmp(vals, op, t)
}

func fusedCountCmp[T int64 | float64](vals []T, op string, t T) int64 {
	var c0, c1, c2, c3 uint64
	n := len(vals)
	i := 0
	switch op {
	case ">":
		for ; i+4 <= n; i += 4 {
			w := vals[i : i+4 : i+4]
			c0 += bMask(w[0] > t) & 1
			c1 += bMask(w[1] > t) & 1
			c2 += bMask(w[2] > t) & 1
			c3 += bMask(w[3] > t) & 1
		}
		for ; i < n; i++ {
			c0 += bMask(vals[i] > t) & 1
		}
	case ">=":
		for ; i+4 <= n; i += 4 {
			w := vals[i : i+4 : i+4]
			c0 += bMask(w[0] >= t) & 1
			c1 += bMask(w[1] >= t) & 1
			c2 += bMask(w[2] >= t) & 1
			c3 += bMask(w[3] >= t) & 1
		}
		for ; i < n; i++ {
			c0 += bMask(vals[i] >= t) & 1
		}
	case "<":
		for ; i+4 <= n; i += 4 {
			w := vals[i : i+4 : i+4]
			c0 += bMask(w[0] < t) & 1
			c1 += bMask(w[1] < t) & 1
			c2 += bMask(w[2] < t) & 1
			c3 += bMask(w[3] < t) & 1
		}
		for ; i < n; i++ {
			c0 += bMask(vals[i] < t) & 1
		}
	case "<=":
		for ; i+4 <= n; i += 4 {
			w := vals[i : i+4 : i+4]
			c0 += bMask(w[0] <= t) & 1
			c1 += bMask(w[1] <= t) & 1
			c2 += bMask(w[2] <= t) & 1
			c3 += bMask(w[3] <= t) & 1
		}
		for ; i < n; i++ {
			c0 += bMask(vals[i] <= t) & 1
		}
	case "=", "==":
		for ; i < n; i++ {
			c0 += bMask(vals[i] == t) & 1
		}
	case "!=", "<>":
		for ; i < n; i++ {
			c0 += bMask(vals[i] != t) & 1
		}
	}
	return int64(c0 + c1 + c2 + c3)
}

func fusedSumFloatOnFloat(f []float64, op string, t float64, a []float64) (float64, int64) {
	return fusedSumFloatCmp(f, op, t, a)
}

func fusedSumFloatOnInt(f []int64, op string, t int64, a []float64) (float64, int64) {
	return fusedSumFloatCmp(f, op, t, a)
}

func fusedSumFloatCmp[T int64 | float64](f []T, op string, t T, a []float64) (float64, int64) {
	var s0, s1, s2, s3 float64
	var c0, c1, c2, c3 uint64
	n := len(f)
	i := 0
	switch op {
	case ">":
		for ; i+4 <= n; i += 4 {
			fw, aw := f[i:i+4:i+4], a[i:i+4:i+4]
			m0, m1, m2, m3 := bMask(fw[0] > t), bMask(fw[1] > t), bMask(fw[2] > t), bMask(fw[3] > t)
			s0 += math.Float64frombits(math.Float64bits(aw[0]) & m0)
			s1 += math.Float64frombits(math.Float64bits(aw[1]) & m1)
			s2 += math.Float64frombits(math.Float64bits(aw[2]) & m2)
			s3 += math.Float64frombits(math.Float64bits(aw[3]) & m3)
			c0, c1, c2, c3 = c0+(m0&1), c1+(m1&1), c2+(m2&1), c3+(m3&1)
		}
		for ; i < n; i++ {
			m := bMask(f[i] > t)
			s0 += math.Float64frombits(math.Float64bits(a[i]) & m)
			c0 += m & 1
		}
	case ">=":
		for ; i+4 <= n; i += 4 {
			fw, aw := f[i:i+4:i+4], a[i:i+4:i+4]
			m0, m1, m2, m3 := bMask(fw[0] >= t), bMask(fw[1] >= t), bMask(fw[2] >= t), bMask(fw[3] >= t)
			s0 += math.Float64frombits(math.Float64bits(aw[0]) & m0)
			s1 += math.Float64frombits(math.Float64bits(aw[1]) & m1)
			s2 += math.Float64frombits(math.Float64bits(aw[2]) & m2)
			s3 += math.Float64frombits(math.Float64bits(aw[3]) & m3)
			c0, c1, c2, c3 = c0+(m0&1), c1+(m1&1), c2+(m2&1), c3+(m3&1)
		}
		for ; i < n; i++ {
			m := bMask(f[i] >= t)
			s0 += math.Float64frombits(math.Float64bits(a[i]) & m)
			c0 += m & 1
		}
	case "<":
		for ; i+4 <= n; i += 4 {
			fw, aw := f[i:i+4:i+4], a[i:i+4:i+4]
			m0, m1, m2, m3 := bMask(fw[0] < t), bMask(fw[1] < t), bMask(fw[2] < t), bMask(fw[3] < t)
			s0 += math.Float64frombits(math.Float64bits(aw[0]) & m0)
			s1 += math.Float64frombits(math.Float64bits(aw[1]) & m1)
			s2 += math.Float64frombits(math.Float64bits(aw[2]) & m2)
			s3 += math.Float64frombits(math.Float64bits(aw[3]) & m3)
			c0, c1, c2, c3 = c0+(m0&1), c1+(m1&1), c2+(m2&1), c3+(m3&1)
		}
		for ; i < n; i++ {
			m := bMask(f[i] < t)
			s0 += math.Float64frombits(math.Float64bits(a[i]) & m)
			c0 += m & 1
		}
	case "<=":
		for ; i+4 <= n; i += 4 {
			fw, aw := f[i:i+4:i+4], a[i:i+4:i+4]
			m0, m1, m2, m3 := bMask(fw[0] <= t), bMask(fw[1] <= t), bMask(fw[2] <= t), bMask(fw[3] <= t)
			s0 += math.Float64frombits(math.Float64bits(aw[0]) & m0)
			s1 += math.Float64frombits(math.Float64bits(aw[1]) & m1)
			s2 += math.Float64frombits(math.Float64bits(aw[2]) & m2)
			s3 += math.Float64frombits(math.Float64bits(aw[3]) & m3)
			c0, c1, c2, c3 = c0+(m0&1), c1+(m1&1), c2+(m2&1), c3+(m3&1)
		}
		for ; i < n; i++ {
			m := bMask(f[i] <= t)
			s0 += math.Float64frombits(math.Float64bits(a[i]) & m)
			c0 += m & 1
		}
	case "=", "==":
		for ; i < n; i++ {
			m := bMask(f[i] == t)
			s0 += math.Float64frombits(math.Float64bits(a[i]) & m)
			c0 += m & 1
		}
	case "!=", "<>":
		for ; i < n; i++ {
			m := bMask(f[i] != t)
			s0 += math.Float64frombits(math.Float64bits(a[i]) & m)
			c0 += m & 1
		}
	}
	return (s0 + s1) + (s2 + s3), int64(c0 + c1 + c2 + c3)
}

func fusedSumIntOnFloat(f []float64, op string, t float64, a []int64) (int64, int64) {
	return fusedSumIntCmp(f, op, t, a)
}

func fusedSumIntOnInt(f []int64, op string, t int64, a []int64) (int64, int64) {
	return fusedSumIntCmp(f, op, t, a)
}

func fusedSumIntCmp[T int64 | float64](f []T, op string, t T, a []int64) (int64, int64) {
	var s0, s1, s2, s3 int64
	var c0, c1, c2, c3 uint64
	n := len(f)
	i := 0
	switch op {
	case ">":
		for ; i+4 <= n; i += 4 {
			fw, aw := f[i:i+4:i+4], a[i:i+4:i+4]
			m0, m1, m2, m3 := bMask(fw[0] > t), bMask(fw[1] > t), bMask(fw[2] > t), bMask(fw[3] > t)
			s0, s1 = s0+(aw[0]&int64(m0)), s1+(aw[1]&int64(m1))
			s2, s3 = s2+(aw[2]&int64(m2)), s3+(aw[3]&int64(m3))
			c0, c1, c2, c3 = c0+(m0&1), c1+(m1&1), c2+(m2&1), c3+(m3&1)
		}
		for ; i < n; i++ {
			m := bMask(f[i] > t)
			s0 += a[i] & int64(m)
			c0 += m & 1
		}
	case ">=":
		for ; i+4 <= n; i += 4 {
			fw, aw := f[i:i+4:i+4], a[i:i+4:i+4]
			m0, m1, m2, m3 := bMask(fw[0] >= t), bMask(fw[1] >= t), bMask(fw[2] >= t), bMask(fw[3] >= t)
			s0, s1 = s0+(aw[0]&int64(m0)), s1+(aw[1]&int64(m1))
			s2, s3 = s2+(aw[2]&int64(m2)), s3+(aw[3]&int64(m3))
			c0, c1, c2, c3 = c0+(m0&1), c1+(m1&1), c2+(m2&1), c3+(m3&1)
		}
		for ; i < n; i++ {
			m := bMask(f[i] >= t)
			s0 += a[i] & int64(m)
			c0 += m & 1
		}
	case "<":
		for ; i+4 <= n; i += 4 {
			fw, aw := f[i:i+4:i+4], a[i:i+4:i+4]
			m0, m1, m2, m3 := bMask(fw[0] < t), bMask(fw[1] < t), bMask(fw[2] < t), bMask(fw[3] < t)
			s0, s1 = s0+(aw[0]&int64(m0)), s1+(aw[1]&int64(m1))
			s2, s3 = s2+(aw[2]&int64(m2)), s3+(aw[3]&int64(m3))
			c0, c1, c2, c3 = c0+(m0&1), c1+(m1&1), c2+(m2&1), c3+(m3&1)
		}
		for ; i < n; i++ {
			m := bMask(f[i] < t)
			s0 += a[i] & int64(m)
			c0 += m & 1
		}
	case "<=":
		for ; i+4 <= n; i += 4 {
			fw, aw := f[i:i+4:i+4], a[i:i+4:i+4]
			m0, m1, m2, m3 := bMask(fw[0] <= t), bMask(fw[1] <= t), bMask(fw[2] <= t), bMask(fw[3] <= t)
			s0, s1 = s0+(aw[0]&int64(m0)), s1+(aw[1]&int64(m1))
			s2, s3 = s2+(aw[2]&int64(m2)), s3+(aw[3]&int64(m3))
			c0, c1, c2, c3 = c0+(m0&1), c1+(m1&1), c2+(m2&1), c3+(m3&1)
		}
		for ; i < n; i++ {
			m := bMask(f[i] <= t)
			s0 += a[i] & int64(m)
			c0 += m & 1
		}
	case "=", "==":
		for ; i < n; i++ {
			m := bMask(f[i] == t)
			s0 += a[i] & int64(m)
			c0 += m & 1
		}
	case "!=", "<>":
		for ; i < n; i++ {
			m := bMask(f[i] != t)
			s0 += a[i] & int64(m)
			c0 += m & 1
		}
	}
	return (s0 + s1) + (s2 + s3), int64(c0 + c1 + c2 + c3)
}
