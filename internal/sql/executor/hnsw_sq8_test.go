package executor

import (
	"bytes"
	"encoding/binary"
	"math"
	"math/rand"
	"testing"
)

func TestHNSWSQ8ParityAndHNS4RoundTrip(t *testing.T) {
	prev := hnswSQ8Threshold.Load()
	SetHNSWSQ8Threshold(64)
	defer SetHNSWSQ8Threshold(int(prev))

	metrics := []VectorMetric{MetricCosine, MetricL2, MetricIP}
	rng := rand.New(rand.NewSource(42))
	const n, dim = 240, 32
	pks := make([][]byte, n)
	vecs := make([][]float64, n)
	for i := 0; i < n; i++ {
		var k [8]byte
		binary.BigEndian.PutUint64(k[:], uint64(i+1))
		pks[i] = k[:]
		v := make([]float64, dim)
		for d := 0; d < dim; d++ {
			v[d] = rng.Float64()*2 - 1
		}
		vecs[i] = v
	}
	query := make([]float64, dim)
	for d := 0; d < dim; d++ {
		query[d] = rng.Float64()*2 - 1
	}

	for _, metric := range metrics {
		idx := NewHNSWIndex(dim, metric)
		idx.BuildBulk(pks, vecs)
		if !idx.isSQ8 {
			t.Fatalf("metric %d: expected isSQ8=true for n=%d", metric, n)
		}

		// Find exact best PK by brute force.
		bestPK := 0
		bestExact := math.MaxFloat64
		for i, v := range vecs {
			d := vectorDistExact(metric, query, v)
			if d < bestExact {
				bestExact = d
				bestPK = i
			}
		}

		hits := idx.Search(query, 5, 64)
		if len(hits) != 5 {
			t.Fatalf("metric %d: got %d hits want 5", metric, len(hits))
		}
		found := false
		for _, h := range hits {
			if bytes.Equal(h.PK, pks[bestPK]) {
				found = true
				break
			}
		}
		if !found {
			t.Fatalf("metric %d: exact nearest neighbor not in top-5 SQ8 results", metric)
		}

		// Verify HNS4 MarshalBinary/UnmarshalBinary round-trip.
		raw := idx.MarshalBinary()
		if len(raw) < 4 || string(raw[:4]) != "HNS4" {
			t.Fatalf("metric %d: expected HNS4 header, got %q", metric, raw[:min(4, len(raw))])
		}
		restored := unmarshalHNSWBinary(raw)
		if restored == nil || !restored.isSQ8 || restored.Len() != n {
			t.Fatalf("metric %d: unmarshalHNSWBinary failed", metric)
		}
		hits2 := restored.Search(query, 5, 64)
		if len(hits2) != 5 || !bytes.Equal(hits2[0].PK, hits[0].PK) {
			t.Fatalf("metric %d: restored HNS4 top hit mismatch", metric)
		}
	}
}

func TestHNSWTombstoneCompaction(t *testing.T) {
	prev := hnswSQ8Threshold.Load()
	SetHNSWSQ8Threshold(64)
	defer SetHNSWSQ8Threshold(int(prev))

	const n, dim = 200, 16
	pks := make([][]byte, n)
	vecs := make([][]float64, n)
	for i := 0; i < n; i++ {
		var k [8]byte
		binary.BigEndian.PutUint64(k[:], uint64(i+1))
		pks[i] = k[:]
		v := make([]float64, dim)
		v[i%dim] = float64(i + 1)
		vecs[i] = v
	}

	idx := NewHNSWIndex(dim, MetricL2)
	idx.BuildBulk(pks, vecs)

	// Delete 64 entries: stays just below compaction threshold (max(64, 200/4) = 64).
	for i := 0; i < 64; i++ {
		idx.Delete(pks[i])
	}
	if idx.deletedCnt != 64 || len(idx.levels) != 200 {
		t.Fatalf("expected no compaction at threshold: levels=%d deletedCnt=%d", len(idx.levels), idx.deletedCnt)
	}
	// One more delete (65 > 64) triggers automatic compaction, leaving 135 live nodes.
	idx.Delete(pks[64])
	if idx.Len() != 135 {
		t.Fatalf("Len after compaction=%d want 135", idx.Len())
	}
	if len(idx.levels) != 135 || idx.deletedCnt != 0 {
		t.Fatalf("expected compaction to reclaim tombstones: levels=%d deletedCnt=%d", len(idx.levels), idx.deletedCnt)
	}

	hits := idx.Search(vecs[150], 3, 32)
	if len(hits) == 0 || !bytes.Equal(hits[0].PK, pks[150]) {
		t.Fatalf("post-compaction Search missed target PK")
	}
}

func vectorDistExact(m VectorMetric, a, b []float64) float64 {
	switch m {
	case MetricL2:
		var s float64
		for i := range a {
			d := a[i] - b[i]
			s += d * d
		}
		return s
	case MetricIP:
		var s float64
		for i := range a {
			s += a[i] * b[i]
		}
		return -s
	default:
		var dot, na, nb float64
		for i := range a {
			dot += a[i] * b[i]
			na += a[i] * a[i]
			nb += b[i] * b[i]
		}
		if na == 0 || nb == 0 {
			return 1
		}
		return 1 - dot/(math.Sqrt(na)*math.Sqrt(nb))
	}
}
