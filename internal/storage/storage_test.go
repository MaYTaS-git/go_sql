package storage

import (
	"bytes"
	"os"
	"sort"
	"testing"
)

func TestMemcomparableCodec(t *testing.T) {
	// Test Int64 ordering
	ints := []int64{-1000, -500, -1, 0, 1, 42, 500, 1000, 9999999}
	var encodedInts [][]byte
	for _, v := range ints {
		b := EncodeInt64(nil, v)
		encodedInts = append(encodedInts, b)

		dec, rem, err := DecodeInt64(b)
		if err != nil || len(rem) != 0 || dec != v {
			t.Fatalf("DecodeInt64(%d) = %d (err: %v)", v, dec, err)
		}
	}

	// Verify byte sorting matches numeric sorting
	for i := 0; i < len(encodedInts)-1; i++ {
		if bytes.Compare(encodedInts[i], encodedInts[i+1]) >= 0 {
			t.Fatalf("Int ordering failed at index %d: %v >= %v", i, ints[i], ints[i+1])
		}
	}

	// Test Float64 ordering
	floats := []float64{-100.5, -1.0, -0.001, 0.0, 0.001, 1.5, 99.9}
	var encodedFloats [][]byte
	for _, v := range floats {
		b := EncodeFloat64(nil, v)
		encodedFloats = append(encodedFloats, b)

		dec, rem, err := DecodeFloat64(b)
		if err != nil || len(rem) != 0 || dec != v {
			t.Fatalf("DecodeFloat64(%f) = %f (err: %v)", v, dec, err)
		}
	}
	for i := 0; i < len(encodedFloats)-1; i++ {
		if bytes.Compare(encodedFloats[i], encodedFloats[i+1]) >= 0 {
			t.Fatalf("Float ordering failed at index %d: %v >= %v", i, floats[i], floats[i+1])
		}
	}

	// Test String encoding/decoding
	testStrings := []string{"", "alpha", "beta", "hello\x00world", "zebra"}
	for _, s := range testStrings {
		b := EncodeString(nil, s)
		dec, rem, err := DecodeString(b)
		if err != nil || len(rem) != 0 || dec != s {
			t.Fatalf("DecodeString(%q) = %q (err: %v)", s, dec, err)
		}
	}

	sortedStrings := []string{"", "a", "aa", "ab", "b", "ba", "z"}
	var encodedStrs [][]byte
	for _, s := range sortedStrings {
		encodedStrs = append(encodedStrs, EncodeString(nil, s))
	}
	if !sort.SliceIsSorted(encodedStrs, func(i, j int) bool {
		return bytes.Compare(encodedStrs[i], encodedStrs[j]) < 0
	}) {
		t.Fatalf("String encoding does not preserve lexical sort order")
	}
}

func TestRowPayloadCodec(t *testing.T) {
	row := []any{int64(42), "alice", 3.14159, true, nil, []byte("rawbytes")}
	encoded := EncodeRowPayload(row)

	decoded, err := DecodeRowPayload(encoded)
	if err != nil {
		t.Fatalf("DecodeRowPayload failed: %v", err)
	}

	if len(decoded) != len(row) {
		t.Fatalf("expected length %d, got %d", len(row), len(decoded))
	}
	if decoded[0] != int64(42) || decoded[1] != "alice" || decoded[2] != 3.14159 || decoded[3] != true || decoded[4] != nil {
		t.Fatalf("decoded row mismatch: %v", decoded)
	}
	if !bytes.Equal(decoded[5].([]byte), []byte("rawbytes")) {
		t.Fatalf("bytes column mismatch")
	}

	// Test vector binary encoding and trailing slot clear
	vecRow := []any{[]float64{0.1, 0.25, -0.75}}
	vecEnc := EncodeRowPayload(vecRow)
	vecDec, err := DecodeRowPayload(vecEnc)
	if err != nil || len(vecDec) != 1 {
		t.Fatalf("vector row decode failed: %v", err)
	}
	v, ok := vecDec[0].([]float64)
	if !ok || len(v) != 3 || v[0] != 0.1 || v[2] != -0.75 {
		t.Fatalf("vector mismatch: %#v", vecDec[0])
	}
}

func TestStorageEngineAndTxn(t *testing.T) {
	tmpDir, err := os.MkdirTemp("", "gosql_store_*")
	if err != nil {
		t.Fatalf("failed to create temp dir: %v", err)
	}
	defer os.RemoveAll(tmpDir)

	engine, err := OpenEngine(tmpDir, 64, 100, true)
	if err != nil {
		t.Fatalf("OpenEngine failed: %v", err)
	}
	defer engine.Close()

	clock := NewClock()
	tx1 := NewTxn(engine, clock, false)

	pk := EncodeInt64(nil, 101)
	row := []any{int64(101), "John Doe", 99.5}
	if err := tx1.PutRow(1, pk, row); err != nil {
		t.Fatalf("PutRow failed: %v", err)
	}
	if err := tx1.Commit(); err != nil {
		t.Fatalf("Commit failed: %v", err)
	}

	// Read in another txn
	tx2 := NewTxn(engine, clock, true)
	fetched, err := tx2.GetRow(1, pk)
	if err != nil {
		t.Fatalf("GetRow failed: %v", err)
	}
	if fetched == nil || fetched[0] != int64(101) || fetched[1] != "John Doe" {
		t.Fatalf("GetRow returned unexpected data: %v", fetched)
	}
	_ = tx2.Rollback()

	// Test delete
	tx3 := NewTxn(engine, clock, false)
	if err := tx3.DeleteRow(1, pk); err != nil {
		t.Fatalf("DeleteRow failed: %v", err)
	}
	if err := tx3.Commit(); err != nil {
		t.Fatalf("Commit delete failed: %v", err)
	}

	tx4 := NewTxn(engine, clock, true)
	deletedRow, err := tx4.GetRow(1, pk)
	if err != nil {
		t.Fatalf("GetRow on deleted item failed: %v", err)
	}
	if deletedRow != nil {
		t.Fatalf("expected nil row for deleted record, got %v", deletedRow)
	}
}

func TestMVCCSnapshotIsolationAndSavepoints(t *testing.T) {
	tmpDir, err := os.MkdirTemp("", "gosql_mvcc_*")
	if err != nil {
		t.Fatalf("failed to create temp dir: %v", err)
	}
	defer os.RemoveAll(tmpDir)

	engine, err := OpenEngine(tmpDir, 64, 100, false)
	if err != nil {
		t.Fatalf("OpenEngine failed: %v", err)
	}
	defer engine.Close()

	clock := NewClock()
	pk := EncodeInt64(nil, 1)

	// Seed row
	txInit := NewTxn(engine, clock, false)
	_ = txInit.PutRow(1, pk, []any{int64(1), "v0"})
	if err := txInit.Commit(); err != nil {
		t.Fatal(err)
	}

	// T1 starts BEFORE T2, T2 reads v0, T1 commits v1 later:
	// T2's snapshot MUST NOT see T1's delayed commit (no CommitTS inversion),
	// and a concurrent explicit write on the same PK must detect conflict.
	t1 := NewTxn(engine, clock, false)
	t1.SetExplicit(true)
	t2 := NewTxn(engine, clock, false)
	t2.SetExplicit(true)

	// Read-your-own-writes + Savepoint rollback
	_ = t1.PutRow(1, EncodeInt64(nil, 2), []any{int64(2), "keep"})
	_ = t1.Savepoint("sp1")
	_ = t1.PutRow(1, EncodeInt64(nil, 3), []any{int64(3), "discard"})
	if got, _ := t1.GetRow(1, EncodeInt64(nil, 3)); got == nil || got[1] != "discard" {
		t.Fatalf("read-your-own-writes failed: %v", got)
	}
	if err := t1.RollbackTo("sp1"); err != nil {
		t.Fatal(err)
	}
	if got, _ := t1.GetRow(1, EncodeInt64(nil, 3)); got != nil {
		t.Fatalf("expected rolled-back savepoint row to disappear, got %v", got)
	}
	_ = t1.PutRow(1, pk, []any{int64(1), "v1_from_t1"})
	if err := t1.Commit(); err != nil {
		t.Fatalf("t1 commit failed: %v", err)
	}

	// T2 (started before t1 committed) must still see v0, not v1_from_t1
	gotT2, err := t2.GetRow(1, pk)
	if err != nil || gotT2 == nil || gotT2[1] != "v0" {
		t.Fatalf("snapshot isolation violated: expected v0, got %v (err: %v)", gotT2, err)
	}
	// If T2 also writes to pk=1 and tries to commit, it must fail with ErrSerializationConflict
	_ = t2.PutRow(1, pk, []any{int64(1), "v2_from_t2"})
	if err := t2.Commit(); err != ErrSerializationConflict {
		t.Fatalf("expected ErrSerializationConflict, got %v", err)
	}
}
