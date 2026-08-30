package storage

import (
	"os"
	"testing"
)

func BenchmarkMemcomparableInt64(b *testing.B) {
	b.ReportAllocs()
	var buf []byte
	for i := 0; i < b.N; i++ {
		buf = EncodeInt64(buf[:0], int64(i))
		val, _, _ := DecodeInt64(buf)
		_ = val
	}
}

func BenchmarkMemcomparableString(b *testing.B) {
	b.ReportAllocs()
	str := "benchmark_user_string_key_12345"
	var buf []byte
	for i := 0; i < b.N; i++ {
		buf = EncodeString(buf[:0], str)
		dec, _, _ := DecodeString(buf)
		_ = dec
	}
}

func BenchmarkRowPayloadCodec(b *testing.B) {
	b.ReportAllocs()
	row := []any{int64(1001), "Alice Johnson", 98765.43, true, nil}
	for i := 0; i < b.N; i++ {
		payload := EncodeRowPayload(row)
		decoded, _ := DecodeRowPayload(payload)
		_ = decoded
	}
}

func BenchmarkPebbleEngineWrites(b *testing.B) {
	tmpDir, err := os.MkdirTemp("", "gosql_bench_kv_*")
	if err != nil {
		b.Fatal(err)
	}
	defer os.RemoveAll(tmpDir)

	engine, err := OpenEngine(tmpDir, 256, 200, false)
	if err != nil {
		b.Fatal(err)
	}
	defer engine.Close()

	clock := NewClock()
	tx := NewTxn(engine, clock, false)
	val := []any{int64(1), "John Doe", 50000.0, true}

	b.ResetTimer()
	b.ReportAllocs()

	for i := 0; i < b.N; i++ {
		pk := EncodeInt64(nil, int64(i))
		_ = tx.PutRow(1, pk, val)
	}
	_ = tx.Commit()
}
