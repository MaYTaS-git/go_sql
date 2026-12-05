package gosql

import (
	"context"
	"testing"
)

func BenchmarkPreparedBatchInsert1K(b *testing.B) {
	db, err := OpenInMemory()
	if err != nil {
		b.Fatal(err)
	}
	defer db.Close()
	ctx := context.Background()
	_, _ = db.Exec(ctx, "CREATE TABLE bench_b1k (id INT PRIMARY KEY, name VARCHAR, val DOUBLE)")
	stmt, err := db.Prepare(ctx, "INSERT INTO bench_b1k (id, name, val) VALUES ($1, $2, $3)")
	if err != nil {
		b.Fatal(err)
	}
	batch := make([][]any, 1000)
	b.ResetTimer()
	b.ReportAllocs()
	for i := 0; i < b.N; i++ {
		base := int64(i * 1000)
		for k := 0; k < 1000; k++ {
			batch[k] = []any{base + int64(k+1), "alice", 42.5}
		}
		if _, err := stmt.ExecBatch(ctx, batch); err != nil {
			b.Fatal(err)
		}
	}
}
