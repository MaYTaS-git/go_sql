package storage

import (
	"fmt"
	"sync"
	"testing"
)

func TestWALGroupCommitConcurrent(t *testing.T) {
	eng, err := OpenEngine(t.TempDir(), 64, 100, true)
	if err != nil {
		t.Fatal(err)
	}
	defer eng.Close()
	eng.SetGroupCommitUs(250)
	clock := NewClock()

	const workers = 16
	const perWorker = 20
	var wg sync.WaitGroup
	errs := make(chan error, workers*perWorker)

	for w := 0; w < workers; w++ {
		wg.Add(1)
		go func(wid int) {
			defer wg.Done()
			for i := 0; i < perWorker; i++ {
				id := int64(wid*1000 + i)
				pk := EncodeInt64(nil, id)
				payload := EncodeRowPayload([]any{id, fmt.Sprintf("user_%d", id), true})
				if err := eng.PutCommittedRowIfAbsent(100, pk, payload, clock); err != nil {
					errs <- err
				}
			}
		}(w)
	}
	wg.Wait()
	close(errs)
	for err := range errs {
		t.Fatalf("concurrent group commit error: %v", err)
	}

	seq, maxTS := eng.TableVersion(100)
	if seq < workers*perWorker || maxTS == 0 {
		t.Fatalf("unexpected table version seq=%d maxTS=%d", seq, maxTS)
	}
}

func TestFourWaySlabRowCacheLargePayload(t *testing.T) {
	eng, err := OpenMemEngine(64)
	if err != nil {
		t.Fatal(err)
	}
	defer eng.Close()
	clock := NewClock()

	bigStr := string(make([]byte, 900)) // Exceeds old 128B limit, fits inside 2KB slab
	pk := EncodeInt64(nil, 42)
	payload := EncodeRowPayload([]any{int64(42), bigStr})
	if err := eng.PutCommittedRow(101, pk, payload, clock); err != nil {
		t.Fatal(err)
	}
	got, found, err := eng.GetRawRowInto(101, pk, clock.Last(), nil)
	if err != nil || !found || len(got) != len(payload) {
		t.Fatalf("expected cached large payload len=%d, got found=%v len=%d err=%v", len(payload), found, len(got), err)
	}
}

func TestCDCRecordAndReplay(t *testing.T) {
	src, err := OpenMemEngine(64)
	if err != nil {
		t.Fatal(err)
	}
	defer src.Close()
	dst, err := OpenMemEngine(64)
	if err != nil {
		t.Fatal(err)
	}
	defer dst.Close()

	src.EnableCDC(1024)
	srcClock := NewClock()
	dstClock := NewClock()

	pk := EncodeInt64(nil, 7)
	pl := EncodeRowPayload([]any{int64(7), "replica_row"})
	if err := src.PutCommittedRow(200, pk, pl, srcClock); err != nil {
		t.Fatal(err)
	}

	entries := src.ReadCDC(0, 10)
	if len(entries) != 1 {
		t.Fatalf("expected 1 CDC entry, got %d", len(entries))
	}
	if err := dst.ApplyReplicatedEntry(entries[0], dstClock); err != nil {
		t.Fatal(err)
	}

	got, found, err := dst.GetRawRowInto(200, pk, dstClock.Last(), nil)
	if err != nil || !found || len(got) != len(pl) {
		t.Fatalf("replicated row mismatch: found=%v err=%v", found, err)
	}
}

func TestFindTableSplitKeys(t *testing.T) {
	eng, err := OpenMemEngine(64)
	if err != nil {
		t.Fatal(err)
	}
	defer eng.Close()
	clock := NewClock()

	tx := NewTxn(eng, clock, false)
	for i := int64(1); i <= 1000; i++ {
		_ = tx.PutRow(300, EncodeInt64(nil, i), []any{i, "row"})
	}
	if err := tx.Commit(); err != nil {
		t.Fatal(err)
	}

	splits := eng.FindTableSplitKeys(EncodeTablePrefix(300), EncodeTableUpperBound(300), 4)
	if len(splits) != 3 {
		t.Fatalf("expected 3 split keys for 4 workers, got %d", len(splits))
	}
}

func BenchmarkGroupCommit16Workers(b *testing.B) {
	eng, err := OpenEngine(b.TempDir(), 64, 100, true)
	if err != nil {
		b.Fatal(err)
	}
	defer eng.Close()
	eng.SetGroupCommitUs(250)
	clock := NewClock()
	pl := EncodeRowPayload([]any{int64(1), "group_commit_user", true})

	b.ResetTimer()
	b.SetParallelism(4) // 4 * GOMAXPROCS = 32 concurrent writers
	b.RunParallel(func(pb *testing.PB) {
		var i int64
		for pb.Next() {
			i++
			_ = eng.PutCommittedRow(100, EncodeInt64(nil, i*1000+7), pl, clock)
		}
	})
}
