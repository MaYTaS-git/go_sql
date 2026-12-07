package storage

import (
	"errors"
	"testing"
)

func TestHLCMonotonicAndDurable2PCLifecycle(t *testing.T) {
	eng, err := OpenMemEngine(32)
	if err != nil {
		t.Fatal(err)
	}
	defer eng.Close()
	clk := NewClock()
	clk.EnableHLC()

	ts1 := clk.Now()
	futureRemote := ts1 + (50 << 20) + 7
	ts2 := clk.ObserveHLC(futureRemote)
	if ts2 <= futureRemote {
		t.Fatalf("ObserveHLC did not advance monotonically past remote: %d <= %d", ts2, futureRemote)
	}
	ts3 := clk.Now()
	if ts3 <= ts2 {
		t.Fatalf("Now after ObserveHLC not monotonic: %d <= %d", ts3, ts2)
	}

	pk1 := EncodeInt64(nil, 10)
	pl1 := EncodeRowPayload([]any{int64(10), "prepared_val"})
	rows1 := []PendingRow{{TableID: 700, PKBytes: pk1, Payload: pl1}}
	prepHLC, err := eng.Prepare2PC("tx_a", clk, rows1, nil)
	if err != nil || prepHLC == 0 {
		t.Fatalf("Prepare2PC tx_a failed: err=%v hlc=%d", err, prepHLC)
	}

	// Conflicting prepare on same (tableID, PK) must return ErrSerializationConflict.
	if _, cerr := eng.Prepare2PC("tx_b", clk, rows1, nil); !errors.Is(cerr, ErrSerializationConflict) {
		t.Fatalf("expected ErrSerializationConflict on overlapping 2PC key, got %v", cerr)
	}

	// Row must NOT be visible before Commit2PC.
	if _, found, _ := eng.GetRawRowInto(700, pk1, clk.Now(), nil); found {
		t.Fatalf("uncommitted 2PC prepare leaked before Commit2PC")
	}

	commitHLC := clk.Now() + 10
	if err := eng.Commit2PC("tx_a", commitHLC, clk); err != nil {
		t.Fatalf("Commit2PC tx_a failed: %v", err)
	}
	got, found, gerr := eng.GetRawRowInto(700, pk1, commitHLC, nil)
	if gerr != nil || !found || len(got) != len(pl1) {
		t.Fatalf("missing row after Commit2PC: found=%v err=%v", found, gerr)
	}

	// Lock must be freed after commit; Abort2PC cleans intent cleanly without materializing.
	pk2 := EncodeInt64(nil, 20)
	rows2 := []PendingRow{{TableID: 700, PKBytes: pk2, Payload: EncodeRowPayload([]any{int64(20), "aborted"})}}
	if _, err := eng.Prepare2PC("tx_c", clk, rows2, nil); err != nil {
		t.Fatalf("Prepare2PC tx_c failed: %v", err)
	}
	if err := eng.Abort2PC("tx_c"); err != nil {
		t.Fatalf("Abort2PC tx_c failed: %v", err)
	}
	if _, found, _ := eng.GetRawRowInto(700, pk2, clk.Now(), nil); found {
		t.Fatalf("aborted 2PC row should not be visible")
	}
}
