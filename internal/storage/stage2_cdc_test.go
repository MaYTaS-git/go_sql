package storage

import (
	"bytes"
	"errors"
	"testing"
)

func TestDurableCDCRetentionGapSnapshotAndReadOnlyGuard(t *testing.T) {
	dir := t.TempDir()
	eng, err := OpenEngine(dir, 32, 100, false)
	if err != nil {
		t.Fatal(err)
	}
	eng.EnableCDC(1024)
	clk := NewClock()

	// Write > 2100 rows so WAL retention trims early entries past 1024+1024 window.
	for i := int64(1); i <= 2100; i++ {
		pk := EncodeInt64(nil, i)
		pl := EncodeRowPayload([]any{i, "v"})
		if err := eng.PutCommittedRow(500, pk, pl, clk); err != nil {
			t.Fatal(err)
		}
	}
	_ = eng.Set([]byte("/meta/catalog/v1"), []byte(`{"epoch":7}`))
	topBeforeClose := eng.CDCNextSeq()
	if topBeforeClose < 2101 {
		t.Fatalf("unexpected CDCNextSeq=%d", topBeforeClose)
	}
	_ = eng.Close()

	// Reopen same Pebble dir and verify durable WAL recovery + gap detection.
	eng2, err := OpenEngine(dir, 32, 100, false)
	if err != nil {
		t.Fatal(err)
	}
	defer eng2.Close()
	eng2.EnableCDC(1024)
	if eng2.CDCNextSeq() != topBeforeClose {
		t.Fatalf("reopened CDCNextSeq=%d want %d", eng2.CDCNextSeq(), topBeforeClose)
	}
	_, gap := eng2.ReadCDCChecked(0, 10)
	if !gap {
		t.Fatalf("expected retention gap=true for afterSeq=0 after >2100 trimmed entries")
	}

	// Export consistent snapshot from eng2 and restore into fresh replica engine.
	rep, err := OpenMemEngine(32)
	if err != nil {
		t.Fatal(err)
	}
	defer rep.Close()
	rep.SetReadOnlyReplica(true)

	// Verify read-only guard rejects writes on replica.
	if werr := rep.PutCommittedRow(500, EncodeInt64(nil, 9999), []byte("x"), NewClock()); !errors.Is(werr, ErrReadOnlyReplica) {
		t.Fatalf("expected ErrReadOnlyReplica on PutCommittedRow, got %v", werr)
	}
	tx := NewTxn(rep, NewClock(), false)
	_ = tx.PutRow(500, EncodeInt64(nil, 9999), []any{int64(9999), "x"})
	if cerr := tx.Commit(); !errors.Is(cerr, ErrReadOnlyReplica) {
		t.Fatalf("expected ErrReadOnlyReplica on Txn.Commit, got %v", cerr)
	}

	if err := rep.ResetForSnapshot(); err != nil {
		t.Fatal(err)
	}
	repClk := NewClock()
	snapSeq, err := eng2.ExportSnapshot(128, func(pairs [][2][]byte) error {
		return rep.ApplySnapshotChunk(pairs, repClk)
	})
	if err != nil || snapSeq != topBeforeClose {
		t.Fatalf("ExportSnapshot snapSeq=%d want %d err=%v", snapSeq, topBeforeClose, err)
	}
	if err := rep.FinalizeSnapshot(snapSeq); err != nil {
		t.Fatal(err)
	}
	if rep.ReplicaAppliedSeq() != snapSeq {
		t.Fatalf("ReplicaAppliedSeq=%d want %d", rep.ReplicaAppliedSeq(), snapSeq)
	}
	got, found, gerr := rep.GetRawRowInto(500, EncodeInt64(nil, 1), repClk.Last(), nil)
	if gerr != nil || !found || len(got) == 0 {
		t.Fatalf("missing row 1 after snapshot restore: found=%v err=%v", found, gerr)
	}
	metaVal, cl, merr := rep.Get([]byte("/meta/catalog/v1"))
	if merr != nil || !bytes.Equal(metaVal, []byte(`{"epoch":7}`)) {
		t.Fatalf("missing /meta/catalog/v1 after snapshot: %v", merr)
	}
	if cl != nil {
		_ = cl.Close()
	}
}
