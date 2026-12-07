package cluster

import (
	"bytes"
	"testing"
	"time"

	"gosql/internal/storage"
)

func waitUntil(t *testing.T, timeout time.Duration, cond func() bool, msg string) {
	t.Helper()
	deadline := time.Now().Add(timeout)
	for time.Now().Before(deadline) {
		if cond() {
			return
		}
		time.Sleep(5 * time.Millisecond)
	}
	t.Fatal(msg)
}

func TestReplicationWALStreamSnapshotAndRestart(t *testing.T) {
	pri, err := storage.OpenMemEngine(32)
	if err != nil {
		t.Fatal(err)
	}
	defer pri.Close()
	priClk := storage.NewClock()
	pri.EnableCDC(1024)

	// Overflow CDC retention window so lagging replica MUST take a Snapshot bootstrap first.
	for i := int64(1); i <= 2100; i++ {
		pk := storage.EncodeInt64(nil, i)
		pl := storage.EncodeRowPayload([]any{i, "seed"})
		if err := pri.PutCommittedRow(600, pk, pl, priClk); err != nil {
			t.Fatal(err)
		}
	}

	rs := NewReplicationServer("127.0.0.1:0", pri)
	if err := rs.Start(); err != nil {
		t.Fatal(err)
	}
	defer rs.Stop()

	repDir := t.TempDir()
	rep, err := storage.OpenEngine(repDir, 32, 100, false)
	if err != nil {
		t.Fatal(err)
	}
	repClk := storage.NewClock()
	rf := StartReplicaFollower(rs.Addr(), rep, repClk)

	waitUntil(t, 5*time.Second, func() bool {
		return rf.LastAppliedSeq() >= 2100
	}, "follower did not complete snapshot catch-up")

	if got, found, gerr := rep.GetRawRowInto(600, storage.EncodeInt64(nil, 1), repClk.Last(), nil); gerr != nil || !found || len(got) == 0 {
		t.Fatalf("replica missing snapshot row 1: found=%v err=%v", found, gerr)
	}

	// Stream live WAL updates including DeleteRange and /meta/.
	_ = pri.Set([]byte("/meta/catalog/v1"), []byte(`{"test":true}`))
	_ = pri.PutCommittedRow(600, storage.EncodeInt64(nil, 2101), storage.EncodeRowPayload([]any{int64(2101), "live"}), priClk)
	waitUntil(t, 3*time.Second, func() bool {
		_, ok, _ := rep.GetRawRowInto(600, storage.EncodeInt64(nil, 2101), repClk.Last(), nil)
		return ok
	}, "replica missed live WAL insert")

	// Stop follower cleanly, close & reopen replica Pebble DB, and confirm resume from persisted seq.
	rf.Stop()
	seqAtStop := rep.ReplicaAppliedSeq()
	if seqAtStop < 2102 {
		t.Fatalf("persisted ReplicaAppliedSeq=%d want >= 2102", seqAtStop)
	}
	_ = rep.Close()

	// Write while follower is down.
	_ = pri.PutCommittedRow(600, storage.EncodeInt64(nil, 2102), storage.EncodeRowPayload([]any{int64(2102), "gap_tail"}), priClk)

	rep2, err := storage.OpenEngine(repDir, 32, 100, false)
	if err != nil {
		t.Fatal(err)
	}
	defer rep2.Close()
	rep2Clk := storage.NewClock()
	rf2 := StartReplicaFollower(rs.Addr(), rep2, rep2Clk)
	defer rf2.Stop()

	waitUntil(t, 3*time.Second, func() bool {
		_, ok, _ := rep2.GetRawRowInto(600, storage.EncodeInt64(nil, 2102), rep2Clk.Last(), nil)
		return ok
	}, "restarted follower did not tail missed WAL mutation")

	mv, mcl, merr := rep2.Get([]byte("/meta/catalog/v1"))
	if merr != nil || !bytes.Equal(mv, []byte(`{"test":true}`)) {
		t.Fatalf("replicated /meta/ mismatch: %v", merr)
	}
	if mcl != nil {
		_ = mcl.Close()
	}

	// Verify DeleteRange (TRUNCATE) propagates cleanly.
	_ = pri.DeleteRange(storage.EncodeTablePrefix(600), storage.EncodeTableUpperBound(600))
	waitUntil(t, 3*time.Second, func() bool {
		_, ok, _ := rep2.GetRawRowInto(600, storage.EncodeInt64(nil, 2102), rep2Clk.Last(), nil)
		return !ok
	}, "DeleteRange did not propagate to replica")
}
