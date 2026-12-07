package storage

import (
	"fmt"
	"testing"
	"time"

	"github.com/cockroachdb/pebble"
)

func TestTableStateNoAliasingBeyond4096AndStringSplits(t *testing.T) {
	eng, err := OpenMemEngine(64)
	if err != nil {
		t.Fatal(err)
	}
	defer eng.Close()
	clk := NewClock()

	// Verify tableID 1001 and 1001+4096 (5097) never share epochs or commit sequences.
	idA, idB := uint32(1001), uint32(1001+4096)
	pk := EncodeInt64(nil, 42)
	if err := eng.PutCommittedRow(idA, pk, []byte("valA"), clk); err != nil {
		t.Fatal(err)
	}
	seqA, _ := eng.TableVersion(idA)
	seqB, _ := eng.TableVersion(idB)
	if seqA == 0 || seqB != 0 {
		t.Fatalf("expected isolated table versions: seqA=%d seqB=%d", seqA, seqB)
	}
	_ = eng.DeleteRange(EncodeTablePrefix(idB), EncodeTableUpperBound(idB))
	if epA, epB := eng.getTableEpoch(idA), eng.getTableEpoch(idB); epA != 0 || epB == 0 {
		t.Fatalf("expected isolated epochs after idB DeleteRange: epA=%d epB=%d", epA, epB)
	}

	// Verify string-PK memtable splits via splitByByteProbing.
	strTbl := uint32(2002)
	rows := make([]BatchRow, 512)
	for i := range rows {
		rows[i] = BatchRow{
			PKBytes: EncodeString(nil, fmt.Sprintf("user_%05d", i)),
			Payload: []byte("row"),
		}
	}
	if _, _, _, err := eng.CommitDirectBatch(strTbl, rows, true, clk); err != nil {
		t.Fatal(err)
	}
	splits := eng.FindTableSplitKeys(EncodeTablePrefix(strTbl), EncodeTableUpperBound(strTbl), 8)
	if len(splits) < 3 {
		t.Fatalf("expected multi-worker string PK splits >= 3, got %d", len(splits))
	}
}

func TestMVCCGarbageCollectionPreservesExplicitSnapshot(t *testing.T) {
	eng, err := OpenMemEngine(64)
	if err != nil {
		t.Fatal(err)
	}
	defer eng.Close()
	clk := NewClock()
	tid := uint32(3003)

	pk1 := EncodeInt64(nil, 1)
	pk2 := EncodeInt64(nil, 2)
	_ = eng.PutCommittedRow(tid, pk1, []byte("v1"), clk)
	_ = eng.PutCommittedRow(tid, pk2, []byte("keep2"), clk)

	// Hold an explicit snapshot reading "v1" on pk1.
	snapTx := NewTxn(eng, clk, true)
	snapTx.SetExplicit(true)

	// Overwrite pk1 multiple times and delete pk2 after snapshot starts.
	_ = eng.PutCommittedRow(tid, pk1, []byte("v2"), clk)
	_ = eng.PutCommittedRow(tid, pk1, []byte("v3"), clk)
	_, _ = eng.DeleteCommittedRowIfExists(tid, pk2, clk)

	wm := eng.SafeGCWatermark(clk, 0)
	// GC strictly at watermark must preserve "v1" visible to snapTx and remove nothing newer.
	if _, err := eng.VacuumTableMVCC(tid, wm, 100); err != nil {
		t.Fatal(err)
	}
	raw, found, err := eng.GetRawRowInto(tid, pk1, snapTx.ReadTS, nil)
	if err != nil || !found || string(raw) != "v1" {
		t.Fatalf("explicit snapshot lost old version after GC: found=%v raw=%q err=%v", found, raw, err)
	}

	_ = snapTx.Rollback()
	time.Sleep(2 * time.Millisecond)
	wmAfter := eng.SafeGCWatermark(clk, 0)
	deleted, err := eng.VacuumTableMVCC(tid, wmAfter, 100)
	if err != nil {
		t.Fatal(err)
	}
	if deleted < 3 {
		t.Fatalf("expected >=3 superseded/tombstoned MVCC versions collected, got %d", deleted)
	}

	// Only latest pk1 ("v3") should remain in Pebble; deleted pk2 should be completely purged.
	cnt := 0
	it, _ := eng.NewIter(&pebble.IterOptions{LowerBound: EncodeTablePrefix(tid), UpperBound: EncodeTableUpperBound(tid)})
	defer it.Close()
	for it.First(); it.Valid(); it.Next() {
		cnt++
	}
	if cnt != 1 {
		t.Fatalf("expected 1 retained MVCC key after GC, got %d", cnt)
	}
}
