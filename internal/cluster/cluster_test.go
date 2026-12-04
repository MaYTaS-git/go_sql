package cluster

import (
	"testing"
	"time"

	"gosql/internal/storage"
)

func TestConsistentHashShardRouter(t *testing.T) {
	r := NewShardRouter(64, 32)
	r.AddNode("10.0.0.1:5432")
	r.AddNode("10.0.0.2:5432")
	r.AddNode("10.0.0.3:5432")

	p1 := r.RouteKey(100, storage.EncodeInt64(nil, 42), 3)
	if p1.Leader == "" || len(p1.Replicas) != 2 {
		t.Fatalf("unexpected placement: %+v", p1)
	}
	p2 := r.RouteKey(100, storage.EncodeInt64(nil, 42), 3)
	if p1.ShardID != p2.ShardID || p1.Leader != p2.Leader {
		t.Fatalf("router not deterministic: %+v vs %+v", p1, p2)
	}
}

func TestLiveWALReplicationPrimaryToReplica(t *testing.T) {
	primaryEng, err := storage.OpenMemEngine(64)
	if err != nil {
		t.Fatal(err)
	}
	defer primaryEng.Close()
	primaryClock := storage.NewClock()

	replicaEng, err := storage.OpenMemEngine(64)
	if err != nil {
		t.Fatal(err)
	}
	defer replicaEng.Close()
	replicaClock := storage.NewClock()

	srv := NewReplicationServer("127.0.0.1:0", primaryEng)
	if err := srv.Start(); err != nil {
		t.Fatal(err)
	}
	defer srv.Stop()

	follower := StartReplicaFollower(srv.Addr(), replicaEng, replicaClock)
	defer follower.Stop()

	pk := storage.EncodeInt64(nil, 777)
	pl := storage.EncodeRowPayload([]any{int64(777), "replicated_user", 99.5})
	if err := primaryEng.PutCommittedRow(500, pk, pl, primaryClock); err != nil {
		t.Fatal(err)
	}

	deadline := time.Now().Add(2 * time.Second)
	for time.Now().Before(deadline) {
		raw, found, err := replicaEng.GetRawRowInto(500, pk, replicaClock.Last(), nil)
		if err == nil && found && len(raw) == len(pl) {
			return
		}
		time.Sleep(10 * time.Millisecond)
	}
	t.Fatalf("timed out waiting for replicated row on follower engine")
}
