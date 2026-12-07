package multiraft

import (
	"context"
	"errors"
	"testing"
	"time"

	"github.com/SiddarthVuppunahalli/sharded-raft-transactional-kv-store/transactions"
	"go.etcd.io/raft/v3"
)

func TestSnapshotResultsCapturedBeforeLaterApplies(t *testing.T) {
	store, err := OpenPebbleStorage(t.TempDir())
	if err != nil {
		t.Fatal(err)
	}
	group, err := NewGroup(GroupConfig{Descriptor: RangeDescriptor{ID: 1}, NodeID: 1,
		Peers: []raft.Peer{{ID: 1}}, Storage: store})
	if err != nil {
		_ = store.Close()
		t.Fatal(err)
	}
	cancel, done := runTestGroup(t, group)
	t.Cleanup(func() { cancel(); group.Stop(); <-done; _ = store.Close() })
	waitForLeader(t, []*Group{group})
	old := transactions.Intent{ID: "old", Start: 1, Writes: []transactions.Write{{Key: "apple", Value: []byte("old")}}}
	if applied := proposeTransaction(t, group, "seed", TransactionCommand{Intent: &old}); applied.Err != nil {
		t.Fatal(applied.Err)
	}
	if applied := proposeTransaction(t, group, "seed-commit", TransactionCommand{ID: "old", Status: "COMMITTED", Timestamp: 2}); applied.Err != nil {
		t.Fatal(applied.Err)
	}
	newIntent := transactions.Intent{ID: "new", Start: 3, Writes: []transactions.Write{{Key: "apple", Value: []byte("new")}}}
	ctx, stop := context.WithTimeout(context.Background(), 5*time.Second)
	defer stop()
	for _, command := range []Command{
		{Op: "snapshot", Key: "apple", Snapshot: 8, ReqID: "old-read"},
		{Op: "txn", ReqID: "prepare", Transaction: &TransactionCommand{Intent: &newIntent}},
		{Op: "snapshot", Key: "apple", Snapshot: 8, ReqID: "blocked-read"},
		{Op: "txn", ReqID: "commit", Transaction: &TransactionCommand{ID: "new", Status: "COMMITTED", Timestamp: 5}},
		{Op: "snapshot", Key: "apple", Snapshot: 8, ReqID: "new-read"},
	} {
		if err := group.Propose(ctx, command); err != nil {
			t.Fatal(err)
		}
	}
	results := map[string]Applied{}
	for len(results) < 5 {
		select {
		case result := <-group.Applied():
			results[result.Command.ReqID] = result
		case <-ctx.Done():
			t.Fatal("ordered commands did not apply")
		}
	}
	// Consume all results only after the last snapshot has applied. Reading
	// Pebble now instead of capturing at apply would give NEW for every read.
	before, blocked, after := results["old-read"], results["blocked-read"], results["new-read"]
	if before.Err != nil || before.Snapshot == nil || string(before.Snapshot.Value.Value) != "old" {
		t.Fatalf("first read observed a later apply: %+v", before)
	}
	if !errors.Is(blocked.Err, transactions.ErrUnresolved) || blocked.Snapshot == nil || blocked.Snapshot.Value.Found || len(blocked.Snapshot.Blocking) != 1 {
		t.Fatalf("blocked read lost its ordered intent: %+v", blocked)
	}
	if after.Err != nil || after.Snapshot == nil || string(after.Snapshot.Value.Value) != "new" {
		t.Fatalf("last read missed preceding commit: %+v", after)
	}
}
