package server

import (
	"context"
	"strings"
	"testing"
	"time"

	"github.com/SiddarthVuppunahalli/sharded-raft-transactional-kv-store/api/kvpb"
	"github.com/SiddarthVuppunahalli/sharded-raft-transactional-kv-store/transactions"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/status"
)

// TestSplitDeliversDecisionsOfOpenTransactions splits a range while three
// transactions that recorded its old boundaries are unacknowledged. Their
// decisions must still be delivered, because metadata publishes the split only
// once they are, but none of them may prepare on the shrunk range.
func TestSplitDeliversDecisionsOfOpenTransactions(t *testing.T) {
	node, _, participant, fixture := startPublicTransactions(t, func(cfg *Config) { cfg.EnableTopologyFencing = true })
	ctx, cancel := context.WithTimeout(context.Background(), 20*time.Second)
	defer cancel()
	old, err := node.localBinding(1)
	if err != nil {
		t.Fatal(err)
	}
	begin := func(id string) transactions.Record {
		t.Helper()
		r, err := node.txns.journal.Begin(ctx, id, []uint64{1}, strings.Repeat("a", 64))
		if err != nil {
			t.Fatal(err)
		}
		r.ParticipantRanges = []transactions.RangeBinding{old}
		fixture.mu.Lock()
		fixture.records[id] = r
		fixture.mu.Unlock()
		return r
	}
	prepare := func(r transactions.Record, key string) (*kvpb.PrepareResponse, error) {
		return participant.Prepare(ctx, &kvpb.PrepareRequest{TxnId: []byte(r.ID), RangeId: 1, StartTimestamp: &kvpb.Timestamp{WallTime: r.Start}, Writes: []*kvpb.TxnOp{txnPut(key, "v")}})
	}

	// Applied before the split, but the acknowledgment was lost.
	committed := begin("open-committed")
	if p, err := prepare(committed, "h-key"); err != nil || p.Vote != kvpb.PrepareResponse_YES {
		t.Fatalf("prepare: %+v %v", p, err)
	}
	if _, _, err := node.SplitRange(ctx, 1, "g"); err == nil {
		t.Fatal("split accepted while an intent was prepared")
	}
	if committed, err = node.txns.journal.Decide(ctx, committed.ID, "COMMITTED"); err != nil {
		t.Fatal(err)
	}
	commit := &kvpb.CommitRequest{TxnId: []byte(committed.ID), RangeId: 1, CommitTimestamp: &kvpb.Timestamp{WallTime: committed.Commit}}
	if _, err := participant.Commit(ctx, commit); err != nil {
		t.Fatal(err)
	}
	aborted, pending := begin("open-aborted"), begin("open-pending")
	if _, err := node.txns.journal.Decide(ctx, aborted.ID, "ABORTED"); err != nil {
		t.Fatal(err)
	}

	_, right, err := node.SplitRange(ctx, 1, "g")
	if err != nil {
		t.Fatal(err)
	}

	if _, err := participant.Commit(ctx, commit); err != nil {
		t.Fatalf("commit redelivery after split: %v", err)
	}
	if _, err := participant.Abort(ctx, &kvpb.AbortRequest{TxnId: []byte(aborted.ID), RangeId: 1}); err != nil {
		t.Fatalf("abort delivery after split: %v", err)
	}
	// Both the moved and the kept half refuse a prepare bound to the old range.
	for _, key := range []string{"b-key", "h-key"} {
		if _, err := prepare(pending, key); status.Code(err) != codes.FailedPrecondition {
			t.Fatalf("prepare of %s with pre-split boundaries: %v", key, err)
		}
	}
	if _, err := node.txns.journal.Decide(ctx, pending.ID, "ABORTED"); err != nil {
		t.Fatal(err)
	}
	if _, err := participant.Abort(ctx, &kvpb.AbortRequest{TxnId: []byte(pending.ID), RangeId: 1}); err != nil {
		t.Fatalf("abort of a transaction overtaken by the split: %v", err)
	}

	// The committed value moved to the new range exactly once.
	store := node.sm.(*pebbleStateMachine).store(right.ID)
	state, _, err := store.LoadTransactionState()
	if err != nil || len(state.Versions["h-key"]) != 1 || len(state.Intents) != 0 {
		t.Fatalf("new range state: %+v %v", state, err)
	}

	// Anything but a smaller end key is still a different range.
	for _, change := range []func(*transactions.RangeBinding){
		func(b *transactions.RangeBinding) { b.StartKey = "a" },
		func(b *transactions.RangeBinding) { b.EndKey = "c" },
		func(b *transactions.RangeBinding) { b.ReplicaIDs = []uint64{1, 2} },
	} {
		b := old
		change(&b)
		if node.validateDecisionBinding(b) == nil {
			t.Fatalf("accepted decision for different range %+v", b)
		}
	}
}
