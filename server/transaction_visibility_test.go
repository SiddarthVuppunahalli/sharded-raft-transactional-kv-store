package server

import (
	"context"
	"testing"
	"time"

	"github.com/SiddarthVuppunahalli/sharded-raft-transactional-kv-store/api/kvpb"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/status"
)

func TestPublicPartialCommitIsResolvedBeforeSnapshotRead(t *testing.T) {
	node, kv, _, fixture := startPublicTransactions(t)
	ctx, cancel := context.WithTimeout(context.Background(), 10*time.Second)
	defer cancel()
	seed, err := kv.Txn(ctx, &kvpb.TxnRequest{TxnId: "seed", Ops: []*kvpb.TxnOp{txnPut("b-account", "100"), txnPut("x-account", "100")}})
	if err != nil || seed.Status != kvpb.TxnStatus_COMMITTED {
		t.Fatalf("seed: %+v %v", seed, err)
	}
	writeCtx, cancelWrite := context.WithCancel(ctx)
	defer cancelWrite()
	fixture.mu.Lock()
	fixture.blockCommitID = "partial-transfer"
	fixture.onBlockedCommit = cancelWrite
	fixture.mu.Unlock()
	_, err = kv.Txn(writeCtx, &kvpb.TxnRequest{TxnId: "partial-transfer", Ops: []*kvpb.TxnOp{txnPut("b-account", "90"), txnPut("x-account", "110")}})
	if status.Code(err) != codes.Canceled {
		t.Fatalf("coordinator was not interrupted during phase-two delivery: %v", err)
	}
	record, err := node.txns.journal.Get(ctx, "partial-transfer")
	if err != nil || record.Status != "COMMITTED" {
		t.Fatalf("decision lost: %+v %v", record, err)
	}
	state, _, err := node.storages[1].LoadTransactionState()
	if err != nil || state.Intents[record.ID].ID != record.ID {
		t.Fatalf("test did not leave range 2 prepared: %+v %v", state, err)
	}
	// The coordinator still cannot deliver Commit to range 2. A snapshot read
	// resolves the durable decision itself through the local ordered Finish.
	audit, err := kv.Txn(ctx, &kvpb.TxnRequest{TxnId: "audit-partial", Ops: []*kvpb.TxnOp{txnGet("b-account"), txnGet("x-account")}})
	if err != nil || audit.Status != kvpb.TxnStatus_COMMITTED || len(audit.Results) != 2 || string(audit.Results[0].Value) != "90" || string(audit.Results[1].Value) != "110" {
		t.Fatalf("snapshot exposed a partial transfer: %+v %v", audit, err)
	}
	fixture.mu.Lock()
	fixture.blockCommitID = ""
	fixture.onBlockedCommit = nil
	fixture.mu.Unlock()
	if err := node.txns.coordinator().Recover(ctx); err != nil {
		t.Fatal(err)
	}
	record, err = node.txns.journal.Get(ctx, "partial-transfer")
	if err != nil || len(record.Acknowledged) != 2 {
		t.Fatalf("recovery did not acknowledge resolved range: %+v %v", record, err)
	}
}

func TestPublicRetryResumesItsOwnPendingPreparedWrites(t *testing.T) {
	node, kv, _, fixture := startPublicTransactions(t)
	ctx, cancel := context.WithTimeout(context.Background(), 10*time.Second)
	defer cancel()
	if _, err := kv.Txn(ctx, &kvpb.TxnRequest{TxnId: "seed", Ops: []*kvpb.TxnOp{txnPut("b-account", "100"), txnPut("x-account", "100")}}); err != nil {
		t.Fatal(err)
	}
	request := &kvpb.TxnRequest{TxnId: "resume", Ops: []*kvpb.TxnOp{txnGet("b-account"), txnGet("x-account"), txnPut("b-account", "90"), txnPut("x-account", "110")}}
	fixture.mu.Lock()
	fixture.failDecisionBefore = true
	fixture.mu.Unlock()
	if _, err := kv.Txn(ctx, request); status.Code(err) != codes.Unavailable {
		t.Fatalf("expected pending decision after prepare: %v", err)
	}
	for _, store := range node.storages {
		state, _, err := store.LoadTransactionState()
		if err != nil || state.Intents["resume"].ID != "resume" {
			t.Fatalf("test did not persist pending prepare: %+v %v", state, err)
		}
	}
	response, err := kv.Txn(ctx, request)
	if err != nil || response.Status != kvpb.TxnStatus_COMMITTED || len(response.Results) != 2 || string(response.Results[0].Value) != "100" || string(response.Results[1].Value) != "100" {
		t.Fatalf("retry blocked on its own intents or changed snapshot: %+v %v", response, err)
	}
}
