package server

import (
	"context"
	"crypto/sha256"
	"encoding/hex"
	"errors"
	"testing"
	"time"

	"github.com/SiddarthVuppunahalli/sharded-raft-transactional-kv-store/api/kvpb"
	"github.com/SiddarthVuppunahalli/sharded-raft-transactional-kv-store/transactions"
	"google.golang.org/protobuf/proto"
)

func TestPublicOwnedTransactionRecoveryAfterPartialPrepare(t *testing.T) {
	node, kv, _, fixture := startPublicTransactions(t, func(cfg *Config) { cfg.EnableTransactionRecovery = true })
	ctx, cancel := context.WithTimeout(context.Background(), 10*time.Second)
	defer cancel()
	j := node.txns.journal.(transactions.LeasedJournal)
	req := &kvpb.TxnRequest{TxnId: "orphaned-owner", Ops: []*kvpb.TxnOp{txnPut("b-orphan", "bad"), txnPut("x-orphan", "bad")}}
	wire, _ := (proto.MarshalOptions{Deterministic: true}).Marshal(req)
	hash := sha256.Sum256(wire)
	r, err := j.BeginOwned(ctx, req.TxnId, []uint64{1, 2}, hex.EncodeToString(hash[:]), "crashed-process")
	if err != nil {
		t.Fatal(err)
	}
	in := transactions.Intent{ID: r.ID, Start: r.Start, Writes: []transactions.Write{{Key: "b-orphan", Value: []byte("bad")}}}
	if err := node.txns.participant.Prepare(ctx, 1, in); err != nil {
		t.Fatal(err)
	}
	// A second coordinator cannot adopt an active owner's PENDING request.
	if _, err := node.txns.coordinator().Begin(ctx, r.ID, r.Participants, r.Hash); !errors.Is(err, transactions.ErrOwnerBusy) {
		t.Fatalf("ownership stolen: %v", err)
	}
	if err := node.txns.coordinator().Recover(ctx); err != nil {
		t.Fatal(err)
	}
	state, _, _ := node.storages[0].LoadTransactionState()
	if len(state.Intents) != 1 {
		t.Fatal("local recovery inferred an abort")
	}
	// Simulate the committed metadata tick at expiry, then ordinary recovery.
	fixture.advanceLeaseTicks(30)
	if err := node.txns.coordinator().Recover(ctx); err != nil {
		t.Fatal(err)
	}
	r, err = j.Get(ctx, r.ID)
	if err != nil || r.Status != "ABORTED" || len(r.Acknowledged) != 2 {
		t.Fatalf("recovery: %+v %v", r, err)
	}
	if _, err := j.DecideOwned(ctx, r.ID, "COMMITTED", "crashed-process"); err == nil {
		t.Fatal("late commit accepted")
	}
	// Even an internal delayed prepare cannot recreate an intent after abort.
	if err := node.Prepare(ctx, 1, in); err == nil {
		t.Fatal("late prepare escaped durable abort fencing")
	}
	for _, store := range node.storages {
		state, _, err := store.LoadTransactionState()
		if err != nil || len(state.Intents) != 0 {
			t.Fatalf("orphan intents remain: %+v %v", state, err)
		}
	}
	retry, err := kv.Txn(ctx, req)
	if err != nil || retry.Status != kvpb.TxnStatus_ABORTED {
		t.Fatalf("retry resurrected request: %+v %v", retry, err)
	}
	// New work on those keys succeeds after recovery released the intents.
	committed, err := kv.Txn(ctx, &kvpb.TxnRequest{TxnId: "after-orphan", Ops: []*kvpb.TxnOp{txnPut("b-orphan", "90"), txnPut("x-orphan", "110")}})
	if err != nil || committed.Status != kvpb.TxnStatus_COMMITTED {
		t.Fatalf("keys remain blocked: %+v %v", committed, err)
	}
}

func TestPublicLeaseModeCanRetryCompletedLegacyTransaction(t *testing.T) {
	node, kv, _, _ := startPublicTransactions(t, func(cfg *Config) { cfg.EnableTransactionRecovery = true })
	ctx, cancel := context.WithTimeout(context.Background(), 10*time.Second)
	defer cancel()
	req := &kvpb.TxnRequest{TxnId: "legacy-completed", Ops: []*kvpb.TxnOp{txnPut("b-legacy", "value")}}
	wire, _ := (proto.MarshalOptions{Deterministic: true}).Marshal(req)
	hash := sha256.Sum256(wire)
	r, err := node.txns.journal.Begin(ctx, req.TxnId, []uint64{1}, hex.EncodeToString(hash[:]))
	if err != nil {
		t.Fatal(err)
	}
	legacy := &transactions.Coordinator{Journal: node.txns.journal, Participant: node.txns.participant}
	r, err = legacy.CommitBegun(ctx, r, map[uint64]transactions.Intent{1: {Writes: []transactions.Write{{Key: "b-legacy", Value: []byte("value")}}}})
	if err != nil {
		t.Fatal(err)
	}
	before := &kvpb.TxnResponse{TxnId: []byte(r.ID), Status: kvpb.TxnStatus_COMMITTED, CommitTimestamp: &kvpb.Timestamp{WallTime: r.Commit}}
	after, err := kv.Txn(ctx, req)
	if err != nil || !proto.Equal(before, after) {
		t.Fatalf("completed retry changed after upgrade: %+v %v", after, err)
	}
}
