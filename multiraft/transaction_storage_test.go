package multiraft

import (
	"errors"
	"testing"

	"github.com/cockroachdb/pebble"

	"github.com/SiddarthVuppunahalli/sharded-raft-transactional-kv-store/transactions"
)

func TestTransactionCheckpointSurvivesRestart(t *testing.T) {
	dir := t.TempDir()
	store, err := OpenPebbleStorage(dir)
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() {
		if store != nil {
			_ = store.Close()
		}
	})
	apply := func(index uint64, command TransactionCommand, want error) {
		t.Helper()
		result, err := store.ApplyTransaction(index, command)
		if err != nil || !errors.Is(result, want) {
			t.Fatalf("apply %d: result=%v storage=%v; want %v", index, result, err, want)
		}
	}
	reopen := func() {
		t.Helper()
		if err := store.Close(); err != nil {
			t.Fatal(err)
		}
		store, err = OpenPebbleStorage(dir)
		if err != nil {
			t.Fatal(err)
		}
	}
	intent := transactions.Intent{ID: "first", Start: 10, Writes: []transactions.Write{{Key: "apple", Value: []byte("red")}}}
	apply(5, TransactionCommand{Intent: &intent}, nil)
	reopen()
	state, index, err := store.LoadTransactionState()
	if err != nil || index != 5 || len(state.Intents) != 1 {
		t.Fatalf("prepared checkpoint: index=%d state=%+v err=%v", index, state, err)
	}
	if _, err := state.Read("apple", 20); !errors.Is(err, transactions.ErrUnresolved) {
		t.Fatalf("prepared intent lost on restart: %v", err)
	}
	other := transactions.Intent{ID: "other", Start: 11, Writes: intent.Writes}
	apply(6, TransactionCommand{Intent: &other}, transactions.ErrConflict)
	reopen()
	state, index, err = store.LoadTransactionState()
	if err != nil || index != 6 || len(state.Intents) != 1 {
		t.Fatalf("rejected conflict changed prepared state: index=%d state=%+v err=%v", index, state, err)
	}
	// Recovered copies must not allow a caller to mutate the durable state.
	delete(state.Intents, "first")
	apply(7, TransactionCommand{ID: "first", Status: "COMMITTED", Timestamp: 20}, nil)
	reopen()
	state, index, err = store.LoadTransactionState()
	if err != nil || index != 7 || len(state.Intents) != 0 {
		t.Fatalf("committed checkpoint: index=%d state=%+v err=%v", index, state, err)
	}
	value, err := state.Read("apple", 20)
	if err != nil || !value.Found || string(value.Value) != "red" {
		t.Fatalf("committed value lost: %+v %v", value, err)
	}
	// A stale replay must never silently turn the rejected prepare into YES.
	if _, err := store.ApplyTransaction(6, TransactionCommand{Intent: &other}); err == nil {
		t.Fatal("accepted an already checkpointed index")
	}
	apply(8, TransactionCommand{ID: "late", Status: "ABORTED"}, nil)
	reopen()
	late := transactions.Intent{ID: "late", Start: 30, Writes: intent.Writes}
	result, err := store.ApplyTransaction(9, TransactionCommand{Intent: &late})
	if err != nil || result == nil {
		t.Fatalf("durable abort did not fence late prepare: %v %v", result, err)
	}
	state, index, err = store.LoadTransactionState()
	if err != nil || index != 9 || len(state.Intents) != 0 {
		t.Fatalf("rejected prepare checkpoint: index=%d state=%+v err=%v", index, state, err)
	}
}

func TestTransactionCheckpointRejectsCorruption(t *testing.T) {
	store, err := OpenPebbleStorage(t.TempDir())
	if err != nil {
		t.Fatal(err)
	}
	defer store.Close()
	if err := store.db.Set(transactionCheckpointKey, []byte("broken"), pebble.Sync); err != nil {
		t.Fatal(err)
	}
	if _, _, err := store.LoadTransactionState(); err == nil {
		t.Fatal("corrupt checkpoint was accepted as empty state")
	}
	if _, err := store.ApplyTransaction(1, TransactionCommand{ID: "x", Status: "ABORTED"}); err == nil {
		t.Fatal("corrupt checkpoint was overwritten")
	}
}
