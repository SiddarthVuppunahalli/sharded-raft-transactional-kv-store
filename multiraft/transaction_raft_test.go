package multiraft

import (
	"context"
	"errors"
	"fmt"
	"path/filepath"
	"testing"
	"time"

	"github.com/SiddarthVuppunahalli/sharded-raft-transactional-kv-store/transactions"
	"go.etcd.io/raft/v3"
)

// Wait for the actual durable application, not merely acceptance of a proposal.
func proposeTransaction(t *testing.T, group *Group, id string, command TransactionCommand) Applied {
	t.Helper()
	return proposeAndWait(t, group, Command{Op: "txn", ReqID: id, Transaction: &command})
}

func proposeAndWait(t *testing.T, group *Group, command Command) Applied {
	t.Helper()
	ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
	defer cancel()
	if err := group.Propose(ctx, command); err != nil {
		t.Fatal(err)
	}
	for {
		select {
		case applied := <-group.Applied():
			if applied.Command.ReqID == command.ReqID {
				return applied
			}
		case <-ctx.Done():
			t.Fatalf("participant command %q did not apply", command.ReqID)
		}
	}
}

func TestParticipantRaftRestartAndConflict(t *testing.T) {
	dir := t.TempDir()
	var store *PebbleStorage
	var group *Group
	var cancel context.CancelFunc
	var done <-chan struct{}
	stop := func() {
		if group != nil {
			cancel()
			group.Stop()
			<-done
			group = nil
		}
		if store != nil {
			if err := store.Close(); err != nil {
				t.Error(err)
			}
			store = nil
		}
	}
	t.Cleanup(stop)
	start := func(restart bool) {
		t.Helper()
		var err error
		store, err = OpenPebbleStorage(dir)
		if err != nil {
			t.Fatal(err)
		}
		peers := []raft.Peer{{ID: 1}}
		if restart {
			peers = nil
		}
		group, err = NewGroup(GroupConfig{Descriptor: RangeDescriptor{ID: 1, EndKey: "m"}, NodeID: 1, Peers: peers, Storage: store})
		if err != nil {
			t.Fatal(err)
		}
		cancel, done = runTestGroup(t, group)
		waitForLeader(t, []*Group{group})
	}
	start(false)
	intent := transactions.Intent{ID: "first", Start: 10, Writes: []transactions.Write{{Key: "apple", Value: []byte("red")}}}
	prepared := proposeTransaction(t, group, "prepare", TransactionCommand{Intent: &intent})
	if prepared.Err != nil {
		t.Fatal(prepared.Err)
	}
	stop()
	start(true)
	state, index, err := store.LoadTransactionState()
	if err != nil || index != prepared.Index || len(state.Intents) != 1 {
		t.Fatalf("restart lost prepare: index=%d state=%+v err=%v", index, state, err)
	}
	other := transactions.Intent{ID: "other", Start: 11, Writes: intent.Writes}
	conflict := proposeTransaction(t, group, "conflict", TransactionCommand{Intent: &other})
	if !errors.Is(conflict.Err, transactions.ErrConflict) {
		t.Fatalf("expected conflict vote, got %v", conflict.Err)
	}
	// A rejected prepare must not terminate the range loop. Commit can follow.
	committed := proposeTransaction(t, group, "commit", TransactionCommand{ID: "first", Status: "COMMITTED", Timestamp: 20})
	if committed.Err != nil {
		t.Fatal(committed.Err)
	}
	stop()
	start(true)
	// Successful new application also proves restart did not replay old prepares
	// against the committed outcome and stop on a stale checkpoint index.
	aborted := proposeTransaction(t, group, "abort", TransactionCommand{ID: "late", Status: "ABORTED"})
	if aborted.Err != nil {
		t.Fatal(aborted.Err)
	}
	late := transactions.Intent{ID: "late", Start: 30, Writes: intent.Writes}
	if result := proposeTransaction(t, group, "late-prepare", TransactionCommand{Intent: &late}); result.Err == nil {
		t.Fatal("late prepare ignored durable abort fence")
	}
	state, _, err = store.LoadTransactionState()
	if err != nil {
		t.Fatal(err)
	}
	value, err := state.Read("apple", 20)
	if err != nil || !value.Found || string(value.Value) != "red" {
		t.Fatalf("restart lost committed MVCC version: %+v %v", value, err)
	}
}

func TestParticipantProposalValidatesAllRangeKeysAndDurability(t *testing.T) {
	store, err := OpenPebbleStorage(t.TempDir())
	if err != nil {
		t.Fatal(err)
	}
	defer store.Close()
	group, err := NewGroup(GroupConfig{Descriptor: RangeDescriptor{ID: 1, EndKey: "m"}, NodeID: 1, Peers: []raft.Peer{{ID: 1}}, Storage: store})
	if err != nil {
		t.Fatal(err)
	}
	defer group.Stop()
	for _, intent := range []transactions.Intent{
		{ID: "write", Start: 1, Writes: []transactions.Write{{Key: "apple"}, {Key: "zebra"}}},
		{ID: "guard", Start: 1, Writes: []transactions.Write{{Key: "apple"}}, Compares: []transactions.Compare{{Key: "zebra"}}},
	} {
		if err := group.Propose(context.Background(), Command{Op: "txn", Transaction: &TransactionCommand{Intent: &intent}}); err == nil {
			t.Fatal("accepted a participant payload spanning ranges")
		}
	}
	memory, err := NewGroup(GroupConfig{Descriptor: RangeDescriptor{ID: 1}, NodeID: 1, Peers: []raft.Peer{{ID: 1}}})
	if err != nil {
		t.Fatal(err)
	}
	defer memory.Stop()
	if err := memory.Propose(context.Background(), Command{Op: "txn", Transaction: &TransactionCommand{ID: "x", Status: "ABORTED"}}); err == nil {
		t.Fatal("accepted participant operation without durable storage")
	}
}

func TestParticipantReplicatesToThreeDurableRanges(t *testing.T) {
	// Register directory cleanup before database cleanup (Cleanup runs LIFO).
	dir := t.TempDir()
	transport := NewMemoryTransport()
	var groups []*Group
	var stores []*PebbleStorage
	var cancels []context.CancelFunc
	var dones []<-chan struct{}
	t.Cleanup(func() {
		for i, group := range groups {
			cancels[i]()
			group.Stop()
			<-dones[i]
		}
		for _, store := range stores {
			_ = store.Close()
		}
	})
	for id := uint64(1); id <= 3; id++ {
		store, err := OpenPebbleStorage(filepath.Join(dir, fmt.Sprintf("node-%d", id)))
		if err != nil {
			t.Fatal(err)
		}
		stores = append(stores, store)
		group, err := NewGroup(GroupConfig{Descriptor: RangeDescriptor{ID: 1}, NodeID: id,
			Peers: []raft.Peer{{ID: 1}, {ID: 2}, {ID: 3}}, Storage: store, Transport: transport})
		if err != nil {
			t.Fatal(err)
		}
		groups = append(groups, group)
		cancel, done := runTestGroup(t, group)
		cancels = append(cancels, cancel)
		dones = append(dones, done)
	}
	leader := waitForLeader(t, groups)
	intent := transactions.Intent{ID: "replicated", Start: 10, Writes: []transactions.Write{{Key: "apple", Value: []byte("red")}}}
	prepared := proposeTransaction(t, leader, "prepare", TransactionCommand{Intent: &intent})
	if prepared.Err != nil {
		t.Fatal(prepared.Err)
	}
	wait := func(committed bool) {
		t.Helper()
		deadline := time.Now().Add(5 * time.Second)
		for time.Now().Before(deadline) {
			matched := 0
			for _, store := range stores {
				state, _, err := store.LoadTransactionState()
				if err != nil {
					t.Fatal(err)
				}
				if !committed && state.Intents[intent.ID].ID == intent.ID {
					matched++
				} else if committed && state.Outcomes[intent.ID].Status == "COMMITTED" && len(state.Intents) == 0 {
					value, err := state.Read("apple", 20)
					if err == nil && value.Found && string(value.Value) == "red" {
						matched++
					}
				}
			}
			if matched == len(stores) {
				return
			}
			time.Sleep(20 * time.Millisecond)
		}
		t.Fatalf("participant did not converge on all durable replicas (committed=%v)", committed)
	}
	wait(false)
	if applied := proposeTransaction(t, leader, "commit", TransactionCommand{ID: intent.ID, Status: "COMMITTED", Timestamp: 20}); applied.Err != nil {
		t.Fatal(applied.Err)
	}
	wait(true)
}
