package server

import (
	"context"
	"errors"
	"sync"
	"testing"
	"time"

	"github.com/SiddarthVuppunahalli/sharded-raft-transactional-kv-store/multiraft"
	"github.com/SiddarthVuppunahalli/sharded-raft-transactional-kv-store/transactions"
)

// Exercise real Pebble, Raft and Node result delivery without requiring sockets.
func startEmbeddedParticipant(t *testing.T, dir string) (*Node, func()) {
	t.Helper()
	node, err := NewNode(Config{NodeID: 1, Peers: map[uint64]string{1: "127.0.0.1:1"}, DataDir: dir,
		Ranges: []multiraft.RangeDescriptor{{ID: 1, EndKey: "m"}}})
	if err != nil {
		t.Fatal(err)
	}
	ctx, cancel := context.WithCancel(context.Background())
	group := node.manager.Groups()[0]
	groupDone, applyDone := make(chan struct{}), make(chan struct{})
	go func() {
		defer close(groupDone)
		if err := group.Run(ctx); err != nil && !errors.Is(err, context.Canceled) {
			t.Error(err)
		}
	}()
	go func() { defer close(applyDone); node.applyLoop(ctx) }()
	var once sync.Once
	stop := func() {
		once.Do(func() {
			cancel()
			group.Stop()
			<-groupDone
			<-applyDone
			node.transport.Close()
			node.closeStorages()
		})
	}
	t.Cleanup(stop)
	deadline := time.Now().Add(5 * time.Second)
	for !group.IsLeader() {
		if time.Now().After(deadline) {
			t.Fatal("embedded participant did not elect a leader")
		}
		time.Sleep(10 * time.Millisecond)
	}
	return node, stop
}

type participantDecisionFunc func(context.Context, string) (transactions.Record, error)

func (f participantDecisionFunc) Get(ctx context.Context, id string) (transactions.Record, error) {
	return f(ctx, id)
}

func TestEmbeddedParticipantSnapshotResolutionAndRestart(t *testing.T) {
	dir := t.TempDir()
	node, stop := startEmbeddedParticipant(t, dir)
	ctx, cancel := context.WithTimeout(context.Background(), 10*time.Second)
	defer cancel()
	prepare := func(id string, start uint64, value string) {
		t.Helper()
		if err := node.Prepare(ctx, 1, transactions.Intent{ID: id, Start: start,
			Writes: []transactions.Write{{Key: "apple", Value: []byte(value)}}}); err != nil {
			t.Fatal(err)
		}
	}
	prepare("old", 1, "old")
	if err := node.Finish(ctx, 1, "old", "COMMITTED", 2); err != nil {
		t.Fatal(err)
	}
	oldRead, err := node.ReadSnapshot(ctx, 1, "apple", 8)
	if err != nil || string(oldRead.Value.Value) != "old" {
		t.Fatalf("%+v %v", oldRead, err)
	}
	prepare("new", 3, "new")
	blocked, err := node.ReadSnapshot(ctx, 1, "apple", 8)
	if !errors.Is(err, transactions.ErrUnresolved) || blocked.Value.Found || len(blocked.Blocking) != 1 || blocked.Blocking[0].ID != "new" {
		t.Fatalf("snapshot exposed unresolved write: %+v %v", blocked, err)
	}
	reader := transactions.SnapshotReader{Participant: node, Journal: participantDecisionFunc(func(_ context.Context, id string) (transactions.Record, error) {
		return transactions.Record{ID: id, Start: 3, Commit: 5, Status: "COMMITTED", Participants: []uint64{1}}, nil
	})}
	value, err := reader.Read(ctx, 1, "apple", 8)
	if err != nil || string(value.Value) != "new" {
		t.Fatalf("resolve commit: %+v %v", value, err)
	}
	if string(oldRead.Value.Value) != "old" || len(blocked.Blocking) != 1 {
		t.Fatal("later applies mutated a previously captured read result")
	}
	if _, err := node.ReadSnapshot(ctx, 1, "zebra", 8); err == nil {
		t.Fatal("read outside participant range accepted")
	}
	if _, err := node.ReadSnapshot(ctx, 99, "apple", 8); err == nil {
		t.Fatal("unknown participant range accepted")
	}
	if _, err := node.ReadSnapshot(ctx, 1, "apple", 0); err == nil {
		t.Fatal("read without snapshot accepted")
	}
	prefix := node.reqPrefix
	stop()
	restarted, _ := startEmbeddedParticipant(t, dir)
	if restarted.reqPrefix == prefix {
		t.Fatal("restart reused request correlation prefix")
	}
	read, err := restarted.ReadSnapshot(ctx, 1, "apple", 2)
	if err != nil || string(read.Value.Value) != "old" {
		t.Fatalf("historical read after restart: %+v %v", read, err)
	}
}

func TestEmbeddedSnapshotReadCancellationKeepsPreparedIntent(t *testing.T) {
	node, _ := startEmbeddedParticipant(t, t.TempDir())
	if err := node.Prepare(context.Background(), 1, transactions.Intent{ID: "pending", Start: 3,
		Writes: []transactions.Write{{Key: "apple", Value: []byte("pending")}}}); err != nil {
		t.Fatal(err)
	}
	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()
	reader := transactions.SnapshotReader{Participant: node, Journal: participantDecisionFunc(func(_ context.Context, id string) (transactions.Record, error) {
		cancel()
		return transactions.Record{ID: id, Start: 3, Status: "PENDING", Participants: []uint64{1}}, nil
	})}
	value, err := reader.Read(ctx, 1, "apple", 8)
	if !errors.Is(err, context.Canceled) || value.Found {
		t.Fatalf("unknown outcome exposed value: %+v %v", value, err)
	}
	state, _, err := node.storages[0].LoadTransactionState()
	if err != nil || state.Intents["pending"].ID != "pending" || len(state.Outcomes) != 0 {
		t.Fatalf("read cancellation altered decision: %+v %v", state, err)
	}
}
