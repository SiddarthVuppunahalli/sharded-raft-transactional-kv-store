package multiraft

import (
	"encoding/json"
	"testing"

	"github.com/SiddarthVuppunahalli/sharded-raft-transactional-kv-store/transactions"
	"go.etcd.io/raft/v3/raftpb"
)

func TestMaintenanceReplayIncludesCommittedSuffixOnlyWithoutChangingCheckpoint(t *testing.T) {
	dir := t.TempDir()
	s, err := OpenPebbleStorage(dir)
	if err != nil {
		t.Fatal(err)
	}
	in := transactions.Intent{ID: "first", Start: 1, Writes: []transactions.Write{{Key: "apple", Value: []byte("red")}}}
	commands := []Command{{Op: "txn", Transaction: &TransactionCommand{Intent: &in}},
		{Op: "txn", Transaction: &TransactionCommand{ID: in.ID, Status: "COMMITTED", Timestamp: 2}},
		{Op: "txn", Transaction: &TransactionCommand{Intent: &transactions.Intent{ID: "uncommitted", Start: 3, Writes: []transactions.Write{{Key: "apple", Value: []byte("wrong")}}}}}}
	var entries []raftpb.Entry
	for i, c := range commands {
		b, _ := json.Marshal(c)
		entries = append(entries, raftpb.Entry{Index: uint64(i + 1), Term: 1, Data: b})
	}
	if err := s.Append(entries); err != nil {
		t.Fatal(err)
	}
	if err := s.SetHardState(raftpb.HardState{Term: 1, Commit: 2}); err != nil {
		t.Fatal(err)
	}
	if result, err := s.ApplyTransaction(1, *commands[0].Transaction); result != nil || err != nil {
		t.Fatalf("%v %v", result, err)
	}
	if err := s.Close(); err != nil {
		t.Fatal(err)
	}
	s, err = OpenReadOnlyPebbleStorage(dir)
	if err != nil {
		t.Fatal(err)
	}
	defer s.Close()
	state, index, err := s.LoadCommittedMaintenanceState()
	if err != nil || index != 2 {
		t.Fatalf("%d %v", index, err)
	}
	v, err := state.Read("apple", 10)
	if err != nil || string(v.Value) != "red" || len(state.Intents) != 0 {
		t.Fatalf("%+v %v", state, err)
	}
	original, checkpoint, err := s.LoadTransactionState()
	if err != nil || checkpoint != 1 || len(original.Intents) != 1 {
		t.Fatalf("source modified: %d %+v %v", checkpoint, original, err)
	}
}

func TestMaintenanceLayoutValidation(t *testing.T) {
	valid := `[{"id":3,"startKey":"","endKey":"g","replicaIds":[1,2,3]},{"id":4,"startKey":"g","endKey":"","replicaIds":[2,3,4]}]`
	ranges, members, err := ParseLayout(valid)
	if err != nil || len(ranges) != 2 || members[4][2] != 4 {
		t.Fatalf("%+v %v", ranges, err)
	}
	for _, data := range []string{`[]`, `[{"id":1,"startKey":"a","endKey":"","replicaIds":[1]}]`,
		`[{"id":1,"startKey":"","endKey":"","replicaIds":[1,1]}]`,
		`[{"id":1,"startKey":"","endKey":"g","replicaIds":[1]},{"id":2,"startKey":"h","endKey":"","replicaIds":[1]}]`,
		valid + ` {`, valid + ` {}`, `[{"id":1,"startKey":"","endKey":"","replicaIds":[1],"extra":true}]`} {
		if _, _, err := ParseLayout(data); err == nil {
			t.Fatalf("accepted invalid layout %s", data)
		}
	}
}
