package maintenance

import (
	"context"
	"crypto/sha256"
	"encoding/json"
	"errors"
	"fmt"
	"io/fs"
	"os"
	"path/filepath"
	"reflect"
	"runtime"
	"testing"

	"github.com/SiddarthVuppunahalli/sharded-raft-transactional-kv-store/api/kvpb"
	"github.com/SiddarthVuppunahalli/sharded-raft-transactional-kv-store/multiraft"
	"github.com/SiddarthVuppunahalli/sharded-raft-transactional-kv-store/transactions"
	"github.com/cockroachdb/pebble"
	"github.com/cockroachdb/pebble/vfs"
	"go.etcd.io/raft/v3/raftpb"
)

func TestExportDoesNotAcquireOrWriteSourceLock(t *testing.T) {
	root := t.TempDir()
	sourceReplica(t, root, []byte("preserved"), true)
	// No DB process is running. Make the source LOCK unavailable to Pebble:
	// direct ReadOnly opens also require this lock, including on read-only mounts.
	if runtime.GOOS == "windows" {
		path := filepath.Join(root, "range-1", "LOCK")
		if err := os.Chmod(path, 0444); err != nil {
			t.Fatal(err)
		}
		defer os.Chmod(path, 0644)
	} else {
		lock, err := pebble.LockDirectory(filepath.Join(root, "range-1"), vfs.Default)
		if err != nil {
			t.Fatal(err)
		}
		defer lock.Close()
	}
	hashes := func() map[string][32]byte {
		out := map[string][32]byte{}
		err := filepath.WalkDir(root, func(path string, entry fs.DirEntry, err error) error {
			if err != nil || entry.IsDir() {
				return err
			}
			data, err := os.ReadFile(path)
			if err == nil {
				out[path] = sha256.Sum256(data)
			}
			return err
		})
		if err != nil {
			t.Fatal(err)
		}
		return out
	}
	before := hashes()
	snapshot, err := Export([]transactions.RangeBinding{{ID: 1, ReplicaIDs: []uint64{1}}}, map[uint64]string{1: root})
	if err != nil || len(snapshot.Entries) != 1 || string(snapshot.Entries[0].Value) != "preserved" {
		t.Fatalf("export with unavailable source lock: %+v %v", snapshot, err)
	}
	if !reflect.DeepEqual(before, hashes()) {
		t.Fatal("export changed source files")
	}
}

func sourceReplica(t *testing.T, root string, value []byte, finish bool, replicas ...uint64) {
	t.Helper()
	s, err := multiraft.OpenPebbleStorage(filepath.Join(root, "range-1"))
	if err != nil {
		t.Fatal(err)
	}
	defer s.Close()
	if len(replicas) == 0 {
		replicas = []uint64{1}
	}
	if err := s.SetConfState(raftpb.ConfState{Voters: replicas}); err != nil {
		t.Fatal(err)
	}
	if err := s.BindRangeIdentity(transactions.RangeBinding{ID: 1, ReplicaIDs: replicas}); err != nil {
		t.Fatal(err)
	}
	in := transactions.Intent{ID: "seed", Start: 1, Writes: []transactions.Write{{Key: "apple", Value: value}, {Key: "deleted", Delete: true}}}
	commands := []multiraft.TransactionCommand{{Intent: &in}, {ID: in.ID, Status: "COMMITTED", Timestamp: 2}}
	if !finish {
		commands = commands[:1]
	}
	var entries []raftpb.Entry
	for i, c := range commands {
		b, _ := json.Marshal(multiraft.Command{Op: "txn", Transaction: &c})
		entries = append(entries, raftpb.Entry{Index: uint64(i + 1), Term: 1, Data: b})
	}
	if err := s.Append(entries); err != nil {
		t.Fatal(err)
	}
	if err := s.SetHardState(raftpb.HardState{Term: 1, Commit: uint64(len(entries))}); err != nil {
		t.Fatal(err)
	}
	for i, c := range commands {
		result, err := s.ApplyTransaction(uint64(i+1), c)
		if result != nil || err != nil {
			t.Fatalf("%v %v", result, err)
		}
	}
}

func TestExportRejectsPendingAndReplicaDisagreementAndRetainsBinaryValues(t *testing.T) {
	first, second := t.TempDir(), t.TempDir()
	sourceReplica(t, first, []byte{0, 255, 1}, true)
	layout := []transactions.RangeBinding{{ID: 1, ReplicaIDs: []uint64{1}}}
	snapshot, err := Export(layout, map[uint64]string{1: first})
	if err != nil {
		t.Fatal(err)
	}
	if len(snapshot.Entries) != 1 || string(snapshot.Entries[0].Value) != string([]byte{0, 255, 1}) {
		t.Fatalf("%+v", snapshot)
	}
	if err := snapshot.Validate(); err != nil {
		t.Fatal(err)
	}
	snapshot.Entries[0].Value[0] = 1
	if snapshot.Validate() == nil {
		t.Fatal("corruption accepted")
	}
	firstTwo := t.TempDir()
	sourceReplica(t, firstTwo, []byte{0, 255, 1}, true, 1, 2)
	sourceReplica(t, second, []byte("different"), true, 1, 2)
	layout[0].ReplicaIDs = []uint64{1, 2}
	if _, err := Export(layout, map[uint64]string{1: firstTwo, 2: second}); err == nil {
		t.Fatal("disagreement accepted")
	}
	pending := t.TempDir()
	sourceReplica(t, pending, []byte("pending"), false)
	layout[0].ReplicaIDs = []uint64{1}
	if _, err := Export(layout, map[uint64]string{1: pending}); err == nil {
		t.Fatal("prepared intent discarded")
	}
	// A lagging replica may still retain an intent whose finish is committed on
	// another source replica. Export the greatest committed prefix, not the first.
	pendingTwo := t.TempDir()
	sourceReplica(t, pendingTwo, []byte("pending"), false, 1, 2)
	layout[0].ReplicaIDs = []uint64{1, 2}
	advanced, err := Export(layout, map[uint64]string{1: pendingTwo, 2: firstTwo})
	if err != nil || len(advanced.Entries) != 1 || string(advanced.Entries[0].Value) != string([]byte{0, 255, 1}) {
		t.Fatalf("lagging replica chosen: %+v %v", advanced, err)
	}
}

type memoryDestination struct {
	values  map[string][]byte
	replies map[string]*kvpb.TxnResponse
	lose    bool
}

func (m *memoryDestination) Txn(_ context.Context, r *kvpb.TxnRequest) (*kvpb.TxnResponse, error) {
	if old := m.replies[r.TxnId]; r.TxnId != "" && old != nil {
		return old, nil
	}
	out := &kvpb.TxnResponse{Status: kvpb.TxnStatus_COMMITTED, CommitTimestamp: &kvpb.Timestamp{WallTime: 10}}
	for _, c := range r.Compares {
		v, ok := m.values[string(c.Key)]
		if ok != c.ExpectFound || (ok && string(v) != string(c.ExpectedValue)) {
			out.Status = kvpb.TxnStatus_ABORTED
			return out, nil
		}
	}
	for _, op := range r.Ops {
		if op.Type == kvpb.TxnOp_GET {
			v, ok := m.values[string(op.Key)]
			out.Results = append(out.Results, &kvpb.TxnOpResult{Found: ok, Value: v})
		}
	}
	for _, op := range r.Ops {
		switch op.Type {
		case kvpb.TxnOp_PUT:
			m.values[string(op.Key)] = append([]byte(nil), op.Value...)
		case kvpb.TxnOp_DELETE:
			delete(m.values, string(op.Key))
		}
	}
	if r.TxnId != "" {
		m.replies[r.TxnId] = out
	}
	if m.lose {
		m.lose = false
		return nil, errors.New("lost committed reply")
	}
	return out, nil
}

func TestImportResumesIdenticalBatchesAndRejectsExistingData(t *testing.T) {
	dir := t.TempDir()
	sourceReplica(t, dir, []byte("red"), true)
	s, err := Export([]transactions.RangeBinding{{ID: 1, ReplicaIDs: []uint64{1}}}, map[uint64]string{1: dir})
	if err != nil {
		t.Fatal(err)
	}
	for i := 0; i < 260; i++ {
		s.Entries = append(s.Entries, Entry{Key: fmt.Sprintf("z-%03d", i), Value: []byte{byte(i)}})
	}
	s.SHA256, _ = s.checksum()
	m := &memoryDestination{values: map[string][]byte{}, replies: map[string]*kvpb.TxnResponse{}, lose: true}
	if Import(context.Background(), m, s) == nil {
		t.Fatal("lost response not propagated")
	}
	if err := Import(context.Background(), m, s); err != nil {
		t.Fatal(err)
	}
	if len(m.values) != len(s.Entries) {
		t.Fatal("incomplete import")
	}
	other := &memoryDestination{values: map[string][]byte{"apple": []byte("existing")}, replies: map[string]*kvpb.TxnResponse{}}
	if Import(context.Background(), other, s) == nil || string(other.values["apple"]) != "existing" {
		t.Fatal("existing data overwritten")
	}
}

func TestCrossRangeProbeCleansTemporaryValues(t *testing.T) {
	m := &memoryDestination{values: map[string][]byte{}, replies: map[string]*kvpb.TxnResponse{}}
	result, err := Probe(context.Background(), m, []transactions.RangeBinding{{ID: 3, EndKey: "g", ReplicaIDs: []uint64{1}}, {ID: 4, StartKey: "g", ReplicaIDs: []uint64{2}}})
	if err != nil || result["total"] != 200 || len(m.values) != 0 {
		t.Fatalf("%+v %v", result, err)
	}
}
