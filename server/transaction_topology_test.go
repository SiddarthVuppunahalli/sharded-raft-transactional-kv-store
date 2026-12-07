package server

import (
	"context"
	"io"
	"net/http"
	"path/filepath"
	"strings"
	"testing"
	"time"

	"github.com/SiddarthVuppunahalli/sharded-raft-transactional-kv-store/api/kvpb"
	"github.com/SiddarthVuppunahalli/sharded-raft-transactional-kv-store/multiraft"
	"github.com/SiddarthVuppunahalli/sharded-raft-transactional-kv-store/transactions"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/status"
)

func TestPublicTopologyBindingsCoverAllTouchedRangesAndSurviveRetry(t *testing.T) {
	node, kv, _, fixture := startPublicTransactions(t, func(cfg *Config) { cfg.EnableTopologyFencing = true; cfg.EnableTransactionRecovery = true })
	ctx, cancel := context.WithTimeout(context.Background(), 10*time.Second)
	defer cancel()
	req := &kvpb.TxnRequest{TxnId: "bound-write", Ops: []*kvpb.TxnOp{txnPut("b-bound", "90"), txnPut("x-bound", "110")}}
	first, err := kv.Txn(ctx, req)
	if err != nil || first.Status != kvpb.TxnStatus_COMMITTED {
		t.Fatalf("bound transaction: %+v %v", first, err)
	}
	fixture.mu.Lock()
	r := fixture.records[req.TxnId]
	fixture.mu.Unlock()
	if len(r.ParticipantRanges) != 2 || len(r.Acknowledged) != 2 || r.OwnerToken == "" {
		t.Fatalf("missing bindings: %+v", r)
	}
	again, err := kv.Txn(ctx, req)
	if err != nil || again.GetCommitTimestamp().GetWallTime() != first.GetCommitTimestamp().GetWallTime() {
		t.Fatalf("bound retry: %+v %v", again, err)
	}
	for i, key := range []string{"b-bound", "x-bound"} {
		value, err := kv.Get(ctx, &kvpb.GetRequest{Key: []byte(key)})
		if err != nil || !value.Found || string(value.Value) != []string{"90", "110"}[i] {
			t.Fatalf("bound read: %+v %v", value, err)
		}
		b, err := node.localBinding(uint64(i + 1))
		if err != nil {
			t.Fatal(err)
		}
		if err := node.storages[i].CheckRangeIdentity(b); err != nil {
			t.Fatal(err)
		}
		changed := b
		changed.ReplicaIDs = []uint64{1, 2}
		if err := node.storages[i].CheckRangeIdentity(changed); err == nil {
			t.Fatal("range identity not durably bound")
		}
	}
}

func TestPublicTopologyMismatchRejectsBeforeBeginAndLatestRead(t *testing.T) {
	_, kv, _, fixture := startPublicTransactions(t, func(cfg *Config) {
		cfg.EnableTopologyFencing = true
		backend := cfg.MetadataHTTPClient.Transport
		cfg.MetadataHTTPClient = &http.Client{Transport: metadataFailoverTransport(func(req *http.Request) (*http.Response, error) {
			if req.URL.Path == "/be/api/metadata/lookup" {
				return &http.Response{StatusCode: 200, Header: http.Header{}, Body: io.NopCloser(strings.NewReader(`{"version":1,"range":{"id":1,"endKey":"z","replicaIds":[1],"leaderId":1}}`))}, nil
			}
			return backend.RoundTrip(req)
		})}
	})
	ctx, cancel := context.WithTimeout(context.Background(), 10*time.Second)
	defer cancel()
	if _, err := kv.Txn(ctx, &kvpb.TxnRequest{TxnId: "stale-map", Ops: []*kvpb.TxnOp{txnPut("b-key", "bad")}}); status.Code(err) != codes.Unavailable {
		t.Fatalf("wrong physical map accepted: %v", err)
	}
	if _, err := kv.Get(ctx, &kvpb.GetRequest{Key: []byte("b-key")}); status.Code(err) != codes.Unavailable {
		t.Fatalf("wrong snapshot routing accepted: %v", err)
	}
	fixture.mu.Lock()
	defer fixture.mu.Unlock()
	if len(fixture.records) != 0 {
		t.Fatal("mismatched map reached Begin")
	}
}

func TestParticipantRejectsUnboundOrMismatchedPrepare(t *testing.T) {
	node, _, participant, fixture := startPublicTransactions(t, func(cfg *Config) { cfg.EnableTopologyFencing = true })
	ctx, cancel := context.WithTimeout(context.Background(), 10*time.Second)
	defer cancel()
	r, err := node.txns.journal.Begin(ctx, "legacy-pending", []uint64{1}, strings.Repeat("a", 64))
	if err != nil {
		t.Fatal(err)
	}
	req := &kvpb.PrepareRequest{TxnId: []byte(r.ID), RangeId: 1, StartTimestamp: &kvpb.Timestamp{WallTime: r.Start}, Writes: []*kvpb.TxnOp{txnPut("b-key", "bad")}}
	if _, err := participant.Prepare(ctx, req); status.Code(err) != codes.FailedPrecondition {
		t.Fatalf("unbound prepare accepted: %v", err)
	}
	fixture.mu.Lock()
	r.ParticipantRanges = []transactions.RangeBinding{{ID: 1, EndKey: "g", ReplicaIDs: []uint64{1}}}
	fixture.records[r.ID] = r
	fixture.mu.Unlock()
	if _, err := participant.Prepare(ctx, req); status.Code(err) != codes.FailedPrecondition {
		t.Fatalf("mismatched prepare accepted: %v", err)
	}
	state, _, err := node.storages[0].LoadTransactionState()
	if err != nil || len(state.Intents) != 0 {
		t.Fatalf("rejected prepare left intents: %+v %v", state, err)
	}
}

func TestTransactionTopologyStartupRejectsChangedRangeIdentity(t *testing.T) {
	dir := t.TempDir()
	store, err := multiraft.OpenPebbleStorage(filepath.Join(dir, "range-1"))
	if err != nil {
		t.Fatal(err)
	}
	if err := store.BindRangeIdentity(transactions.RangeBinding{ID: 1, EndKey: "m", ReplicaIDs: []uint64{1}}); err != nil {
		t.Fatal(err)
	}
	if err := store.Close(); err != nil {
		t.Fatal(err)
	}
	_, err = NewNode(Config{NodeID: 1, Peers: map[uint64]string{1: "passthrough:///node1"}, DataDir: dir, EnableTransactions: true, MetadataURL: "https://metadata.test/be", Ranges: []multiraft.RangeDescriptor{{ID: 1, EndKey: "g"}}})
	if err == nil || !strings.Contains(err.Error(), "topology differs") {
		t.Fatalf("reopened bound data with changed boundaries: %v", err)
	}
}
