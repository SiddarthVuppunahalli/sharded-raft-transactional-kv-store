package server

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"net"
	"net/http"
	"net/http/httptest"
	"path/filepath"
	"sort"
	"strings"
	"sync"
	"testing"
	"time"

	"github.com/SiddarthVuppunahalli/sharded-raft-transactional-kv-store/api/kvpb"
	"github.com/SiddarthVuppunahalli/sharded-raft-transactional-kv-store/multiraft"
	"github.com/SiddarthVuppunahalli/sharded-raft-transactional-kv-store/transactions"
	"google.golang.org/grpc"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/credentials/insecure"
	"google.golang.org/grpc/status"
	"google.golang.org/grpc/test/bufconn"
	"google.golang.org/protobuf/proto"
)

// Protocol fixture: production HTTP clients exercise the frozen wire contract;
// real Raft/Pebble participants are reached through real in-memory gRPC calls.
type transactionMetadataFixture struct {
	mu                    sync.Mutex
	clock                 uint64
	leaseTick             uint64
	records               map[string]transactions.Record
	loseDecision, failAck bool
	failDecisionBefore    bool
	blockCommitID         string
	onBlockedCommit       func()
	replicaSets           map[uint64][]uint64 // optional static-placement fixture override
}

func (f *transactionMetadataFixture) RoundTrip(req *http.Request) (*http.Response, error) {
	f.mu.Lock()
	defer f.mu.Unlock()
	reply := func(code int, value any) (*http.Response, error) {
		data, _ := json.Marshal(value)
		return &http.Response{StatusCode: code, Header: http.Header{}, Body: io.NopCloser(strings.NewReader(string(data)))}, nil
	}
	if !strings.HasPrefix(req.URL.Path, "/be/") {
		return reply(404, map[string]string{"error": "wrong base path"})
	}
	path := strings.TrimPrefix(req.URL.Path, "/be")
	if path == "/internal/timestamps/next" {
		f.clock++
		return reply(200, map[string]uint64{"timestamp": f.clock})
	}
	if path == "/api/metadata/lookup" {
		id := uint64(1)
		start, end := "", "m"
		if req.URL.Query().Get("key") >= "m" {
			id, start, end = 2, "m", ""
		}
		return reply(200, transactions.Route{Version: 1, Range: transactions.MetadataRange{ID: id, StartKey: start, EndKey: end, ReplicaIDs: []uint64{1}, LeaderID: 1}})
	}
	var body struct {
		ID                string                      `json:"txnId"`
		Hash              string                      `json:"requestHash"`
		Participants      []uint64                    `json:"participants"`
		Status            string                      `json:"status"`
		RangeID           uint64                      `json:"rangeId"`
		OwnerToken        string                      `json:"ownerToken"`
		ParticipantRanges []transactions.RangeBinding `json:"participantRanges"`
	}
	if req.Body != nil {
		if err := json.NewDecoder(req.Body).Decode(&body); err != nil {
			return reply(400, map[string]string{"error": err.Error()})
		}
	}
	if path == "/internal/transactions/status" {
		r, ok := f.records[req.URL.Query().Get("txnId")]
		if !ok {
			return reply(404, map[string]string{"error": "unknown transaction"})
		}
		return reply(200, r)
	}
	if path == "/internal/transactions" {
		records := []transactions.Record{}
		for _, r := range f.records {
			if r.Status == "PENDING" || len(r.Acknowledged) != len(r.Participants) {
				records = append(records, r)
			}
		}
		return reply(200, map[string]any{"transactions": records})
	}
	r, exists := f.records[body.ID]
	switch path {
	case "/internal/transactions/begin":
		if exists {
			if r.Hash != body.Hash || fmt.Sprint(r.Participants) != fmt.Sprint(body.Participants) {
				return reply(400, map[string]string{"error": "immutable request"})
			}
			if len(r.ParticipantRanges) > 0 && len(body.ParticipantRanges) > 0 && !transactions.SameRangeBindings(r.ParticipantRanges, body.ParticipantRanges) {
				return reply(400, map[string]string{"error": "immutable topology"})
			}
		} else {
			if len(body.ParticipantRanges) > 0 {
				expected := []transactions.RangeBinding{}
				for _, id := range body.Participants {
					b := transactions.RangeBinding{ID: id, ReplicaIDs: []uint64{1}}
					if members, ok := f.replicaSets[id]; ok {
						b.ReplicaIDs = members
					}
					if id == 1 {
						b.EndKey = "m"
					} else if id == 2 {
						b.StartKey = "m"
					} else {
						return reply(409, map[string]string{"error": "unknown range"})
					}
					expected = append(expected, b)
				}
				if !transactions.SameRangeBindings(expected, body.ParticipantRanges) {
					return reply(409, map[string]string{"error": "stale topology"})
				}
			}
			f.clock++
			r = transactions.Record{ID: body.ID, Hash: body.Hash, Participants: body.Participants, Start: f.clock, Status: "PENDING", Acknowledged: []uint64{}}
			r.ParticipantRanges = body.ParticipantRanges
			if body.OwnerToken != "" {
				r.OwnerToken, r.LeaseExpires = body.OwnerToken, f.leaseTick+30
			}
		}
	case "/internal/transactions/renew":
		if !exists || r.OwnerToken == "" || body.OwnerToken != r.OwnerToken {
			return reply(400, map[string]string{"error": "owner fenced"})
		}
		if r.Status == "PENDING" {
			r.LeaseExpires = f.leaseTick + 30
		}
	case "/internal/transactions/decide":
		if f.failDecisionBefore {
			f.failDecisionBefore = false
			return reply(503, map[string]string{"error": "decision not yet durable"})
		}
		if !exists {
			return reply(400, map[string]string{"error": "begin required"})
		}
		if r.Status != "PENDING" && r.Status != body.Status {
			return reply(400, map[string]string{"error": "immutable decision"})
		}
		if r.Status == "PENDING" {
			if r.OwnerToken != "" && r.OwnerToken != body.OwnerToken {
				return reply(400, map[string]string{"error": "owner fenced"})
			}
			r.Status = body.Status
			if r.Status == "COMMITTED" {
				f.clock++
				r.Commit = f.clock
			}
		}
		f.records[r.ID] = r
		if f.loseDecision {
			f.loseDecision = false
			return nil, errors.New("lost response after durable decision")
		}
	case "/internal/transactions/ack":
		if f.failAck && body.RangeID == 2 {
			f.failAck = false
			return reply(503, map[string]string{"error": "ack unavailable"})
		}
		if !exists || r.Status == "PENDING" {
			return reply(400, map[string]string{"error": "terminal decision required"})
		}
		found := false
		for _, id := range r.Acknowledged {
			found = found || id == body.RangeID
		}
		if !found {
			r.Acknowledged = append(r.Acknowledged, body.RangeID)
			sort.Slice(r.Acknowledged, func(i, j int) bool { return r.Acknowledged[i] < r.Acknowledged[j] })
		}
	default:
		return reply(404, map[string]string{"error": "endpoint not found"})
	}
	f.records[r.ID] = r
	return reply(200, r)
}

func (f *transactionMetadataFixture) advanceLeaseTicks(n uint64) {
	f.mu.Lock()
	defer f.mu.Unlock()
	f.leaseTick += n
	for id, r := range f.records {
		if r.Status == "PENDING" && r.OwnerToken != "" && r.LeaseExpires <= f.leaseTick {
			r.Status = "ABORTED"
			f.records[id] = r
		}
	}
}

func startPublicTransactions(t *testing.T, options ...func(*Config)) (*Node, kvpb.KVClient, kvpb.TxnParticipantClient, *transactionMetadataFixture) {
	t.Helper()
	dir := t.TempDir()
	fixture := &transactionMetadataFixture{records: map[string]transactions.Record{}}
	cfg := Config{NodeID: 1, Peers: map[uint64]string{1: "passthrough:///node1"}, DataDir: dir, EnableTransactions: true, MetadataURL: "https://metadata.test/be", MetadataHTTPClient: &http.Client{Transport: fixture}, Ranges: []multiraft.RangeDescriptor{{ID: 1, EndKey: "m"}, {ID: 2, StartKey: "m"}}}
	for _, option := range options {
		option(&cfg)
	}
	node, err := NewNode(cfg)
	if err != nil {
		t.Fatal(err)
	}
	listener := bufconn.Listen(1 << 20)
	dialer := grpc.WithContextDialer(func(ctx context.Context, _ string) (net.Conn, error) { return listener.DialContext(ctx) })
	node.txns.remote.DialOptions = []grpc.DialOption{dialer}
	server := grpc.NewServer(grpc.UnaryInterceptor(func(ctx context.Context, req any, info *grpc.UnaryServerInfo, handler grpc.UnaryHandler) (any, error) {
		if commit, ok := req.(*kvpb.CommitRequest); ok && commit.RangeId == 2 {
			fixture.mu.Lock()
			blocked := fixture.blockCommitID != "" && fixture.blockCommitID == string(commit.TxnId)
			callback := fixture.onBlockedCommit
			fixture.mu.Unlock()
			if blocked {
				if callback != nil {
					callback()
				}
				return nil, status.Error(codes.Unavailable, "phase-two delivery partition")
			}
		}
		return handler(ctx, req)
	}))
	kvpb.RegisterKVServer(server, &kvService{n: node})
	kvpb.RegisterTxnParticipantServer(server, node.cfg.Participant)
	serveDone := make(chan struct{})
	go func() { defer close(serveDone); _ = server.Serve(listener) }()
	conn, err := grpc.NewClient("passthrough:///node1", dialer, grpc.WithTransportCredentials(insecure.NewCredentials()))
	if err != nil {
		t.Fatal(err)
	}
	ctx, cancel := context.WithCancel(context.Background())
	var wg sync.WaitGroup
	wg.Add(1)
	go func() { defer wg.Done(); node.applyLoop(ctx) }()
	for _, group := range node.manager.Groups() {
		group := group
		wg.Add(1)
		go func() {
			defer wg.Done()
			if err := group.Run(ctx); err != nil && !errors.Is(err, context.Canceled) {
				t.Error(err)
			}
		}()
	}
	t.Cleanup(func() {
		cancel()
		server.Stop()
		_ = conn.Close()
		node.txns.remote.Close()
		node.manager.Stop()
		wg.Wait()
		_ = listener.Close()
		<-serveDone
		node.closeStorages()
	})
	deadline := time.Now().Add(5 * time.Second)
	for {
		ready := true
		for _, group := range node.manager.Groups() {
			ready = ready && group.IsLeader()
		}
		if ready {
			break
		}
		if time.Now().After(deadline) {
			t.Fatal("transaction ranges did not elect leaders")
		}
		time.Sleep(10 * time.Millisecond)
	}
	return node, kvpb.NewKVClient(conn), kvpb.NewTxnParticipantClient(conn), fixture
}

func txnPut(key, value string) *kvpb.TxnOp {
	return &kvpb.TxnOp{Type: kvpb.TxnOp_PUT, Key: []byte(key), Value: []byte(value)}
}
func txnGet(key string) *kvpb.TxnOp { return &kvpb.TxnOp{Type: kvpb.TxnOp_GET, Key: []byte(key)} }

func TestPublicTransactionsCrossRangeRetryRecoveryAndConflict(t *testing.T) {
	node, kv, _, fixture := startPublicTransactions(t)
	ctx, cancel := context.WithTimeout(context.Background(), 15*time.Second)
	defer cancel()
	init, err := kv.Txn(ctx, &kvpb.TxnRequest{TxnId: "seed", Ops: []*kvpb.TxnOp{txnPut("b-account", "100"), txnPut("x-account", "100")}})
	if err != nil || init.Status != kvpb.TxnStatus_COMMITTED {
		t.Fatalf("seed: %+v %v", init, err)
	}
	request := &kvpb.TxnRequest{TxnId: "transfer", Ops: []*kvpb.TxnOp{txnGet("b-account"), txnGet("x-account"), txnPut("b-account", "90"), txnPut("x-account", "110")}, Compares: []*kvpb.TxnCompare{{Key: []byte("b-account"), ExpectFound: true, ExpectedValue: []byte("100")}, {Key: []byte("x-account"), ExpectFound: true, ExpectedValue: []byte("100")}}}
	fixture.mu.Lock()
	fixture.loseDecision = true
	fixture.failAck = true
	fixture.mu.Unlock()
	if _, err := kv.Txn(ctx, request); status.Code(err) != codes.Unavailable {
		t.Fatalf("uncertain delivery should be retryable: %v", err)
	}
	// Terminal decision survives the lost reply and incomplete acknowledgment.
	if err := node.txns.coordinator().Recover(ctx); err != nil {
		t.Fatal(err)
	}
	retried, err := kv.Txn(ctx, request)
	if err != nil || retried.Status != kvpb.TxnStatus_COMMITTED || len(retried.Results) != 2 || string(retried.Results[0].Value) != "100" || string(retried.Results[1].Value) != "100" {
		t.Fatalf("retry did not retain original snapshot/outcome: %+v %v", retried, err)
	}
	again, err := kv.Txn(ctx, request)
	if err != nil || !proto.Equal(retried, again) {
		t.Fatalf("idempotent response changed: %+v %v", again, err)
	}
	changed := proto.Clone(request).(*kvpb.TxnRequest)
	changed.Ops[2].Value = []byte("0")
	if _, err := kv.Txn(ctx, changed); status.Code(err) != codes.FailedPrecondition {
		t.Fatalf("changed request accepted for same ID: %v", err)
	}
	for i, key := range []string{"b-account", "x-account"} {
		read, err := kv.Get(ctx, &kvpb.GetRequest{Key: []byte(key)})
		want := []string{"90", "110"}[i]
		if err != nil || !read.Found || string(read.Value) != want {
			t.Fatalf("partial or repeated transfer: %+v %v", read, err)
		}
		state, _, err := node.storages[i].LoadTransactionState()
		if err != nil || len(state.Versions[key]) != 2 || len(state.Intents) != 0 {
			t.Fatalf("retry duplicated writes or left locks: %+v %v", state, err)
		}
	}
	aborted, err := kv.Txn(ctx, &kvpb.TxnRequest{TxnId: "bad-guard", Ops: []*kvpb.TxnOp{txnPut("x-account", "0")}, Compares: []*kvpb.TxnCompare{{Key: []byte("b-account"), ExpectFound: true, ExpectedValue: []byte("999")}}})
	if err != nil || aborted.Status != kvpb.TxnStatus_ABORTED {
		t.Fatalf("guard conflict: %+v %v", aborted, err)
	}
	for i := 0; i < 2; i++ {
		audit, err := kv.Txn(ctx, &kvpb.TxnRequest{TxnId: fmt.Sprintf("audit-%d", i), Ops: []*kvpb.TxnOp{txnGet("b-account"), txnGet("x-account")}})
		if err != nil || audit.Status != kvpb.TxnStatus_COMMITTED || string(audit.Results[0].Value) != "90" || string(audit.Results[1].Value) != "110" {
			t.Fatalf("read-only transaction: %+v %v", audit, err)
		}
	}
	fixture.mu.Lock()
	record := fixture.records["transfer"]
	fixture.mu.Unlock()
	if record.Status != "COMMITTED" || len(record.Acknowledged) != 2 {
		t.Fatal("recovery did not finish journal delivery", record)
	}
}

func TestPublicSingleKeyAndHTTPUseMVCC(t *testing.T) {
	node, kv, _, _ := startPublicTransactions(t)
	ctx, cancel := context.WithTimeout(context.Background(), 10*time.Second)
	defer cancel()
	if _, err := kv.Put(ctx, &kvpb.PutRequest{Key: []byte("apple"), Value: []byte("old"), RequestId: "put-old"}); err != nil {
		t.Fatal(err)
	}
	oldSnapshot, err := node.txns.metadata.NextTimestamp(ctx)
	if err != nil {
		t.Fatal(err)
	}
	if _, err := kv.Put(ctx, &kvpb.PutRequest{Key: []byte("apple"), Value: []byte("new"), RequestId: "put-new"}); err != nil {
		t.Fatal(err)
	}
	read, err := kv.Get(ctx, &kvpb.GetRequest{Key: []byte("apple"), ReadTimestamp: &kvpb.Timestamp{WallTime: oldSnapshot}})
	if err != nil || string(read.Value) != "old" {
		t.Fatalf("ordinary PUT broke historical snapshot: %+v %v", read, err)
	}
	for _, operation := range []string{"put", "get"} {
		body := fmt.Sprintf(`{"operation":%q,"rangeId":1,"key":"apple","value":"http","requestId":"http-put"}`, operation)
		writer := httptest.NewRecorder()
		node.HTTPHandler().ServeHTTP(writer, httptest.NewRequest(http.MethodPost, "/_range/execute", strings.NewReader(body)))
		if writer.Code != 200 {
			t.Fatalf("HTTP %s: %d %s", operation, writer.Code, writer.Body.String())
		}
	}
	read, err = kv.Get(ctx, &kvpb.GetRequest{Key: []byte("apple")})
	if err != nil || string(read.Value) != "http" {
		t.Fatalf("HTTP write bypassed MVCC: %+v %v", read, err)
	}
	if _, err := kv.Delete(ctx, &kvpb.DeleteRequest{Key: []byte("apple"), RequestId: "delete"}); err != nil {
		t.Fatal(err)
	}
	read, err = kv.Get(ctx, &kvpb.GetRequest{Key: []byte("apple")})
	if err != nil || read.Found {
		t.Fatalf("delete not visible: %+v %v", read, err)
	}
	read, err = kv.Get(ctx, &kvpb.GetRequest{Key: []byte("apple"), ReadTimestamp: &kvpb.Timestamp{WallTime: oldSnapshot}})
	if err != nil || string(read.Value) != "old" {
		t.Fatalf("delete destroyed snapshot: %+v %v", read, err)
	}
	keys, _, err := node.storages[0].KVStats()
	if err != nil || keys != 0 {
		t.Fatalf("MVCC stats include tombstone: %d %v", keys, err)
	}
}

func TestParticipantRPCRequiresJournalDecision(t *testing.T) {
	node, kv, participant, _ := startPublicTransactions(t)
	ctx, cancel := context.WithTimeout(context.Background(), 10*time.Second)
	defer cancel()
	record, err := node.txns.journal.Begin(ctx, "undecided", []uint64{1}, strings.Repeat("a", 64))
	if err != nil {
		t.Fatal(err)
	}
	if _, err := participant.Commit(ctx, &kvpb.CommitRequest{TxnId: []byte(record.ID), RangeId: 1, CommitTimestamp: &kvpb.Timestamp{WallTime: record.Start + 1}}); status.Code(err) != codes.FailedPrecondition {
		t.Fatalf("fabricated commit accepted: %v", err)
	}
	if _, err := participant.Abort(ctx, &kvpb.AbortRequest{TxnId: []byte(record.ID), RangeId: 1}); status.Code(err) != codes.FailedPrecondition {
		t.Fatalf("timeout abort accepted: %v", err)
	}
	if _, err := participant.Prepare(ctx, &kvpb.PrepareRequest{TxnId: []byte(record.ID), RangeId: 2, StartTimestamp: &kvpb.Timestamp{WallTime: record.Start}}); status.Code(err) != codes.FailedPrecondition {
		t.Fatalf("unregistered range prepared: %v", err)
	}
	if _, err := kv.Txn(ctx, &kvpb.TxnRequest{Ops: []*kvpb.TxnOp{txnPut("apple", "x")}}); status.Code(err) != codes.InvalidArgument {
		t.Fatalf("transaction without stable ID accepted: %v", err)
	}
}

func TestTransactionModeRejectsLegacyValuesWithoutDeleting(t *testing.T) {
	dir := t.TempDir()
	path := filepath.Join(dir, "range-1")
	store, err := multiraft.OpenPebbleStorage(path)
	if err != nil {
		t.Fatal(err)
	}
	if err := store.Apply(multiraft.Command{Op: "put", Key: "apple", Value: []byte("preserve")}); err != nil {
		t.Fatal(err)
	}
	if err := store.Close(); err != nil {
		t.Fatal(err)
	}
	if _, err := NewNode(Config{NodeID: 1, Peers: map[uint64]string{1: "unused:1"}, DataDir: dir, EnableTransactions: true, MetadataURL: "https://metadata.test/be", Ranges: []multiraft.RangeDescriptor{{ID: 1}}}); err == nil {
		t.Fatal("legacy state silently reinterpreted as MVCC")
	}
	store, err = multiraft.OpenPebbleStorage(path)
	if err != nil {
		t.Fatal(err)
	}
	defer store.Close()
	value, found, err := store.Get("apple")
	if err != nil || !found || string(value) != "preserve" {
		t.Fatal("legacy data was altered")
	}
}
