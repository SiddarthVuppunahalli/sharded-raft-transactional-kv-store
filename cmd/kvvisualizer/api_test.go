package main

import (
	"bytes"
	"context"
	"encoding/json"
	"errors"
	"net/http"
	"net/http/httptest"
	"testing"

	"github.com/SiddarthVuppunahalli/sharded-raft-transactional-kv-store/api/kvpb"
	"github.com/SiddarthVuppunahalli/sharded-raft-transactional-kv-store/transactions"
	"google.golang.org/protobuf/proto"
)

type fakeDemoKV struct {
	calls    []*kvpb.TxnRequest
	response *kvpb.TxnResponse
	err      error
}

func (f *fakeDemoKV) Txn(_ context.Context, req *kvpb.TxnRequest) (*kvpb.TxnResponse, error) {
	f.calls = append(f.calls, proto.Clone(req).(*kvpb.TxnRequest))
	return f.response, f.err
}
func (f *fakeDemoKV) Status(context.Context, string) (*kvpb.StatusResponse, error) {
	return nil, errors.New("node offline")
}

type fakeDemoMetadata struct{}

func (fakeDemoMetadata) Lookup(context.Context, string) (transactions.Route, error) {
	return transactions.Route{}, errors.New("metadata offline")
}
func (fakeDemoMetadata) Get(context.Context, string) (transactions.Record, error) {
	return transactions.Record{}, errors.New("journal unavailable")
}

func demoFixture(kv *fakeDemoKV) *demoServer {
	return &demoServer{kv: kv, journal: fakeDemoMetadata{}, metadata: fakeDemoMetadata{}, addrs: []string{"node1", "node2", "node3"}}
}
func requestHTTP(t *testing.T, s *demoServer, method, path, body string) *httptest.ResponseRecorder {
	t.Helper()
	req := httptest.NewRequest(method, path, bytes.NewBufferString(body))
	req.Header.Set("Content-Type", "application/json")
	w := httptest.NewRecorder()
	s.handler().ServeHTTP(w, req)
	return w
}
func snapshotReply(a, b string, found bool) *kvpb.TxnResponse {
	return &kvpb.TxnResponse{Status: kvpb.TxnStatus_COMMITTED, Results: []*kvpb.TxnOpResult{{Key: []byte(accountKeys[0]), Found: found, Value: []byte(a)}, {Key: []byte(accountKeys[1]), Found: found, Value: []byte(b)}}}
}

func TestDemoSnapshotIsOneTransactionAndOutagesAreNotMissingAccounts(t *testing.T) {
	kv := &fakeDemoKV{response: snapshotReply("90", "110", true)}
	s := demoFixture(kv)
	w := requestHTTP(t, s, "GET", "/api/state", "")
	var result struct {
		Total                    int64
		Initialized, InvariantOK bool
	}
	if err := json.Unmarshal(w.Body.Bytes(), &result); err != nil || w.Code != 200 || result.Total != 200 || !result.Initialized || !result.InvariantOK {
		t.Fatalf("snapshot: %d %s %v", w.Code, w.Body, err)
	}
	if len(kv.calls) != 1 || len(kv.calls[0].Ops) != 2 || kv.calls[0].Ops[0].Type != kvpb.TxnOp_GET || kv.calls[0].Ops[1].Type != kvpb.TxnOp_GET {
		t.Fatalf("balances were not read in one snapshot: %+v", kv.calls)
	}
	kv.err = errors.New("quorum unavailable")
	w = requestHTTP(t, s, "GET", "/api/state", "")
	if w.Code != 503 || bytes.Contains(w.Body.Bytes(), []byte(`"initialized":false`)) {
		t.Fatalf("outage disguised as absence: %d %s", w.Code, w.Body)
	}
	kv.err = nil
	kv.response = snapshotReply("", "", false)
	w = requestHTTP(t, s, "GET", "/api/state", "")
	if w.Code != 200 || !bytes.Contains(w.Body.Bytes(), []byte(`"initialized":false`)) {
		t.Fatalf("genuine missing accounts: %d %s", w.Code, w.Body)
	}
}

func TestDemoTransferRetryReconstructsOriginalGuardsAfterLostReply(t *testing.T) {
	kv := &fakeDemoKV{err: errors.New("lost reply after commit")}
	s := demoFixture(kv)
	body := `{"id":"viz-transfer-1","amount":10,"direction":"alice-to-bob","expected":[100,100]}`
	w := requestHTTP(t, s, "POST", "/api/transfer", body)
	if w.Code != 503 || !bytes.Contains(w.Body.Bytes(), []byte(`"status":"UNKNOWN"`)) {
		t.Fatalf("uncertain outcome: %d %s", w.Code, w.Body)
	}
	kv.err = nil
	kv.response = &kvpb.TxnResponse{Status: kvpb.TxnStatus_COMMITTED, CommitTimestamp: &kvpb.Timestamp{WallTime: 42}}
	w = requestHTTP(t, s, "POST", "/api/transfer", body)
	if w.Code != 200 || !proto.Equal(kv.calls[0], kv.calls[1]) || len(kv.calls) != 2 {
		t.Fatalf("retry changed request: %s %+v", w.Body, kv.calls)
	}
	req := kv.calls[0]
	if req.TxnId != "viz-transfer-1" || len(req.Compares) != 2 || len(req.Ops) != 4 || string(req.Compares[0].ExpectedValue) != "100" || string(req.Compares[1].ExpectedValue) != "100" || string(req.Ops[2].Value) != "90" || string(req.Ops[3].Value) != "110" {
		t.Fatalf("unguarded or incorrect transfer: %+v", req)
	}
	kv.response.Status = kvpb.TxnStatus_ABORTED
	w = requestHTTP(t, s, "POST", "/api/transfer", body)
	if w.Code != 200 || !bytes.Contains(w.Body.Bytes(), []byte(`"status":"ABORTED"`)) {
		t.Fatalf("explicit abort not shown: %s", w.Body)
	}
}

func TestDemoRejectsBadWritesBeforeCallingCluster(t *testing.T) {
	for _, body := range []string{
		`{"id":"other-key","amount":10,"direction":"alice-to-bob","expected":[100,100]}`,
		`{"id":"viz-x","amount":0,"direction":"alice-to-bob","expected":[100,100]}`,
		`{"id":"viz-x","amount":1.5,"direction":"alice-to-bob","expected":[100,100]}`,
		`{"id":"viz-x","amount":101,"direction":"alice-to-bob","expected":[100,100]}`,
		`{"id":"viz-x","amount":10,"direction":"alice-to-bob","expected":[99,100]}`,
		`{"id":"viz-x","amount":10,"direction":"wrong","expected":[100,100]}`,
		`{"id":"viz-x","amount":10,"direction":"alice-to-bob","expected":[100,100],"key":"b-acct-000"}`,
		`{"id":"viz-x"} {"id":"viz-y"}`,
	} {
		kv := &fakeDemoKV{}
		w := requestHTTP(t, demoFixture(kv), "POST", "/api/transfer", body)
		if w.Code != 400 || len(kv.calls) != 0 {
			t.Fatalf("invalid write accepted: %s => %d %s", body, w.Code, w.Body)
		}
	}
	kv := &fakeDemoKV{}
	req := httptest.NewRequest("POST", "/api/reset", bytes.NewBufferString(`{"id":"viz-reset"}`))
	req.Header.Set("Content-Type", "application/json")
	req.Header.Set("Origin", "https://other.example")
	w := httptest.NewRecorder()
	demoFixture(kv).handler().ServeHTTP(w, req)
	if w.Code != 403 || len(kv.calls) != 0 {
		t.Fatal("cross-origin write accepted")
	}
}

func TestDemoResetOnlyWritesItsTwoAccounts(t *testing.T) {
	kv := &fakeDemoKV{response: &kvpb.TxnResponse{Status: kvpb.TxnStatus_COMMITTED}}
	w := requestHTTP(t, demoFixture(kv), "POST", "/api/reset", `{"id":"viz-reset"}`)
	if w.Code != 200 || len(kv.calls) != 1 {
		t.Fatalf("reset: %s", w.Body)
	}
	req := kv.calls[0]
	if len(req.Ops) != 2 {
		t.Fatal(req)
	}
	for i, op := range req.Ops {
		if string(op.Key) != accountKeys[i] || string(op.Value) != "100" || op.Type != kvpb.TxnOp_PUT {
			t.Fatal("reset touched unexpected keys", req)
		}
	}
}

func TestDemoUnavailableClusterDoesNotFabricateHealthyLeaders(t *testing.T) {
	w := requestHTTP(t, demoFixture(&fakeDemoKV{}), "GET", "/api/cluster", "")
	var result struct {
		Nodes []struct {
			Reachable bool
			Leading   []uint64
		}
		Routes []struct{ Error string }
	}
	if err := json.Unmarshal(w.Body.Bytes(), &result); err != nil || w.Code != 200 || len(result.Nodes) != 3 {
		t.Fatalf("cluster: %s %v", w.Body, err)
	}
	for _, n := range result.Nodes {
		if n.Reachable || len(n.Leading) != 0 {
			t.Fatal("fabricated health", result)
		}
	}
	for _, r := range result.Routes {
		if r.Error == "" {
			t.Fatal("metadata failure hidden")
		}
	}
	w = requestHTTP(t, demoFixture(&fakeDemoKV{}), "GET", "/api/transaction?id=viz-lost", "")
	if w.Code != 503 || !bytes.Contains(w.Body.Bytes(), []byte(`"status":"UNKNOWN"`)) {
		t.Fatalf("journal outage implied abort: %s", w.Body)
	}
}

func TestDemoServesEmbeddedPage(t *testing.T) {
	w := requestHTTP(t, demoFixture(&fakeDemoKV{}), http.MethodGet, "/", "")
	if w.Code != 200 || !bytes.Contains(w.Body.Bytes(), []byte("Where does your key live?")) {
		t.Fatalf("page: %d", w.Code)
	}
	if w.Header().Get("Content-Security-Policy") == "" {
		t.Fatal("missing content policy")
	}
	for _, asset := range []string{"app.js", "project.js", "benchmark.js", "presentation.js", "trace.js", "styles.css", "project.css", "presentation.css"} {
		w = requestHTTP(t, demoFixture(&fakeDemoKV{}), http.MethodGet, "/"+asset, "")
		if w.Code != 200 || w.Body.Len() == 0 {
			t.Fatalf("embedded asset missing: %s", asset)
		}
	}
}
