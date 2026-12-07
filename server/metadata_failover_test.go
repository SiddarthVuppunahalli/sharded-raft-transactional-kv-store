package server

import (
	"context"
	"encoding/json"
	"errors"
	"io"
	"net/http"
	"strings"
	"sync/atomic"
	"testing"
	"time"

	"github.com/SiddarthVuppunahalli/sharded-raft-transactional-kv-store/api/kvpb"
)

type metadataFailoverTransport func(*http.Request) (*http.Response, error)

func (f metadataFailoverTransport) RoundTrip(r *http.Request) (*http.Response, error) { return f(r) }

func TestPublicTransactionsWithFrontMetadataDown(t *testing.T) {
	var deadCalls atomic.Int32
	node, kv, _, fixture := startPublicTransactions(t, func(cfg *Config) {
		backend := cfg.MetadataHTTPClient.Transport
		cfg.MetadataURLs = []string{"https://replica.test/be"}
		cfg.MetadataHTTPClient = &http.Client{Transport: metadataFailoverTransport(func(r *http.Request) (*http.Response, error) {
			if r.URL.Host == "metadata.test" {
				deadCalls.Add(1)
				return nil, errors.New("front metadata endpoint down")
			}
			return backend.RoundTrip(r)
		})}
	})
	ctx, cancel := context.WithTimeout(context.Background(), 10*time.Second)
	defer cancel()
	fixture.mu.Lock()
	fixture.loseDecision = true
	fixture.mu.Unlock()
	req := &kvpb.TxnRequest{TxnId: "front-down", Ops: []*kvpb.TxnOp{txnPut("b-account", "90"), txnPut("x-account", "110")}}
	first, err := kv.Txn(ctx, req)
	if err != nil || first.Status != kvpb.TxnStatus_COMMITTED {
		t.Fatalf("commit through fallback with lost decision reply: %+v %v", first, err)
	}
	again, err := kv.Txn(ctx, req)
	if err != nil || again.GetCommitTimestamp().GetWallTime() != first.GetCommitTimestamp().GetWallTime() {
		t.Fatalf("retry changed decision: %+v %v", again, err)
	}
	for i, key := range []string{"b-account", "x-account"} {
		read, err := kv.Get(ctx, &kvpb.GetRequest{Key: []byte(key)})
		if err != nil || !read.Found || string(read.Value) != []string{"90", "110"}[i] {
			t.Fatalf("MVCC read without front endpoint: %+v %v", read, err)
		}
		state, _, err := node.storages[i].LoadTransactionState()
		if err != nil || len(state.Versions[key]) != 1 || len(state.Intents) != 0 {
			t.Fatalf("duplicate apply or unresolved intent: %+v %v", state, err)
		}
	}
	if err := node.txns.coordinator().Recover(ctx); err != nil {
		t.Fatal(err)
	}
	fixture.mu.Lock()
	record := fixture.records[req.TxnId]
	fixture.mu.Unlock()
	if len(record.Acknowledged) != 2 || record.Commit != first.GetCommitTimestamp().GetWallTime() || deadCalls.Load() == 0 {
		t.Fatalf("fallback did not persist/acknowledge decision: %+v deadCalls=%d", record, deadCalls.Load())
	}
}

func TestMetadataLeaderReporterFailoverAndVersionConflict(t *testing.T) {
	var posts, conflict atomic.Bool
	var deadCalls atomic.Int32
	node, _, _, _ := startPublicTransactions(t, func(cfg *Config) {
		backend := cfg.MetadataHTTPClient.Transport
		// A list alone also enables reporting and transaction mode.
		cfg.MetadataURL = ""
		cfg.MetadataURLs = []string{"https://dead.test/be", "https://replica.test/be"}
		cfg.MetadataHTTPClient = &http.Client{Transport: metadataFailoverTransport(func(r *http.Request) (*http.Response, error) {
			if r.URL.Host == "dead.test" {
				deadCalls.Add(1)
				return nil, errors.New("front endpoint down")
			}
			reply := func(code int, body string) (*http.Response, error) {
				return &http.Response{StatusCode: code, Header: http.Header{}, Body: io.NopCloser(strings.NewReader(body))}, nil
			}
			switch r.URL.Path {
			case "/be/api/metadata/ranges":
				return reply(200, `{"version":7,"ranges":[{"id":1,"leaderId":2}]}`)
			case "/be/api/metadata/commands":
				var cmd struct {
					Type     string `json:"type"`
					Version  int64  `json:"expectedVersion"`
					RangeID  uint64 `json:"rangeId"`
					LeaderID uint64 `json:"leaderId"`
				}
				if err := json.NewDecoder(r.Body).Decode(&cmd); err != nil || cmd.Type != "set_leader" || cmd.Version != 7 || cmd.RangeID != 1 || cmd.LeaderID != 1 {
					t.Errorf("bad leader report: %+v %v", cmd, err)
				}
				posts.Store(true)
				if conflict.Load() {
					return reply(409, `{}`)
				}
				return reply(200, `{}`)
			}
			return backend.RoundTrip(r)
		})}
	})
	reporter := newLeaderReporter(node)
	if err := reporter.reconcile(context.Background()); err != nil || !posts.Load() {
		t.Fatalf("leader report failed: posted=%v err=%v", posts.Load(), err)
	}
	posts.Store(false)
	conflict.Store(true)
	if err := reporter.reconcile(context.Background()); err != nil || !posts.Load() || deadCalls.Load() != 1 {
		t.Fatalf("version conflict or sticky replica failed: posts=%v deadCalls=%d err=%v", posts.Load(), deadCalls.Load(), err)
	}
}

func TestMetadataInvalidReplicaRejectedBeforeStorage(t *testing.T) {
	if _, err := NewNode(Config{MetadataURL: "https://valid.test", MetadataURLs: []string{"not-a-url"}}); err == nil {
		t.Fatal("invalid replica accepted")
	}
}
