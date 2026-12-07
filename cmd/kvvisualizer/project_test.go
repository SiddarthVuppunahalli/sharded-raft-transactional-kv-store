package main

import (
	"context"
	"encoding/json"
	"fmt"
	"io"
	"net/http"
	"strings"
	"testing"
	"time"

	"github.com/SiddarthVuppunahalli/sharded-raft-transactional-kv-store/api/kvpb"
	"github.com/SiddarthVuppunahalli/sharded-raft-transactional-kv-store/transactions"
)

type snapshotFixture struct {
	clock           uint64
	newVersion      bool
	changedTopology bool
	leader          uint64
	reads           []uint64
}

func (f *snapshotFixture) Lookup(_ context.Context, key string) (transactions.Route, error) {
	r := transactions.MetadataRange{ID: 1, EndKey: "m", ReplicaIDs: []uint64{1, 2, 3}, LeaderID: 1}
	if key >= "m" {
		r.ID, r.StartKey, r.EndKey = 2, "m", ""
	}
	if f.changedTopology {
		r.ReplicaIDs = []uint64{1, 2}
	}
	if f.leader != 0 {
		r.LeaderID = f.leader
	}
	return transactions.Route{Version: 1, Range: r}, nil
}
func (f *snapshotFixture) NextTimestamp(context.Context) (uint64, error) {
	f.clock += 100
	return f.clock, nil
}
func (f *snapshotFixture) ReadSnapshot(_ context.Context, _ uint64, key string, stamp uint64) (transactions.ReadResult, error) {
	f.reads = append(f.reads, stamp)
	value := "100"
	if f.newVersion && stamp >= 150 {
		value = "90"
		if key == accountKeys[1] {
			value = "110"
		}
	}
	return transactions.ReadResult{Value: transactions.Value{Found: true, Value: []byte(value)}}, nil
}
func snapshotServer() (*demoServer, *snapshotFixture) {
	f := &snapshotFixture{}
	s := demoFixture(&fakeDemoKV{})
	s.metadata, s.clock, s.reader = f, f, f
	return s, f
}

func TestHeldSnapshotRereadsOldTimestampAfterNewVersion(t *testing.T) {
	s, f := snapshotServer()
	w := requestHTTP(t, s, "POST", "/api/snapshots", "{}")
	var capture struct {
		ID, Timestamp string
		Values        []snapshotValue
	}
	if err := json.Unmarshal(w.Body.Bytes(), &capture); err != nil || w.Code != 200 || capture.Timestamp != "100" || len(capture.Values) != 2 {
		t.Fatalf("capture: %d %s %v", w.Code, w.Body, err)
	}
	f.newVersion = true
	f.leader = 2 // Leader hints may change without changing physical identity.
	w = requestHTTP(t, s, "GET", "/api/snapshots/"+capture.ID, "")
	var compared struct {
		SnapshotTimestamp, LatestTimestamp string
		SnapshotValues, LatestValues       []snapshotValue
	}
	if err := json.Unmarshal(w.Body.Bytes(), &compared); err != nil || w.Code != 200 {
		t.Fatalf("compare: %d %s %v", w.Code, w.Body, err)
	}
	if compared.SnapshotTimestamp != "100" || compared.LatestTimestamp != "200" || compared.SnapshotValues[0].Value != "100" || compared.SnapshotValues[1].Value != "100" || compared.LatestValues[0].Value != "90" || compared.LatestValues[1].Value != "110" {
		t.Fatalf("snapshot changed or latest stale: %+v", compared)
	}
	want := []uint64{100, 100, 100, 100, 200, 200}
	if fmt.Sprint(f.reads) != fmt.Sprint(want) {
		t.Fatalf("old values were cached instead of reread: %v", f.reads)
	}
}

func TestSnapshotRejectsInventedExpiredAndChangedTopologyHandles(t *testing.T) {
	s, f := snapshotServer()
	w := requestHTTP(t, s, "GET", "/api/snapshots/12345", "")
	if w.Code != 404 || len(f.reads) != 0 {
		t.Fatal("arbitrary timestamp was accepted")
	}
	w = requestHTTP(t, s, "POST", "/api/snapshots", `{"timestamp":12345}`)
	if w.Code != 400 {
		t.Fatal("caller supplied timestamp was accepted")
	}
	w = requestHTTP(t, s, "POST", "/api/snapshots", "{}")
	var captured struct{ ID string }
	_ = json.Unmarshal(w.Body.Bytes(), &captured)
	f.changedTopology = true
	w = requestHTTP(t, s, "GET", "/api/snapshots/"+captured.ID, "")
	if w.Code != 503 || !strings.Contains(w.Body.String(), "topology changed") || len(f.reads) != 2 {
		t.Fatalf("old route silently reinterpreted: %s", w.Body)
	}
	s.snapshotMu.Lock()
	held := s.snapshots[captured.ID]
	held.Created = time.Now().Add(-16 * time.Minute)
	s.snapshots[captured.ID] = held
	s.snapshotMu.Unlock()
	w = requestHTTP(t, s, "GET", "/api/snapshots/"+captured.ID, "")
	if w.Code != 404 {
		t.Fatal("expired handle accepted")
	}
}

func TestSnapshotCaptureCacheIsBounded(t *testing.T) {
	s, _ := snapshotServer()
	for i := 0; i < 18; i++ {
		w := requestHTTP(t, s, "POST", "/api/snapshots", "{}")
		if w.Code != 200 {
			t.Fatalf("capture: %s", w.Body)
		}
	}
	if len(s.snapshots) != 16 {
		t.Fatalf("snapshot cache grew to %d", len(s.snapshots))
	}
}

func TestRoutingLookupReturnsActualDescriptorAndValidatesInput(t *testing.T) {
	s, _ := snapshotServer()
	for _, key := range []string{accountKeys[0], accountKeys[1]} {
		w := requestHTTP(t, s, "GET", "/api/lookup?key="+key, "")
		var result struct {
			Key, Version string
			Range        transactions.MetadataRange
		}
		if err := json.Unmarshal(w.Body.Bytes(), &result); err != nil || w.Code != 200 || result.Key != key || result.Version != "1" {
			t.Fatalf("lookup: %s %v", w.Body, err)
		}
		want := uint64(1)
		if key == accountKeys[1] {
			want = 2
		}
		if result.Range.ID != want {
			t.Fatal("incorrect routing", result)
		}
	}
	if w := requestHTTP(t, s, "GET", "/api/lookup?key=", ""); w.Code != 400 {
		t.Fatal("empty lookup accepted")
	}
}

type replicaFixture struct{ *fakeDemoKV }

func (replicaFixture) Status(context.Context, string) (*kvpb.StatusResponse, error) {
	return &kvpb.StatusResponse{NodeId: 1, Ranges: []*kvpb.RangeStatus{{Range: &kvpb.RangeDescriptor{RangeId: 1, EndKey: []byte("m"), ReplicaNodeIds: []uint64{1, 2, 3}}, LeaderNodeId: 1, RaftState: "StateLeader", Term: 9007199254740993, CommitIndex: 51, AppliedIndex: 50}}}, nil
}

type roundTripFunc func(*http.Request) (*http.Response, error)

func (f roundTripFunc) RoundTrip(r *http.Request) (*http.Response, error) { return f(r) }

func TestClusterRetainsRaftIndexesAndMetadataProbeFailures(t *testing.T) {
	s := demoFixture(&fakeDemoKV{})
	s.kv = replicaFixture{&fakeDemoKV{}}
	s.addrs = []string{"node1"}
	s.metadataURLs = []string{"http://meta1", "http://meta2"}
	s.probeClient = &http.Client{Transport: roundTripFunc(func(r *http.Request) (*http.Response, error) {
		code, body := 200, `{"version":1,"range":{"id":1,"startKey":null,"endKey":"m","replicaIds":[1],"leaderId":1}}`
		if r.URL.Host == "meta2" {
			code, body = 503, `{"error":"no quorum"}`
		}
		return &http.Response{StatusCode: code, Header: http.Header{}, Body: io.NopCloser(strings.NewReader(body))}, nil
	})}
	w := requestHTTP(t, s, "GET", "/api/cluster", "")
	var result struct {
		Nodes         []struct{ Ranges []replicaStatus }
		MetadataPeers []metadataPeerStatus
	}
	if err := json.Unmarshal(w.Body.Bytes(), &result); err != nil || w.Code != 200 {
		t.Fatalf("cluster: %s %v", w.Body, err)
	}
	rangeState := result.Nodes[0].Ranges[0]
	if rangeState.Term != "9007199254740993" || rangeState.Commit != "51" || rangeState.Applied != "50" || rangeState.State != "StateLeader" {
		t.Fatalf("lost or rounded Raft observation: %+v", rangeState)
	}
	if len(result.MetadataPeers) != 2 || !result.MetadataPeers[0].Serving || result.MetadataPeers[1].Serving || result.MetadataPeers[1].Error == "" {
		t.Fatal("metadata probe failure hidden", result.MetadataPeers)
	}
}
