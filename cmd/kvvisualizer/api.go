package main

import (
	"context"
	"encoding/json"
	"fmt"
	"io"
	"mime"
	"net/http"
	"net/url"
	"regexp"
	"strconv"
	"sync"
	"time"

	"github.com/SiddarthVuppunahalli/sharded-raft-transactional-kv-store/api/kvpb"
	"github.com/SiddarthVuppunahalli/sharded-raft-transactional-kv-store/transactions"
)

var accountKeys = [2]string{"b-viz-alice", "x-viz-bob"}
var demoID = regexp.MustCompile(`^viz-[a-zA-Z0-9-]{1,110}$`)

type demoKV interface {
	Txn(context.Context, *kvpb.TxnRequest) (*kvpb.TxnResponse, error)
	Status(context.Context, string) (*kvpb.StatusResponse, error)
}
type recordReader interface {
	Get(context.Context, string) (transactions.Record, error)
}
type routeReader interface {
	Lookup(context.Context, string) (transactions.Route, error)
}
type demoServer struct {
	kv           demoKV
	journal      recordReader
	metadata     routeReader
	addrs        []string
	clock        timestampClock
	reader       timestampReader
	metadataURLs []string
	probeClient  *http.Client
	traceURLs    []string
	traceClient  *http.Client
	snapshotMu   sync.Mutex
	snapshots    map[string]heldSnapshot
}

func respond(w http.ResponseWriter, code int, value any) {
	w.Header().Set("Content-Type", "application/json")
	w.WriteHeader(code)
	_ = json.NewEncoder(w).Encode(value)
}

func decode(w http.ResponseWriter, r *http.Request, value any) bool {
	media, _, _ := mime.ParseMediaType(r.Header.Get("Content-Type"))
	if media != "application/json" {
		respond(w, 415, map[string]string{"error": "application/json is required"})
		return false
	}
	if origin := r.Header.Get("Origin"); origin != "" {
		u, err := url.Parse(origin)
		if err != nil || u.Host != r.Host || (u.Scheme != "http" && u.Scheme != "https") {
			respond(w, 403, map[string]string{"error": "cross-origin writes are not allowed"})
			return false
		}
	}
	d := json.NewDecoder(http.MaxBytesReader(w, r.Body, 4096))
	d.DisallowUnknownFields()
	if err := d.Decode(value); err != nil {
		respond(w, 400, map[string]string{"error": "invalid JSON request"})
		return false
	}
	if err := d.Decode(new(any)); err != io.EOF {
		respond(w, 400, map[string]string{"error": "one JSON object is required"})
		return false
	}
	return true
}

func get(key string) *kvpb.TxnOp { return &kvpb.TxnOp{Type: kvpb.TxnOp_GET, Key: []byte(key)} }
func put(key string, value int64) *kvpb.TxnOp {
	return &kvpb.TxnOp{Type: kvpb.TxnOp_PUT, Key: []byte(key), Value: []byte(strconv.FormatInt(value, 10))}
}

func (s *demoServer) state(w http.ResponseWriter, r *http.Request) {
	// One public snapshot transaction reads BOTH accounts. Separate GETs could
	// display values from different snapshots and invent an apparent violation.
	response, err := s.kv.Txn(r.Context(), &kvpb.TxnRequest{Ops: []*kvpb.TxnOp{get(accountKeys[0]), get(accountKeys[1])}})
	if err != nil {
		respond(w, 503, map[string]string{"error": "Snapshot unavailable: " + err.Error()})
		return
	}
	if response == nil || response.Status != kvpb.TxnStatus_COMMITTED || len(response.Results) != 2 {
		respond(w, 503, map[string]string{"error": "Snapshot did not complete; previous values are stale"})
		return
	}
	type account struct {
		Name    string `json:"name"`
		Key     string `json:"key"`
		Found   bool   `json:"found"`
		Balance *int64 `json:"balance"`
	}
	accounts := []account{{Name: "Alice", Key: accountKeys[0]}, {Name: "Bob", Key: accountKeys[1]}}
	initialized := true
	var total int64
	for i, result := range response.Results {
		if result == nil || string(result.Key) != accountKeys[i] {
			respond(w, 503, map[string]string{"error": "Snapshot returned unexpected account keys"})
			return
		}
		accounts[i].Found = result.Found
		if !result.Found {
			initialized = false
			continue
		}
		value, err := strconv.ParseInt(string(result.Value), 10, 64)
		if err != nil || value < 0 || value > 200 {
			respond(w, 503, map[string]string{"error": "Demo account contains an invalid balance; reset the demo accounts"})
			return
		}
		accounts[i].Balance = &value
		total += value
	}
	respond(w, 200, map[string]any{"accounts": accounts, "initialized": initialized, "total": total, "invariantOK": initialized && total == 200, "observedAt": time.Now().UTC().Format(time.RFC3339), "snapshotTransactionId": string(response.TxnId)})
}

type mutation struct {
	ID        string  `json:"id"`
	Amount    int64   `json:"amount"`
	Direction string  `json:"direction"`
	Expected  []int64 `json:"expected"`
}

func (s *demoServer) reset(w http.ResponseWriter, r *http.Request) {
	var input struct {
		ID string `json:"id"`
	}
	if !decode(w, r, &input) {
		return
	}
	if !demoID.MatchString(input.ID) {
		respond(w, 400, map[string]string{"error": "a viz- prefixed request ID is required"})
		return
	}
	s.submit(w, r, &kvpb.TxnRequest{TxnId: input.ID, Ops: []*kvpb.TxnOp{put(accountKeys[0], 100), put(accountKeys[1], 100)}})
}

func transferRequest(input mutation) (*kvpb.TxnRequest, error) {
	if !demoID.MatchString(input.ID) || len(input.Expected) != 2 || input.Amount <= 0 || input.Amount > 200 {
		return nil, fmt.Errorf("request ID, two expected balances and a whole-number amount from 1 to 200 are required")
	}
	a, b := input.Expected[0], input.Expected[1]
	if a < 0 || a > 200 || b < 0 || b > 200 || a+b != 200 {
		return nil, fmt.Errorf("expected balances must be nonnegative and total 200")
	}
	from, to := 0, 1
	if input.Direction == "bob-to-alice" {
		from, to = 1, 0
	} else if input.Direction != "alice-to-bob" {
		return nil, fmt.Errorf("invalid transfer direction")
	}
	if input.Expected[from] < input.Amount {
		return nil, fmt.Errorf("insufficient balance in the selected snapshot")
	}
	next := [2]int64{a, b}
	next[from] -= input.Amount
	next[to] += input.Amount
	request := &kvpb.TxnRequest{TxnId: input.ID, Ops: []*kvpb.TxnOp{get(accountKeys[0]), get(accountKeys[1]), put(accountKeys[0], next[0]), put(accountKeys[1], next[1])}}
	for i, key := range accountKeys {
		request.Compares = append(request.Compares, &kvpb.TxnCompare{Key: []byte(key), ExpectFound: true, ExpectedValue: []byte(strconv.FormatInt(input.Expected[i], 10))})
	}
	// Do not reread/recalculate on retries. The supplied ID and original guards
	// reconstruct the exact same protobuf payload after a lost HTTP response.
	return request, nil
}

func (s *demoServer) transfer(w http.ResponseWriter, r *http.Request) {
	var input mutation
	if !decode(w, r, &input) {
		return
	}
	request, err := transferRequest(input)
	if err != nil {
		respond(w, 400, map[string]string{"error": err.Error()})
		return
	}
	s.submit(w, r, request)
}

func (s *demoServer) submit(w http.ResponseWriter, r *http.Request, request *kvpb.TxnRequest) {
	response, err := s.kv.Txn(r.Context(), request)
	if err != nil || response == nil {
		message := "Transaction response unavailable"
		if err != nil {
			message = err.Error()
		}
		respond(w, 503, map[string]any{"id": request.TxnId, "status": "UNKNOWN", "error": message, "retrySameRequest": true})
		return
	}
	status := response.Status.String()
	if response.Status != kvpb.TxnStatus_COMMITTED && response.Status != kvpb.TxnStatus_ABORTED {
		status = "UNKNOWN"
	}
	commit := ""
	if response.CommitTimestamp != nil {
		commit = strconv.FormatUint(response.CommitTimestamp.WallTime, 10)
	}
	respond(w, 200, map[string]any{"id": request.TxnId, "status": status, "commitTimestamp": commit, "abortReason": response.AbortReason})
}

func (s *demoServer) transaction(w http.ResponseWriter, r *http.Request) {
	id := r.URL.Query().Get("id")
	if !demoID.MatchString(id) {
		respond(w, 400, map[string]string{"error": "invalid demo transaction ID"})
		return
	}
	record, err := s.journal.Get(r.Context(), id)
	if err != nil {
		respond(w, 503, map[string]string{"id": id, "status": "UNKNOWN", "error": err.Error()})
		return
	}
	respond(w, 200, map[string]any{"id": record.ID, "status": record.Status, "startTimestamp": strconv.FormatUint(record.Start, 10), "commitTimestamp": strconv.FormatUint(record.Commit, 10), "participants": record.Participants, "acknowledged": record.Acknowledged, "observedAt": time.Now().UTC().Format(time.RFC3339)})
}

func (s *demoServer) cluster(w http.ResponseWriter, r *http.Request) {
	type node struct {
		ID        int             `json:"id"`
		Address   string          `json:"address"`
		Reachable bool            `json:"reachable"`
		Error     string          `json:"error,omitempty"`
		Leading   []uint64        `json:"leading"`
		Ranges    []replicaStatus `json:"ranges"`
	}
	nodes := make([]node, len(s.addrs))
	var wg sync.WaitGroup
	for i, addr := range s.addrs {
		wg.Add(1)
		go func(i int, addr string) {
			defer wg.Done()
			n := node{ID: i + 1, Address: addr, Leading: []uint64{}, Ranges: []replicaStatus{}}
			st, err := s.kv.Status(r.Context(), addr)
			if err != nil {
				n.Error = err.Error()
			} else if st != nil {
				n.Reachable = true
				for _, g := range st.Ranges {
					if g != nil && g.Range != nil {
						n.Ranges = append(n.Ranges, replicaStatus{ID: g.Range.RangeId, StartKey: string(g.Range.StartKey), EndKey: string(g.Range.EndKey), Replicas: g.Range.ReplicaNodeIds, LeaderID: g.LeaderNodeId, State: g.RaftState, Term: strconv.FormatUint(g.Term, 10), Commit: strconv.FormatUint(g.CommitIndex, 10), Applied: strconv.FormatUint(g.AppliedIndex, 10)})
					}
					if g != nil && g.Range != nil && g.RaftState == "StateLeader" {
						n.Leading = append(n.Leading, g.Range.RangeId)
					}
				}
			}
			nodes[i] = n
		}(i, addr)
	}
	metadataPeers := make([]metadataPeerStatus, len(s.metadataURLs))
	for i, base := range s.metadataURLs {
		wg.Add(1)
		go func(i int, base string) {
			defer wg.Done()
			ctx, cancel := context.WithTimeout(r.Context(), 1500*time.Millisecond)
			defer cancel()
			m := &transactions.HTTPMetadata{BaseURL: base, Client: s.probeClient}
			_, err := m.Lookup(ctx, accountKeys[0])
			metadataPeers[i] = metadataPeerStatus{URL: base, Serving: err == nil}
			if err != nil {
				metadataPeers[i].Error = err.Error()
			}
		}(i, base)
	}
	type route struct {
		Key   string                      `json:"key"`
		Range *transactions.MetadataRange `json:"range,omitempty"`
		Error string                      `json:"error,omitempty"`
	}
	routes := make([]route, 2)
	for i, key := range accountKeys {
		wg.Add(1)
		go func(i int, key string) {
			defer wg.Done()
			routes[i].Key = key
			value, err := s.metadata.Lookup(r.Context(), key)
			if err != nil {
				routes[i].Error = err.Error()
			} else {
				routes[i].Range = &value.Range
			}
		}(i, key)
	}
	wg.Wait()
	respond(w, 200, map[string]any{"nodes": nodes, "routes": routes, "metadataPeers": metadataPeers, "observedAt": time.Now().UTC().Format(time.RFC3339)})
}
