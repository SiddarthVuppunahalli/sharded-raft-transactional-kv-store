package server

import (
	"context"
	"encoding/json"
	"errors"
	"io"
	"net/http"
	"sort"
	"strconv"
	"time"

	"github.com/SiddarthVuppunahalli/sharded-raft-transactional-kv-store/multiraft"
	"github.com/SiddarthVuppunahalli/sharded-raft-transactional-kv-store/observability"
	"github.com/SiddarthVuppunahalli/sharded-raft-transactional-kv-store/transactions"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/status"
)

// HTTP range API used by the metadata router (Part 2). Contract agreed in
// the team chat:
//
//	POST /_range/execute   {"operation","rangeId","key","value","metadataVersion"}
//	GET  /_range/stats?rangeId=N
//	GET  /_range/metadata?rangeId=N
//
// Routing errors are returned as {"error": "..."} so the router can react:
//
//	not_leader      (409) this node is not the range leader; leaderId says who is
//	stale_metadata  (409) unknown range or key outside the range; refresh the map
//	no_leader       (503) the range has no elected leader / no quorum
//	timeout         (504) the write may or may not have committed
//
// Responses carry the leader as both "leaderId" and "leaderNodeId".

type executeRequest struct {
	Operation       string `json:"operation"`
	RangeID         uint64 `json:"rangeId"`
	Key             string `json:"key"`
	Value           string `json:"value"`
	MetadataVersion int64  `json:"metadataVersion"`
	RequestID       string `json:"requestId,omitempty"`
}

type executeResponse struct {
	RangeID         uint64  `json:"rangeId"`
	Operation       string  `json:"operation"`
	Key             string  `json:"key"`
	Value           *string `json:"value"`
	Found           bool    `json:"found"`
	Committed       bool    `json:"committed"`
	LeaderID        uint64  `json:"leaderId"`
	LeaderNodeID    uint64  `json:"leaderNodeId"`
	MetadataVersion int64   `json:"metadataVersion"`
	RaftIndex       uint64  `json:"raftIndex"`
}

type errorResponse struct {
	Error        string `json:"error"`
	Detail       string `json:"detail,omitempty"`
	LeaderID     uint64 `json:"leaderId,omitempty"`
	LeaderNodeID uint64 `json:"leaderNodeId,omitempty"`
	RangeID      uint64 `json:"rangeId,omitempty"`
}

type rangeStats struct {
	RangeID      uint64 `json:"rangeId"`
	KeyCount     int    `json:"keyCount"`
	SizeBytes    int64  `json:"sizeBytes"`
	LogEntries   uint64 `json:"logEntries"`
	CommitIndex  uint64 `json:"commitIndex"`
	AppliedIndex uint64 `json:"appliedIndex"`
	LeaderNodeID uint64 `json:"leaderNodeId"`
	ReplicaCount int    `json:"replicaCount"`
}

type replicaInfo struct {
	NodeID  uint64 `json:"nodeId"`
	APIURL  string `json:"apiUrl"`
	Role    string `json:"role"`
	Healthy bool   `json:"healthy"`
}

type rangeMetadata struct {
	RangeID         uint64        `json:"rangeId"`
	StartKey        *string       `json:"startKey"` // null = unbounded
	EndKey          *string       `json:"endKey"`   // null = unbounded
	LeaderNodeID    uint64        `json:"leaderNodeId"`
	MetadataVersion int64         `json:"metadataVersion"`
	Replicas        []replicaInfo `json:"replicas"`
}

// HTTPHandler returns the HTTP range API for this node.
func (n *Node) HTTPHandler() http.Handler {
	metrics := n.metrics
	if metrics == nil { // Minimal handler fixtures may omit the running node.
		metrics = observability.New()
	}
	mux := http.NewServeMux()
	mux.Handle("GET /metrics", metrics.Handler())
	registerCrashInspection(mux, n)
	mux.HandleFunc("GET /_debug/transactions/events", func(w http.ResponseWriter, r *http.Request) {
		id := r.URL.Query().Get("id")
		if !transactions.TraceID(id) {
			http.Error(w, "invalid demo transaction ID", 400)
			return
		}
		w.Header().Set("Content-Type", "application/json")
		w.Header().Set("Cache-Control", "no-store")
		_ = json.NewEncoder(w).Encode(n.traceLog.Read(id))
	})
	mux.HandleFunc("/_range/execute", n.handleExecute)
	mux.HandleFunc("/_range/stats", n.handleStats)
	mux.HandleFunc("/_range/metadata", n.handleMetadata)
	n.registerAdminRoutes(mux)
	mux.HandleFunc("/healthz", func(w http.ResponseWriter, _ *http.Request) { _, _ = w.Write([]byte("ok")) })
	return metrics.HTTP(mux, "/_range/execute", "/_range/stats", "/_range/metadata", "/healthz")
}

func writeJSON(w http.ResponseWriter, status int, v any) {
	w.Header().Set("Content-Type", "application/json")
	w.WriteHeader(status)
	_ = json.NewEncoder(w).Encode(v)
}

// leaderCheck returns the group if this node can serve as its leader, or
// writes the routing error and returns nil.
func (n *Node) leaderCheck(w http.ResponseWriter, rangeID uint64) *multiraft.Group {
	g, ok := n.manager.Group(rangeID)
	if !ok {
		writeJSON(w, http.StatusConflict, errorResponse{Error: "stale_metadata", Detail: "unknown range", RangeID: rangeID})
		return nil
	}
	lead := g.LeaderID()
	switch {
	case lead == 0:
		writeJSON(w, http.StatusServiceUnavailable, errorResponse{Error: "no_leader", Detail: "range has no elected leader", RangeID: rangeID})
		return nil
	case lead != n.cfg.NodeID:
		writeJSON(w, http.StatusConflict, errorResponse{Error: "not_leader", LeaderID: lead, LeaderNodeID: lead, RangeID: rangeID})
		return nil
	}
	return g
}

func (n *Node) handleExecute(w http.ResponseWriter, r *http.Request) {
	if r.Method != http.MethodPost {
		w.Header().Set("Allow", "POST")
		writeJSON(w, http.StatusMethodNotAllowed, errorResponse{Error: "method_not_allowed"})
		return
	}
	var req executeRequest
	dec := json.NewDecoder(http.MaxBytesReader(w, r.Body, 2<<20))
	if err := dec.Decode(&req); err != nil {
		writeJSON(w, http.StatusBadRequest, errorResponse{Error: "bad_request", Detail: err.Error()})
		return
	}
	if req.Key == "" {
		writeJSON(w, http.StatusBadRequest, errorResponse{Error: "bad_request", Detail: "key is required"})
		return
	}
	var op string
	switch req.Operation {
	case "get", "put", "delete":
		op = req.Operation
	default:
		writeJSON(w, http.StatusBadRequest, errorResponse{Error: "bad_request", Detail: "operation must be get, put or delete"})
		return
	}
	g := n.leaderCheck(w, req.RangeID)
	if g == nil {
		return
	}
	if !g.Descriptor().Contains(req.Key) {
		writeJSON(w, http.StatusConflict, errorResponse{Error: "stale_metadata", Detail: "key is outside this range", RangeID: req.RangeID})
		return
	}
	cmd := multiraft.Command{Op: op, Key: req.Key}
	if op == "put" {
		cmd.Value = []byte(req.Value)
	}
	var res applyResult
	var err error
	if n.txns != nil {
		if op == "get" {
			var value transactions.Value
			value, err = n.transactionalRead(r.Context(), req.Key, 0)
			res.value, res.found = value.Value, value.Found
		} else {
			err = n.transactionalWrite(r.Context(), op, req.Key, []byte(req.Value), req.RequestID)
		}
	} else {
		res, _, err = n.propose(r.Context(), cmd)
	}
	if err != nil {
		switch {
		case errors.Is(err, transactions.ErrConflict), status.Code(err) == codes.Aborted, status.Code(err) == codes.FailedPrecondition:
			writeJSON(w, http.StatusConflict, errorResponse{Error: "transaction_aborted", Detail: err.Error(), RangeID: req.RangeID})
		case errors.Is(err, multiraft.ErrKeyMoved):
			writeJSON(w, http.StatusConflict, errorResponse{Error: "stale_metadata", Detail: "key moved to a new range by a split", RangeID: req.RangeID})
		case errors.Is(err, errNoLeader):
			writeJSON(w, http.StatusServiceUnavailable, errorResponse{Error: "no_leader", Detail: err.Error(), RangeID: req.RangeID})
		case errors.Is(err, context.DeadlineExceeded), status.Code(err) == codes.DeadlineExceeded:
			writeJSON(w, http.StatusGatewayTimeout, errorResponse{Error: "timeout", Detail: "raft commit timed out; outcome unknown", RangeID: req.RangeID})
		default:
			writeJSON(w, http.StatusServiceUnavailable, errorResponse{Error: "unavailable", Detail: err.Error(), RangeID: req.RangeID})
		}
		return
	}
	lead := g.LeaderID()
	out := executeResponse{
		RangeID: req.RangeID, Operation: op, Key: req.Key, Committed: true,
		LeaderID: lead, LeaderNodeID: lead, MetadataVersion: req.MetadataVersion, RaftIndex: res.index,
	}
	switch op {
	case "get":
		out.Found = res.found
		if res.found {
			v := string(res.value)
			out.Value = &v
		}
	case "put":
		// The router requires found=true to confirm a write.
		out.Found = true
		v := req.Value
		out.Value = &v
	case "delete":
		out.Found = res.found
	}
	writeJSON(w, http.StatusOK, out)
}

func rangeIDParam(w http.ResponseWriter, r *http.Request) (uint64, bool) {
	id, err := strconv.ParseUint(r.URL.Query().Get("rangeId"), 10, 64)
	if err != nil || id == 0 {
		writeJSON(w, http.StatusBadRequest, errorResponse{Error: "bad_request", Detail: "rangeId query parameter is required"})
		return 0, false
	}
	return id, true
}

func (n *Node) handleStats(w http.ResponseWriter, r *http.Request) {
	id, ok := rangeIDParam(w, r)
	if !ok {
		return
	}
	g, found := n.manager.Group(id)
	if !found {
		writeJSON(w, http.StatusNotFound, errorResponse{Error: "stale_metadata", Detail: "unknown range", RangeID: id})
		return
	}
	st := g.Status()
	out := rangeStats{
		RangeID: id, LeaderNodeID: st.Lead, CommitIndex: st.Commit,
		AppliedIndex: n.appliedIndexOf(id), ReplicaCount: len(configuredReplicaIDs(n.cfg, id)),
	}
	switch sm := n.sm.(type) {
	case *pebbleStateMachine:
		sm.mu.RLock()
		if ps, ok := sm.byRange[id]; ok && !sm.closed {
			out.KeyCount, out.SizeBytes, _ = ps.KVStats()
			out.LogEntries, _ = ps.LastIndex()
		}
		sm.mu.RUnlock()
	case *MemoryStateMachine:
		out.KeyCount, out.SizeBytes = sm.RangeStats(g.Descriptor())
		out.LogEntries = st.Commit
	}
	writeJSON(w, http.StatusOK, out)
}

func (n *Node) proxyMetadata(w http.ResponseWriter, r *http.Request, url string) bool {
	ctx, cancel := context.WithTimeout(r.Context(), time.Second)
	defer cancel()
	req, _ := http.NewRequestWithContext(ctx, http.MethodGet, url, nil)
	resp, err := http.DefaultClient.Do(req)
	if err != nil {
		return false
	}
	defer resp.Body.Close()
	if resp.StatusCode != http.StatusOK {
		return false
	}
	w.Header().Set("Content-Type", "application/json")
	w.WriteHeader(http.StatusOK)
	_, _ = io.Copy(w, resp.Body)
	return true
}

func (n *Node) handleMetadata(w http.ResponseWriter, r *http.Request) {
	id, ok := rangeIDParam(w, r)
	if !ok {
		return
	}
	g, found := n.manager.Group(id)
	if !found {
		writeJSON(w, http.StatusNotFound, errorResponse{Error: "stale_metadata", Detail: "unknown range", RangeID: id})
		return
	}
	st := g.Status()
	// Only the leader sees replica health (Raft progress), so followers
	// return the leader's view when they can reach it.
	if st.Lead != 0 && st.Lead != n.cfg.NodeID && r.URL.Query().Get("local") == "" {
		if addr, ok := n.cfg.HTTPPeers[st.Lead]; ok {
			if n.proxyMetadata(w, r, "http://"+addr+"/_range/metadata?local=1&rangeId="+strconv.FormatUint(id, 10)) {
				return
			}
		}
	}
	d := g.Descriptor()
	out := rangeMetadata{RangeID: id, LeaderNodeID: st.Lead, MetadataVersion: 1}
	if d.StartKey != "" {
		s := d.StartKey
		out.StartKey = &s
	}
	if d.EndKey != "" {
		e := d.EndKey
		out.EndKey = &e
	}
	ids := configuredReplicaIDs(n.cfg, id)
	sort.Slice(ids, func(i, j int) bool { return ids[i] < ids[j] })
	for _, pid := range ids {
		role := "follower"
		if pid == st.Lead {
			role = "leader"
		}
		// Health is only known precisely on the leader (Raft progress); other
		// replicas report themselves and the leader they hear from as healthy.
		healthy := pid == n.cfg.NodeID || pid == st.Lead
		if pr, ok := st.Progress[pid]; ok && st.Lead == n.cfg.NodeID {
			healthy = pid == n.cfg.NodeID || pr.RecentActive
		}
		url := ""
		if a, ok := n.cfg.HTTPPeers[pid]; ok {
			url = "http://" + a
		}
		out.Replicas = append(out.Replicas, replicaInfo{NodeID: pid, APIURL: url, Role: role, Healthy: healthy})
	}
	writeJSON(w, http.StatusOK, out)
}
