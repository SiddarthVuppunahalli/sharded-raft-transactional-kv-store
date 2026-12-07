package server

import (
	"bytes"
	"context"
	"encoding/json"
	"fmt"
	"io"
	"net/http"
	"time"

	"github.com/SiddarthVuppunahalli/sharded-raft-transactional-kv-store/multiraft"
)

// Admin HTTP endpoints for range splits and leadership balancing:
//
//	POST /_range/split            {"splitKey":"g"} or {"rangeId":1,"splitKey":"g"}
//	POST /_range/transfer-leader  {"rangeId":2,"targetNodeId":1}
//	POST /_range/rebalance        {}
//	GET  /_range/list             ranges hosted here, with boundaries and leaders

type splitRequest struct {
	RangeID  uint64 `json:"rangeId"`
	SplitKey string `json:"splitKey"`
}

type rangeView struct {
	ID       uint64  `json:"id"`
	StartKey *string `json:"startKey"`
	EndKey   *string `json:"endKey"`
	LeaderID uint64  `json:"leaderId"`
}

func viewOf(d multiraft.RangeDescriptor, leader uint64) rangeView {
	v := rangeView{ID: d.ID, LeaderID: leader}
	if d.StartKey != "" {
		s := d.StartKey
		v.StartKey = &s
	}
	if d.EndKey != "" {
		e := d.EndKey
		v.EndKey = &e
	}
	return v
}

func (n *Node) registerAdminRoutes(mux *http.ServeMux) {
	mux.HandleFunc("/_range/split", n.handleSplit)
	mux.HandleFunc("/_range/transfer-leader", n.handleTransferLeader)
	mux.HandleFunc("/_range/rebalance", n.handleRebalance)
	mux.HandleFunc("/_range/list", n.handleList)
}

func decodeBody(w http.ResponseWriter, r *http.Request, v any) bool {
	if r.Method != http.MethodPost {
		w.Header().Set("Allow", "POST")
		writeJSON(w, http.StatusMethodNotAllowed, errorResponse{Error: "method_not_allowed"})
		return false
	}
	if err := json.NewDecoder(http.MaxBytesReader(w, r.Body, 1<<16)).Decode(v); err != nil && err != io.EOF {
		writeJSON(w, http.StatusBadRequest, errorResponse{Error: "bad_request", Detail: err.Error()})
		return false
	}
	return true
}

func (n *Node) handleList(w http.ResponseWriter, _ *http.Request) {
	var out []rangeView
	for _, g := range n.manager.Groups() {
		out = append(out, viewOf(g.Descriptor(), g.LeaderID()))
	}
	writeJSON(w, http.StatusOK, map[string]any{"nodeId": n.cfg.NodeID, "ranges": out})
}

func (n *Node) handleSplit(w http.ResponseWriter, r *http.Request) {
	var req splitRequest
	if !decodeBody(w, r, &req) {
		return
	}
	if req.SplitKey == "" {
		writeJSON(w, http.StatusBadRequest, errorResponse{Error: "bad_request", Detail: "splitKey is required"})
		return
	}
	ctx, cancel := context.WithTimeout(r.Context(), 15*time.Second)
	defer cancel()
	left, right, err := n.SplitRange(ctx, req.RangeID, req.SplitKey)
	if err != nil {
		status := http.StatusConflict
		if err == errNoLeader {
			status = http.StatusServiceUnavailable
		}
		writeJSON(w, status, errorResponse{Error: "split_failed", Detail: err.Error(), RangeID: req.RangeID})
		return
	}
	lg, _ := n.manager.Group(left.ID)
	rg, _ := n.manager.Group(right.ID)
	writeJSON(w, http.StatusOK, map[string]any{
		"left":  viewOf(left, lg.LeaderID()),
		"right": viewOf(right, rg.LeaderID()),
		"note":  "the metadata service is updated by the range leader within about a second",
	})
}

type transferRequest struct {
	RangeID      uint64 `json:"rangeId"`
	TargetNodeID uint64 `json:"targetNodeId"`
}

// handleTransferLeader moves leadership of a range. A follower forwards the
// request to the current leader.
func (n *Node) handleTransferLeader(w http.ResponseWriter, r *http.Request) {
	var req transferRequest
	if !decodeBody(w, r, &req) {
		return
	}
	g, ok := n.manager.Group(req.RangeID)
	if !ok {
		writeJSON(w, http.StatusNotFound, errorResponse{Error: "unknown_range", RangeID: req.RangeID})
		return
	}
	if err := n.moveLeader(r.Context(), g, req.TargetNodeID, r.URL.Query().Get("local") != ""); err != nil {
		writeJSON(w, http.StatusConflict, errorResponse{Error: "transfer_failed", Detail: err.Error(), RangeID: req.RangeID})
		return
	}
	writeJSON(w, http.StatusOK, map[string]any{"rangeId": req.RangeID, "leaderId": g.LeaderID()})
}

// moveLeader transfers leadership locally when this node leads the range, or
// asks the leader's HTTP API to do it.
func (n *Node) moveLeader(ctx context.Context, g *multiraft.Group, target uint64, localOnly bool) error {
	lead := g.LeaderID()
	if lead == target {
		return nil
	}
	if lead == n.cfg.NodeID {
		return n.transferLeader(ctx, g, target, 3*time.Second)
	}
	if lead == 0 {
		return errNoLeader
	}
	addr, ok := n.cfg.HTTPPeers[lead]
	if localOnly || !ok {
		return fmt.Errorf("node %d does not lead range %d (leader is node %d)", n.cfg.NodeID, g.Descriptor().ID, lead)
	}
	body, _ := json.Marshal(transferRequest{RangeID: g.Descriptor().ID, TargetNodeID: target})
	req, err := http.NewRequestWithContext(ctx, http.MethodPost, "http://"+addr+"/_range/transfer-leader?local=1", bytes.NewReader(body))
	if err != nil {
		return err
	}
	req.Header.Set("Content-Type", "application/json")
	resp, err := (&http.Client{Timeout: 5 * time.Second}).Do(req)
	if err != nil {
		return err
	}
	defer resp.Body.Close()
	if resp.StatusCode != http.StatusOK {
		msg, _ := io.ReadAll(io.LimitReader(resp.Body, 1<<12))
		return fmt.Errorf("leader node %d: %s", lead, bytes.TrimSpace(msg))
	}
	return nil
}

func (n *Node) handleRebalance(w http.ResponseWriter, r *http.Request) {
	var ignored struct{}
	if !decodeBody(w, r, &ignored) {
		return
	}
	moves := n.planRebalance()
	type result struct {
		leaderMove
		Error string `json:"error,omitempty"`
	}
	results := make([]result, 0, len(moves))
	for _, m := range moves {
		res := result{leaderMove: m}
		if g, ok := n.manager.Group(m.RangeID); ok {
			if err := n.moveLeader(r.Context(), g, m.To, false); err != nil {
				res.Error = err.Error()
			}
		}
		results = append(results, res)
	}
	counts, _ := n.leaderCounts()
	writeJSON(w, http.StatusOK, map[string]any{"moves": results, "leadersPerNode": counts})
}
