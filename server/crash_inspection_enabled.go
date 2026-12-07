//go:build txncrashtest

package server

import (
	"errors"
	"net/http"
	"strconv"

	"github.com/SiddarthVuppunahalli/sharded-raft-transactional-kv-store/transactions"
)

// Test-only ordered inspection deliberately bypasses decision resolution. Public
// Get resolves committed intents, so it cannot prove the physical crash window.
func registerCrashInspection(mux *http.ServeMux, n *Node) {
	mux.HandleFunc("GET /_test/txn-snapshot", func(w http.ResponseWriter, r *http.Request) {
		id, err := strconv.ParseUint(r.URL.Query().Get("rangeId"), 10, 64)
		snapshot, stampErr := strconv.ParseUint(r.URL.Query().Get("snapshot"), 10, 64)
		key := r.URL.Query().Get("key")
		if err != nil || stampErr != nil || id == 0 || snapshot == 0 || key == "" {
			writeJSON(w, http.StatusBadRequest, errorResponse{Error: "invalid inspection parameters"})
			return
		}
		if n.leaderCheck(w, id) == nil {
			return
		}
		read, err := n.ReadSnapshot(r.Context(), id, key, snapshot)
		if err != nil && !errors.Is(err, transactions.ErrUnresolved) {
			writeJSON(w, http.StatusServiceUnavailable, errorResponse{Error: err.Error()})
			return
		}
		writeJSON(w, http.StatusOK, struct {
			Read       transactions.ReadResult `json:"read"`
			Unresolved bool                    `json:"unresolved"`
		}{read, errors.Is(err, transactions.ErrUnresolved)})
	})
}
