package server

import (
	"net/http/httptest"
	"strings"
	"testing"

	"github.com/SiddarthVuppunahalli/sharded-raft-transactional-kv-store/multiraft"
)

func TestMetricsExposeLocalRangeState(t *testing.T) {
	n, err := NewNode(Config{NodeID: 1, Peers: map[uint64]string{1: "localhost:7000"}, Ranges: []multiraft.RangeDescriptor{{ID: 7}}})
	if err != nil {
		t.Fatal(err)
	}
	defer n.manager.Stop()
	w := httptest.NewRecorder()
	n.HTTPHandler().ServeHTTP(w, httptest.NewRequest("GET", "/metrics", nil))
	if w.Code != 200 {
		t.Fatalf("scrape: %d %s", w.Code, w.Body)
	}
	for _, name := range []string{"kv_raft_leader_id", "kv_raft_term", "kv_raft_commit_index", "kv_raft_applied_index"} {
		if !strings.Contains(w.Body.String(), name+`{node_id="1",range_id="7"}`) {
			t.Fatalf("missing metric %s: %s", name, w.Body)
		}
	}
}
