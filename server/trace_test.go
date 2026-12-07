package server

import (
	"context"
	"encoding/json"
	"net/http/httptest"
	"testing"
	"time"

	"github.com/SiddarthVuppunahalli/sharded-raft-transactional-kv-store/api/kvpb"
	"github.com/SiddarthVuppunahalli/sharded-raft-transactional-kv-store/transactions"
)

func TestPublicTransactionEmitsActualPrepareFinishAndJournalEvents(t *testing.T) {
	n, kv, _, _ := startPublicTransactions(t)
	ctx, cancel := context.WithTimeout(context.Background(), 10*time.Second)
	defer cancel()
	r, err := kv.Txn(ctx, &kvpb.TxnRequest{TxnId: "viz-instrumented", Ops: []*kvpb.TxnOp{txnPut("b-traced", "100"), txnPut("x-traced", "100")}})
	if err != nil || r.Status != kvpb.TxnStatus_COMMITTED {
		t.Fatalf("transaction failed: %+v %v", r, err)
	}
	kinds := map[string]int{}
	for _, event := range n.traceLog.Read("viz-instrumented").Events {
		if event.NodeID != 1 || event.Instance == n.reqPrefix {
			t.Fatal("incorrect producer identity or exposed owner token")
		}
		kinds[event.Kind]++
	}
	for _, kind := range []string{"prepare_received", "prepare_applied", "prepare_confirmed", "finish_received", "finish_applied", "ack_confirmed"} {
		if kinds[kind] != 2 {
			t.Fatalf("%s count=%d; events=%v", kind, kinds[kind], kinds)
		}
	}
	if kinds["coordinator_received"] != 1 || kinds["decision_confirmed"] != 1 {
		t.Fatal(kinds)
	}
}

func TestTraceEndpointFiltersDemoIDsAndReturnsRealProducerIdentity(t *testing.T) {
	n := &Node{traceLog: transactions.NewTraceLog("source-A", 2, 4)}
	n.traceLog.Emit(transactions.TraceEvent{TransactionID: "viz-hello", RangeID: 1, Kind: "prepare_applied"})
	handler := n.HTTPHandler()
	for _, id := range []string{"", "other", "viz-a/b"} {
		w := httptest.NewRecorder()
		handler.ServeHTTP(w, httptest.NewRequest("GET", "/_debug/transactions/events?id="+id, nil))
		if w.Code != 400 {
			t.Fatalf("invalid ID accepted: %q %d", id, w.Code)
		}
	}
	w := httptest.NewRecorder()
	handler.ServeHTTP(w, httptest.NewRequest("GET", "/_debug/transactions/events?id=viz-hello", nil))
	var batch transactions.TraceBatch
	if json.Unmarshal(w.Body.Bytes(), &batch) != nil || len(batch.Events) != 1 || batch.Events[0].NodeID != 2 || batch.Events[0].Kind != "prepare_applied" {
		t.Fatal(w.Body.String())
	}
}
