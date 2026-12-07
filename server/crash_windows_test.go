//go:build txncrashtest

package server

import (
	"context"
	"encoding/json"
	"net/http/httptest"
	"os"
	"path/filepath"
	"strconv"
	"testing"
	"time"

	"github.com/SiddarthVuppunahalli/sharded-raft-transactional-kv-store/api/kvpb"
	"github.com/SiddarthVuppunahalli/sharded-raft-transactional-kv-store/transactions"
)

// Real public gRPC, HTTP journal client and Raft/Pebble participants. This
// validates barrier ordering, not a process hard kill (the Docker gate does that).
func TestPublicCoordinatorCrashBarriers(t *testing.T) {
	for _, point := range []string{"after-first-prepare", "after-prepared", "after-decision", "after-first-finish"} {
		t.Run(point, func(t *testing.T) {
			dir := t.TempDir()
			control, marker := filepath.Join(dir, "control.json"), filepath.Join(dir, "ready.json")
			t.Setenv("KV_TXN_CRASH_CONTROL", control)
			node, kv, _, fixture := startPublicTransactions(t, func(c *Config) { c.EnableTransactionRecovery = true })
			ctx, cancel := context.WithTimeout(context.Background(), 15*time.Second)
			defer cancel()
			seed, err := kv.Txn(ctx, &kvpb.TxnRequest{TxnId: "seed", Ops: []*kvpb.TxnOp{txnPut("b-account", "100"), txnPut("x-account", "100")}})
			if err != nil || seed.Status != kvpb.TxnStatus_COMMITTED {
				t.Fatalf("seed: %+v %v", seed, err)
			}
			data, _ := json.Marshal(map[string]string{"txnId": "transfer", "point": point, "marker": marker})
			if err := os.WriteFile(control, data, 0600); err != nil {
				t.Fatal(err)
			}
			writeCtx, cancelWrite := context.WithCancel(ctx)
			done := make(chan struct{})
			go func() {
				defer close(done)
				_, _ = kv.Txn(writeCtx, &kvpb.TxnRequest{TxnId: "transfer", Ops: []*kvpb.TxnOp{txnPut("b-account", "90"), txnPut("x-account", "110")}})
			}()
			t.Cleanup(func() { cancelWrite(); _ = os.Remove(control); <-done })
			for {
				if _, err := os.Stat(marker); err == nil {
					break
				}
				select {
				case <-done:
					t.Fatal("public RPC ended before marker")
				case <-ctx.Done():
					t.Fatal("marker timed out")
				default:
					time.Sleep(time.Millisecond)
				}
			}
			r, err := node.txns.journal.Get(ctx, "transfer")
			want := "COMMITTED"
			if point == "after-first-prepare" || point == "after-prepared" {
				want = "PENDING"
			}
			if err != nil || r.Status != want || len(r.Acknowledged) != 0 {
				t.Fatalf("crash journal: %+v %v", r, err)
			}
			snapshot, err := node.txns.metadata.NextTimestamp(ctx)
			if err != nil {
				t.Fatal(err)
			}
			// The raw endpoint must expose blocking intents without resolving them.
			for i, key := range []string{"b-account", "x-account"} {
				blocked := point == "after-prepared" || point == "after-decision" || (point == "after-first-prepare" && i == 0) || (point == "after-first-finish" && i == 1)
				recorder := httptest.NewRecorder()
				rid := "1"
				if i == 1 {
					rid = "2"
				}
				node.HTTPHandler().ServeHTTP(recorder, httptest.NewRequest("GET", "/_test/txn-snapshot?rangeId="+rid+"&key="+key+"&snapshot="+strconv.FormatUint(snapshot, 10), nil))
				var body struct {
					Read       transactions.ReadResult
					Unresolved bool
				}
				if err := json.Unmarshal(recorder.Body.Bytes(), &body); err != nil || recorder.Code != 200 {
					t.Fatalf("inspection: %d %s %v", recorder.Code, recorder.Body, err)
				}
				if body.Unresolved != blocked {
					t.Fatalf("range %d blocking=%v, want %v", i+1, body.Unresolved, blocked)
				}
				if blocked {
					if len(body.Read.Blocking) != 1 || body.Read.Blocking[0].ID != r.ID {
						t.Fatalf("missing intent: %+v", body.Read)
					}
				} else {
					value := "100"
					if point == "after-first-finish" {
						value = "90"
					}
					if !body.Read.Value.Found || string(body.Read.Value.Value) != value {
						t.Fatalf("wrong physical value: %+v", body.Read)
					}
				}
			}
			if err := node.txns.coordinator().Recover(ctx); err != nil {
				t.Fatal(err)
			}
			after, err := node.txns.journal.Get(ctx, "transfer")
			if err != nil || len(after.Acknowledged) != 0 {
				t.Fatalf("armed recovery crossed barrier: %+v %v", after, err)
			}
			// Explicit metadata expiry fences the paused pending coordinator. Local
			// cancellation by itself is never used to establish an abort outcome.
			if want == "PENDING" {
				fixture.advanceLeaseTicks(100)
			}
			cancelWrite()
			if err := os.Remove(control); err != nil {
				t.Fatal(err)
			}
			<-done
			if err := node.txns.coordinator().Recover(ctx); err != nil {
				t.Fatal(err)
			}
			final, err := node.txns.journal.Get(ctx, "transfer")
			if want == "PENDING" {
				want = "ABORTED"
			}
			if err != nil || final.Status != want || len(final.Acknowledged) != 2 {
				t.Fatalf("recovery: %+v %v", final, err)
			}
			for _, store := range node.storages {
				state, _, err := store.LoadTransactionState()
				if err != nil || state.Intents[r.ID].ID != "" || state.Outcomes[r.ID].Status != want {
					t.Fatalf("intent not finalized: %+v %v", state, err)
				}
			}
		})
	}
}
