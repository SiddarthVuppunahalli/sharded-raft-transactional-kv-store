// Local-only public RPC and durable participant probe; never infer outcomes from RPC errors.
package main

import (
	"context"
	"encoding/json"
	"flag"
	"fmt"
	"net/http"
	"net/url"
	"os"
	"time"

	"github.com/SiddarthVuppunahalli/sharded-raft-transactional-kv-store/api/kvpb"
	"github.com/SiddarthVuppunahalli/sharded-raft-transactional-kv-store/transactions"
	"google.golang.org/grpc"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/credentials/insecure"
	"google.golang.org/grpc/status"
)

func run() error {
	mode := flag.String("mode", "inspect", "seed, crash, inspect, audit, verify, rewrite")
	id := flag.String("id", "", "unique transaction id")
	point := flag.String("point", "", "expected crash point")
	target := flag.String("target", "kv1:7000", "single public coordinator endpoint; no automatic retries")
	expected := flag.String("expected", "COMMITTED", "expected terminal outcome")
	flag.Parse()
	if *id == "" {
		return fmt.Errorf("id required")
	}
	ctx, cancel := context.WithTimeout(context.Background(), 18*time.Second)
	defer cancel()
	conn, err := grpc.NewClient(*target, grpc.WithTransportCredentials(insecure.NewCredentials()))
	if err != nil {
		return err
	}
	defer conn.Close()
	kv := kvpb.NewKVClient(conn)
	journal := &transactions.HTTPJournal{BaseURL: "http://metadata:8080"}
	metadata := &transactions.HTTPMetadata{BaseURL: "http://metadata:8080"}
	rawRead := func(rid uint64, key string, stamp uint64) (transactions.ReadResult, error) {
		var last error
		for _, host := range []string{"kv1", "kv2", "kv3"} {
			endpoint := fmt.Sprintf("http://%s:8080/_test/txn-snapshot?rangeId=%d&snapshot=%d&key=%s", host, rid, stamp, url.QueryEscape(key))
			req, _ := http.NewRequestWithContext(ctx, http.MethodGet, endpoint, nil)
			response, err := (&http.Client{Timeout: 2 * time.Second}).Do(req)
			if err != nil {
				last = err
				continue
			}
			var body struct {
				Read       transactions.ReadResult `json:"read"`
				Unresolved bool                    `json:"unresolved"`
			}
			err = json.NewDecoder(response.Body).Decode(&body)
			response.Body.Close()
			if response.StatusCode != 200 || err != nil {
				last = fmt.Errorf("raw inspection: HTTP %d %v", response.StatusCode, err)
				continue
			}
			if body.Unresolved {
				return body.Read, transactions.ErrUnresolved
			}
			return body.Read, nil
		}
		return transactions.ReadResult{}, last
	}
	keys := []string{"b-" + *id, "x-" + *id}
	put := func(k, v string) *kvpb.TxnOp {
		return &kvpb.TxnOp{Type: kvpb.TxnOp_PUT, Key: []byte(k), Value: []byte(v)}
	}
	get := func(k string) *kvpb.TxnOp { return &kvpb.TxnOp{Type: kvpb.TxnOp_GET, Key: []byte(k)} }
	request := &kvpb.TxnRequest{TxnId: *id, Ops: []*kvpb.TxnOp{get(keys[0]), get(keys[1]), put(keys[0], "90"), put(keys[1], "110")}, Compares: []*kvpb.TxnCompare{{Key: []byte(keys[0]), ExpectFound: true, ExpectedValue: []byte("100")}, {Key: []byte(keys[1]), ExpectFound: true, ExpectedValue: []byte("100")}}}
	emit := func(v any) error { return json.NewEncoder(os.Stdout).Encode(v) }
	switch *mode {
	case "seed", "rewrite":
		values := []string{"100", "100"}
		if *mode == "rewrite" {
			values = []string{"95", "105"}
		}
		r, err := kv.Txn(ctx, &kvpb.TxnRequest{TxnId: *id + "-" + *mode, Ops: []*kvpb.TxnOp{put(keys[0], values[0]), put(keys[1], values[1])}})
		if err != nil {
			return err
		}
		if r.Status != kvpb.TxnStatus_COMMITTED {
			return fmt.Errorf("write aborted: %+v", r)
		}
		if *mode == "rewrite" {
			stamp, err := metadata.NextTimestamp(ctx)
			if err != nil {
				return err
			}
			for i, key := range keys {
				read, err := rawRead(uint64(i+1), key, stamp)
				if err != nil || !read.Value.Found || string(read.Value.Value) != values[i] {
					return fmt.Errorf("new write readback failed: %+v %v", read, err)
				}
			}
		}
		return emit(r)
	case "crash":
		r, err := kv.Txn(ctx, request)
		if err == nil {
			return fmt.Errorf("crash RPC unexpectedly completed: %+v", r)
		}
		// This output is diagnostic only. The runner requires marker + hard kill + state probes.
		return emit(map[string]any{"rpc_error": err.Error()})
	case "inspect":
		r, err := journal.Get(ctx, *id)
		if err != nil {
			return err
		}
		if r.ID != *id || r.OwnerToken == "" || len(r.ParticipantRanges) != 2 || len(r.Participants) != 2 || len(r.Acknowledged) != 0 {
			return fmt.Errorf("unexpected crash journal: %+v", r)
		}
		want := "COMMITTED"
		if *point == "after-first-prepare" || *point == "after-prepared" {
			want = "PENDING"
		}
		if r.Status != want || (want == "PENDING" && r.Commit != 0) || (want == "COMMITTED" && r.Commit <= r.Start) {
			return fmt.Errorf("wrong durable decision: %+v", r)
		}
		stamp, err := metadata.NextTimestamp(ctx)
		if err != nil {
			return err
		}
		states := []map[string]any{}
		for i, key := range keys {
			read, err := rawRead(uint64(i+1), key, stamp)
			blocked := (*point == "after-first-prepare" && i == 0) || *point == "after-prepared" || *point == "after-decision" || (*point == "after-first-finish" && i == 1)
			if blocked {
				if err != transactions.ErrUnresolved || len(read.Blocking) != 1 || read.Blocking[0].ID != *id || read.Blocking[0].Start != r.Start {
					return fmt.Errorf("range %d missing expected prepared intent: %+v %v", i+1, read, err)
				}
			} else {
				value := "100"
				if *point == "after-first-finish" {
					value = "90"
				}
				if err != nil || !read.Value.Found || string(read.Value.Value) != value || len(read.Blocking) != 0 {
					return fmt.Errorf("unexpected physical state range %d: %+v %v", i+1, read, err)
				}
			}
			states = append(states, map[string]any{"rangeId": i + 1, "blocked": blocked, "read": read})
		}
		return emit(map[string]any{"record": r, "participants": states})
	case "audit":
		r, err := kv.Txn(ctx, &kvpb.TxnRequest{TxnId: *id + "-audit", Ops: []*kvpb.TxnOp{get(keys[0]), get(keys[1])}})
		if err != nil {
			return err
		}
		values := []string{"90", "110"}
		if *expected == "ABORTED" {
			values = []string{"100", "100"}
		}
		if r.Status != kvpb.TxnStatus_COMMITTED || len(r.Results) != 2 {
			return fmt.Errorf("audit failed: %+v", r)
		}
		for i, result := range r.Results {
			if !result.Found || string(result.Value) != values[i] {
				return fmt.Errorf("partial/incorrect snapshot: %+v", r)
			}
		}
		return emit(r)
	case "verify":
		before, err := journal.Get(ctx, *id)
		if err != nil {
			return err
		}
		if before.Status != *expected || len(before.Acknowledged) != 2 {
			return fmt.Errorf("not recovered: %+v", before)
		}
		// Repeat the exact original public payload, including pre-write GETs/guards.
		for i := 0; i < 2; i++ {
			r, err := kv.Txn(ctx, request)
			if err != nil {
				return err
			}
			if r.Status.String() != *expected {
				return fmt.Errorf("retry changed outcome: %+v", r)
			}
			if *expected == "COMMITTED" {
				if r.CommitTimestamp == nil || r.CommitTimestamp.WallTime != before.Commit || len(r.Results) != 2 {
					return fmt.Errorf("retry changed commit/snapshot: %+v", r)
				}
				for _, v := range r.Results {
					if !v.Found || string(v.Value) != "100" {
						return fmt.Errorf("retry lost original snapshot: %+v", r)
					}
				}
			}
		}
		changed := *request
		changed.Ops = append([]*kvpb.TxnOp{}, request.Ops...)
		changed.Ops[2] = put(keys[0], "999")
		if r, err := kv.Txn(ctx, &changed); status.Code(err) != codes.FailedPrecondition {
			return fmt.Errorf("changed retry payload not explicitly rejected: %+v %v", r, err)
		}
		after, err := journal.Get(ctx, *id)
		if err != nil {
			return err
		}
		a, _ := json.Marshal(before)
		b, _ := json.Marshal(after)
		if string(a) != string(b) {
			return fmt.Errorf("retry mutated terminal journal")
		}
		// An ordered raw read must now find no leftover intents on either range.
		stamp, err := metadata.NextTimestamp(ctx)
		if err != nil {
			return err
		}
		for i, key := range keys {
			v, err := rawRead(uint64(i+1), key, stamp)
			if err != nil || len(v.Blocking) != 0 {
				return fmt.Errorf("intent left after recovery: %+v %v", v, err)
			}
		}
		return emit(map[string]any{"record": after, "identical_retries": 2, "changed_payload_rejected": true, "intents_cleared": true})
	default:
		return fmt.Errorf("unknown mode")
	}
}
func main() {
	if err := run(); err != nil {
		fmt.Fprintln(os.Stderr, err)
		os.Exit(1)
	}
}
