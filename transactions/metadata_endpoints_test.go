package transactions

import (
	"context"
	"encoding/json"
	"errors"
	"io"
	"net/http"
	"reflect"
	"strings"
	"sync"
	"testing"
	"time"
)

func replicaPool(t *testing.T, transport metadataTransport) *MetadataEndpoints {
	t.Helper()
	p, err := NewMetadataEndpoints("https://primary.test/be", []string{"https://secondary.test/be"}, &http.Client{Transport: transport})
	if err != nil {
		t.Fatal(err)
	}
	return p
}

func TestMetadataReplicaPreferenceSharedAcrossClients(t *testing.T) {
	var hosts []string
	p := replicaPool(t, func(r *http.Request) (*http.Response, error) {
		hosts = append(hosts, r.URL.Host)
		if r.URL.Host == "primary.test" {
			return nil, errors.New("connection refused")
		}
		switch r.URL.Path {
		case "/be/api/metadata/lookup":
			if r.URL.Query().Get("key") != "a&?" {
				t.Fatal(r.URL)
			}
			return metadataResponse(200, `{"version":1,"range":{"id":1,"replicaIds":[1],"leaderId":1}}`), nil
		case "/be/internal/transactions/status":
			r := Record{ID: "txn", Hash: strings.Repeat("a", 64), Participants: []uint64{1}, Start: 1, Commit: 2, Status: "COMMITTED"}
			data, _ := json.Marshal(r)
			return metadataResponse(200, string(data)), nil
		case "/be/internal/timestamps/next":
			return metadataResponse(200, `{"timestamp":3}`), nil
		case "/be/api/metadata/commands":
			return metadataResponse(200, `{}`), nil
		}
		t.Fatalf("unexpected path %s", r.URL)
		return nil, nil
	})
	m, j := &HTTPMetadata{Endpoints: p}, &HTTPJournal{Endpoints: p}
	ctx := context.Background()
	if _, err := m.Lookup(ctx, "a&?"); err != nil {
		t.Fatal(err)
	}
	if _, err := j.Get(ctx, "txn"); err != nil {
		t.Fatal(err)
	}
	if stamp, err := m.NextTimestamp(ctx); err != nil || stamp != 3 {
		t.Fatalf("timestamp: %d %v", stamp, err)
	}
	if err := p.Request(ctx, "/api/metadata/commands", map[string]any{"type": "set_leader", "expectedVersion": 1}, nil); err != nil {
		t.Fatal(err)
	}
	if want := []string{"primary.test", "secondary.test", "secondary.test", "secondary.test", "secondary.test"}; !reflect.DeepEqual(hosts, want) {
		t.Fatalf("preference not shared: %v", hosts)
	}
}

func TestMetadataJournalLostRepliesReplayIdenticalOperation(t *testing.T) {
	for _, op := range []string{"begin", "decide", "ack"} {
		t.Run(op, func(t *testing.T) {
			ctx := context.Background()
			r := Record{ID: "same-id", Hash: strings.Repeat("a", 64), Participants: []uint64{1, 2}, Start: 9, Status: "PENDING"}
			var firstBody string
			calls, transitions := 0, 0
			p := replicaPool(t, func(req *http.Request) (*http.Response, error) {
				calls++
				data, _ := io.ReadAll(req.Body)
				if req.URL.Path != "/be/internal/transactions/"+op || req.Method != "POST" {
					t.Fatal(req.URL)
				}
				if calls == 1 {
					firstBody = string(data)
					// The replicated state transition succeeds before its reply is lost.
					transitions++
					if op != "begin" {
						r.Status, r.Commit = "COMMITTED", 10
					}
					if op == "ack" {
						r.Acknowledged = []uint64{1}
					}
					return nil, errors.New("lost reply after durable apply")
				}
				if string(data) != firstBody || req.URL.Host != "secondary.test" {
					t.Fatalf("changed retry: %s %s != %s", req.URL, data, firstBody)
				}
				data, _ = json.Marshal(r)
				return metadataResponse(200, string(data)), nil
			})
			j := &HTTPJournal{Endpoints: p}
			var err error
			var actual Record
			switch op {
			case "begin":
				actual, err = j.Begin(ctx, r.ID, r.Participants, r.Hash)
			case "decide":
				actual, err = j.Decide(ctx, r.ID, "COMMITTED")
			case "ack":
				err = j.Ack(ctx, r.ID, 1)
			}
			if err != nil || calls != 2 || transitions != 1 {
				t.Fatalf("calls=%d transitions=%d error=%v", calls, transitions, err)
			}
			if op != "ack" && (actual.ID != r.ID || actual.Start != r.Start || actual.Commit != r.Commit || actual.Status != r.Status) {
				t.Fatalf("retry changed durable record: %+v", actual)
			}
		})
	}
}

func TestMetadataFailoverDoesNotHideApplicationOrContractErrors(t *testing.T) {
	for _, code := range []int{400, 401, 403, 404, 409, 429, 500, 200} {
		t.Run(http.StatusText(code), func(t *testing.T) {
			calls := 0
			p := replicaPool(t, func(*http.Request) (*http.Response, error) {
				calls++
				return metadataResponse(code, `{"timestamp":1}{}`), nil
			})
			m := &HTTPMetadata{Endpoints: p}
			if _, err := m.NextTimestamp(context.Background()); err == nil || calls != 1 {
				t.Fatalf("error hidden by fallback: calls=%d err=%v", calls, err)
			}
		})
	}
	// A syntactically valid, semantically invalid record also fails closed.
	calls := 0
	p := replicaPool(t, func(*http.Request) (*http.Response, error) {
		calls++
		return metadataResponse(200, `{"timestamp":0}`), nil
	})
	if _, err := (&HTTPMetadata{Endpoints: p}).NextTimestamp(context.Background()); err == nil || calls != 1 {
		t.Fatalf("invalid timestamp hidden: calls=%d err=%v", calls, err)
	}
}

func TestMetadataFailoverOnUnavailableResponses(t *testing.T) {
	for _, code := range []int{502, 503, 504} {
		t.Run(http.StatusText(code), func(t *testing.T) {
			p := replicaPool(t, func(r *http.Request) (*http.Response, error) {
				if r.URL.Host == "primary.test" {
					return metadataResponse(code, `{}`), nil
				}
				return metadataResponse(200, `{"timestamp":7}`), nil
			})
			if stamp, err := (&HTTPMetadata{Endpoints: p}).NextTimestamp(context.Background()); err != nil || stamp != 7 {
				t.Fatalf("fallback failed: %d %v", stamp, err)
			}
		})
	}
}

func TestMetadataTimestampLostReplyCanLeaveGap(t *testing.T) {
	var clock uint64 = 20
	p := replicaPool(t, func(r *http.Request) (*http.Response, error) {
		clock++ // Both endpoints allocate from the same durable cluster counter.
		if r.URL.Host == "primary.test" {
			return nil, errors.New("allocation persisted, reply lost")
		}
		data, _ := json.Marshal(map[string]uint64{"timestamp": clock})
		return metadataResponse(200, string(data)), nil
	})
	m := &HTTPMetadata{Endpoints: p}
	first, err := m.NextTimestamp(context.Background())
	if err != nil || first != 22 {
		t.Fatalf("lost allocation must leave a harmless gap: %d %v", first, err)
	}
	next, err := m.NextTimestamp(context.Background())
	if err != nil || next != 23 {
		t.Fatalf("counter did not advance: %d %v", next, err)
	}
}

func TestMetadataFailoverReservesDeadlineForReplica(t *testing.T) {
	p := replicaPool(t, func(r *http.Request) (*http.Response, error) {
		if r.URL.Host == "primary.test" {
			<-r.Context().Done()
			return nil, r.Context().Err()
		}
		return metadataResponse(200, `{"timestamp":8}`), nil
	})
	ctx, cancel := context.WithTimeout(context.Background(), 300*time.Millisecond)
	defer cancel()
	if stamp, err := (&HTTPMetadata{Endpoints: p}).NextTimestamp(ctx); err != nil || stamp != 8 {
		t.Fatalf("silent primary consumed deadline: %d %v", stamp, err)
	}
}

func TestMetadataFailoverHonorsCancellationAndExhaustion(t *testing.T) {
	calls := 0
	ctx, cancel := context.WithCancel(context.Background())
	p := replicaPool(t, func(*http.Request) (*http.Response, error) {
		calls++
		cancel()
		return nil, context.Canceled
	})
	if _, err := (&HTTPMetadata{Endpoints: p}).NextTimestamp(ctx); !errors.Is(err, context.Canceled) || calls != 1 {
		t.Fatalf("cancellation ignored: calls=%d err=%v", calls, err)
	}
	calls = 0
	p = replicaPool(t, func(*http.Request) (*http.Response, error) {
		calls++
		return metadataResponse(503, `{}`), nil
	})
	r, err := (&HTTPJournal{Endpoints: p}).Get(context.Background(), "unknown")
	var status *MetadataHTTPError
	if calls != 2 || !errors.As(err, &status) || status.Status != 503 || r.Status != "" {
		t.Fatalf("exhaustion guessed decision: %+v calls=%d err=%v", r, calls, err)
	}
}

func TestMetadataReplicaRotationAndConcurrentUse(t *testing.T) {
	var mu sync.Mutex
	failed := "primary.test"
	p := replicaPool(t, func(r *http.Request) (*http.Response, error) {
		mu.Lock()
		defer mu.Unlock()
		if r.URL.Host == failed {
			return nil, errors.New("endpoint down")
		}
		return metadataResponse(200, `{"timestamp":11}`), nil
	})
	m := &HTTPMetadata{Endpoints: p}
	if _, err := m.NextTimestamp(context.Background()); err != nil {
		t.Fatal(err)
	}
	// The preferred replica subsequently fails; the recovered primary is usable.
	mu.Lock()
	failed = "secondary.test"
	mu.Unlock()
	var wg sync.WaitGroup
	for range 20 {
		wg.Add(1)
		go func() {
			defer wg.Done()
			if _, err := m.NextTimestamp(context.Background()); err != nil {
				t.Error(err)
			}
		}()
	}
	wg.Wait()
}

func TestMetadataEndpointConfiguration(t *testing.T) {
	for _, base := range []string{"ftp://host", "http://", "http://host?key=value", "http://host#fragment", "http://user:secret@host", "http://host?"} {
		if _, err := NewMetadataEndpoints("http://valid.test", []string{base}, nil); err == nil {
			t.Fatalf("invalid fallback accepted: %s", base)
		}
	}
	p, err := NewMetadataEndpoints("", []string{" https://replica.test/be/ ", "https://replica.test/be"}, nil)
	if err != nil || len(p.urls) != 1 || p.urls[0] != "https://replica.test/be" {
		t.Fatalf("list-only/deduplication: %+v %v", p, err)
	}
	if _, err := NewMetadataEndpoints("", nil, nil); err == nil {
		t.Fatal("missing endpoints accepted")
	}
	if err := (&MetadataEndpoints{}).Request(context.Background(), "/api/metadata/ranges", nil, nil); err == nil {
		t.Fatal("uninitialized pool reported success")
	}
}
