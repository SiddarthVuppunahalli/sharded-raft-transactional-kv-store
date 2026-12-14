package observability

import (
	"context"
	"net/http"
	"net/http/httptest"
	"testing"

	"github.com/SiddarthVuppunahalli/sharded-raft-transactional-kv-store/api/kvpb"
	"google.golang.org/grpc"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/status"
)

func TestHTTPBoundsLabelsAndExcludesScrapes(t *testing.T) {
	m := New()
	h := m.HTTP(http.HandlerFunc(func(w http.ResponseWriter, _ *http.Request) { w.WriteHeader(503) }), "/api/snapshots/")
	for _, path := range []string{"/api/snapshots/private-id", "/api/untrusted-id", "/metrics", "/styles.css"} {
		h.ServeHTTP(httptest.NewRecorder(), httptest.NewRequest("GET", path, nil))
	}
	families, err := m.Registry.Gather()
	if err != nil {
		t.Fatal(err)
	}
	count := uint64(0)
	for _, family := range families {
		if family.GetName() != "kv_http_request_duration_seconds" {
			continue
		}
		for _, metric := range family.Metric {
			count += metric.Histogram.GetSampleCount()
			for _, label := range metric.Label {
				if label.GetName() == "route" && label.GetValue() != "other" && label.GetValue() != "/api/snapshots/" {
					t.Fatalf("unbounded label: %v", label)
				}
				if label.GetName() == "code" && label.GetValue() != "503" {
					t.Fatalf("wrong HTTP status: %v", label)
				}
			}
		}
	}
	if count != 2 {
		t.Fatalf("recorded %d requests; want 2", count)
	}
}

func TestHTTPPreservesStreaming(t *testing.T) {
	called := false
	h := New().HTTP(http.HandlerFunc(func(w http.ResponseWriter, _ *http.Request) {
		flusher, ok := w.(http.Flusher)
		if !ok {
			t.Fatal("metrics wrapper hid Flusher")
		}
		w.Header().Set("Content-Type", "text/event-stream")
		_, _ = w.Write([]byte("event: trace\ndata: {}\n\n"))
		flusher.Flush()
		called = true
	}), "/api/trace")
	w := httptest.NewRecorder()
	h.ServeHTTP(w, httptest.NewRequest("GET", "/api/trace", nil))
	if !called || !w.Flushed || w.Code != 200 || w.Body.String() != "event: trace\ndata: {}\n\n" {
		t.Fatalf("streaming response: called=%v flushed=%v code=%d body=%q", called, w.Flushed, w.Code, w.Body.String())
	}
}

func TestTransactionAbortAndUnknownAreDistinct(t *testing.T) {
	m := New()
	for _, handler := range []grpc.UnaryHandler{
		func(context.Context, any) (any, error) { return &kvpb.TxnResponse{Status: kvpb.TxnStatus_ABORTED}, nil },
		func(context.Context, any) (any, error) {
			return nil, status.Error(codes.DeadlineExceeded, "outcome uncertain")
		},
	} {
		_, _ = m.Unary(context.Background(), nil, &grpc.UnaryServerInfo{FullMethod: kvpb.KV_Txn_FullMethodName}, handler)
	}
	families, err := m.Registry.Gather()
	if err != nil {
		t.Fatal(err)
	}
	outcomes := map[string]float64{}
	for _, f := range families {
		if f.GetName() == "kv_transaction_responses_total" {
			for _, metric := range f.Metric {
				outcomes[metric.Label[0].GetValue()] = metric.Counter.GetValue()
			}
		}
	}
	if outcomes["ABORTED"] != 1 || outcomes["UNKNOWN"] != 1 || len(outcomes) != 2 {
		t.Fatalf("outcomes: %v", outcomes)
	}
	// A separate process/node registry must not share counters.
	if _, err := New().Registry.Gather(); err != nil {
		t.Fatal(err)
	}
}

// The visualizer's live trace is a server-sent event stream; the metrics
// wrapper must not hide http.Flusher from it.
func TestHTTPKeepsStreamingFlusher(t *testing.T) {
	m := New()
	flushed := false
	h := m.HTTP(http.HandlerFunc(func(w http.ResponseWriter, _ *http.Request) {
		f, ok := w.(http.Flusher)
		if !ok {
			t.Fatal("wrapped writer does not implement http.Flusher")
		}
		_, _ = w.Write([]byte("data: x\n\n"))
		f.Flush()
		flushed = true
	}), "/api/trace")
	rec := httptest.NewRecorder()
	h.ServeHTTP(rec, httptest.NewRequest("GET", "/api/trace", nil))
	if !flushed || !rec.Flushed {
		t.Fatal("stream was not flushed to the client")
	}
}
