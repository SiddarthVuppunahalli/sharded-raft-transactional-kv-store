package main

import (
	"context"
	"encoding/json"
	"io"
	"net/http"
	"net/http/httptest"
	"strings"
	"testing"

	"github.com/SiddarthVuppunahalli/sharded-raft-transactional-kv-store/transactions"
)

type traceTransport func(*http.Request) (*http.Response, error)

func (f traceTransport) RoundTrip(r *http.Request) (*http.Response, error) { return f(r) }

type cancelTraceWriter struct {
	*httptest.ResponseRecorder
	cancel context.CancelFunc
}

func (w cancelTraceWriter) Write(data []byte) (int, error) {
	n, err := w.ResponseRecorder.Write(data)
	if strings.Contains(string(data), "event: trace\n") {
		w.cancel()
	}
	return n, err
}

func TestTraceStreamCorrelatesRequestsAndReportsUnavailableSources(t *testing.T) {
	log := transactions.NewTraceLog("actual-node", 2, 16)
	log.Emit(transactions.TraceEvent{TransactionID: "viz-target", Kind: "prepare_applied", RangeID: 1})
	log.Emit(transactions.TraceEvent{TransactionID: "viz-other", Kind: "prepare_applied", RangeID: 1})
	s := &demoServer{traceURLs: []string{"http://node2", "http://down"}, traceClient: &http.Client{Transport: traceTransport(func(r *http.Request) (*http.Response, error) {
		if r.URL.Host == "down" {
			return &http.Response{StatusCode: 404, Body: io.NopCloser(strings.NewReader("")), Header: make(http.Header)}, nil
		}
		data, _ := json.Marshal(log.Read(r.URL.Query().Get("id")))
		return &http.Response{StatusCode: 200, Body: io.NopCloser(strings.NewReader(string(data))), Header: make(http.Header)}, nil
	})}}
	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()
	w := cancelTraceWriter{httptest.NewRecorder(), cancel}
	s.trace(w, httptest.NewRequest("GET", "/api/trace?id=viz-target", nil).WithContext(ctx))
	body := w.Body.String()
	if w.Header().Get("Content-Type") != "text/event-stream" || !strings.Contains(body, "event: trace\n") || !strings.Contains(body, "prepare_applied") || strings.Contains(body, "viz-other") || !strings.Contains(body, `"available":false`) {
		t.Fatal(body)
	}
}

func TestTraceURLConfigurationAndRequestValidation(t *testing.T) {
	for _, base := range []string{"", "file:///tmp", "http://user:password@host", "http://host?x=1"} {
		if _, err := parseTraceURLs(base); err == nil {
			t.Fatal("invalid source accepted", base)
		}
	}
	if urls, err := parseTraceURLs("http://kv1:8080, https://kv2/api/"); err != nil || len(urls) != 2 {
		t.Fatal(urls, err)
	}
	w := httptest.NewRecorder()
	(&demoServer{}).trace(w, httptest.NewRequest("GET", "/api/trace?id=ordinary", nil))
	if w.Code != 400 {
		t.Fatal("ordinary IDs should not open a stream")
	}
}
