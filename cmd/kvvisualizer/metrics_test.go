package main

import (
	"net/http/httptest"
	"strings"
	"testing"
)

func TestVisualizerMetricsCaptureAPIErrors(t *testing.T) {
	s := demoFixture(&fakeDemoKV{})
	h := s.handler()
	h.ServeHTTP(httptest.NewRecorder(), httptest.NewRequest("GET", "/api/lookup", nil))
	w := httptest.NewRecorder()
	h.ServeHTTP(w, httptest.NewRequest("GET", "/metrics", nil))
	if w.Code != 200 || !strings.Contains(w.Body.String(), `kv_http_request_duration_seconds_count{code="400",method="GET",route="/api/lookup"} 1`) {
		t.Fatalf("metrics: %d %s", w.Code, w.Body)
	}
}
