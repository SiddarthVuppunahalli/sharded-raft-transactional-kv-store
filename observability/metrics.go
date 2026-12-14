// Package observability provides process-local metrics without global registration.
package observability

import (
	"context"
	"net/http"
	"strconv"
	"strings"
	"time"

	"github.com/prometheus/client_golang/prometheus"
	"github.com/prometheus/client_golang/prometheus/promhttp"
	"google.golang.org/grpc"
	"google.golang.org/grpc/status"

	"github.com/SiddarthVuppunahalli/sharded-raft-transactional-kv-store/api/kvpb"
)

type Metrics struct {
	Registry    *prometheus.Registry
	httpLatency *prometheus.HistogramVec
	rpcLatency  *prometheus.HistogramVec
	outcomes    *prometheus.CounterVec
}

func New() *Metrics {
	m := &Metrics{
		Registry:    prometheus.NewRegistry(),
		httpLatency: prometheus.NewHistogramVec(prometheus.HistogramOpts{Name: "kv_http_request_duration_seconds", Help: "HTTP request duration, excluding metrics and static assets.", Buckets: prometheus.ExponentialBuckets(0.005, 2, 14)}, []string{"method", "route", "code"}),
		rpcLatency:  prometheus.NewHistogramVec(prometheus.HistogramOpts{Name: "kv_grpc_request_duration_seconds", Help: "Unary RPC duration including failed attempts.", Buckets: prometheus.ExponentialBuckets(0.005, 2, 14)}, []string{"method", "code"}),
		outcomes:    prometheus.NewCounterVec(prometheus.CounterOpts{Name: "kv_transaction_responses_total", Help: "Public Txn responses by outcome; includes reads and retries, not unique transactions."}, []string{"outcome"}),
	}
	m.Registry.MustRegister(m.httpLatency, m.rpcLatency, m.outcomes, prometheus.NewGoCollector(), prometheus.NewProcessCollector(prometheus.ProcessCollectorOpts{}))
	return m
}

func (m *Metrics) Handler() http.Handler {
	return promhttp.HandlerFor(m.Registry, promhttp.HandlerOpts{})
}

type responseWriter struct {
	http.ResponseWriter
	code int
}

// Keep streaming support when the underlying writer can flush. Embedding only
// ResponseWriter hides optional interfaces such as http.Flusher.
type flushingResponseWriter struct {
	*responseWriter
	flusher http.Flusher
}

func (w *flushingResponseWriter) Flush() { w.flusher.Flush() }

func (w *responseWriter) WriteHeader(code int) {
	if w.code == 0 {
		w.code = code
		w.ResponseWriter.WriteHeader(code)
	}
}
func (w *responseWriter) Write(b []byte) (int, error) {
	if w.code == 0 {
		w.WriteHeader(http.StatusOK)
	}
	return w.ResponseWriter.Write(b)
}

// Flush keeps streaming responses (the visualizer's live trace) working
// through the wrapper.
func (w *responseWriter) Flush() {
	if f, ok := w.ResponseWriter.(http.Flusher); ok {
		if w.code == 0 {
			w.WriteHeader(http.StatusOK)
		}
		f.Flush()
	}
}

// Unwrap lets http.ResponseController reach the underlying writer.
func (w *responseWriter) Unwrap() http.ResponseWriter { return w.ResponseWriter }

// HTTP uses an allowlist to avoid labels containing keys, IDs or arbitrary paths.
func (m *Metrics) HTTP(next http.Handler, routes ...string) http.Handler {
	return http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		if r.URL.Path == "/metrics" {
			next.ServeHTTP(w, r)
			return
		}
		route := "other"
		for _, candidate := range routes {
			if r.URL.Path == candidate || (strings.HasSuffix(candidate, "/") && strings.HasPrefix(r.URL.Path, candidate)) {
				route = candidate
				break
			}
		}
		if route == "other" && !strings.HasPrefix(r.URL.Path, "/api/") && !strings.HasPrefix(r.URL.Path, "/_range/") {
			next.ServeHTTP(w, r)
			return
		}
		start := time.Now()
		out := &responseWriter{ResponseWriter: w}
		var measured http.ResponseWriter = out
		if flusher, ok := w.(http.Flusher); ok {
			measured = &flushingResponseWriter{responseWriter: out, flusher: flusher}
		}
		next.ServeHTTP(measured, r)
		if out.code == 0 {
			out.code = http.StatusOK
		}
		method := r.Method
		switch method {
		case "GET", "HEAD", "POST", "PUT", "PATCH", "DELETE", "OPTIONS":
		default:
			method = "other"
		}
		m.httpLatency.WithLabelValues(method, route, strconv.Itoa(out.code)).Observe(time.Since(start).Seconds())
	})
}

func (m *Metrics) Unary(ctx context.Context, req any, info *grpc.UnaryServerInfo, handler grpc.UnaryHandler) (any, error) {
	start := time.Now()
	response, err := handler(ctx, req)
	m.rpcLatency.WithLabelValues(info.FullMethod, status.Code(err).String()).Observe(time.Since(start).Seconds())
	if info.FullMethod == kvpb.KV_Txn_FullMethodName {
		outcome := "UNKNOWN"
		if result, ok := response.(*kvpb.TxnResponse); err == nil && ok && result != nil {
			outcome = result.Status.String()
		}
		m.outcomes.WithLabelValues(outcome).Inc()
	}
	return response, err
}
