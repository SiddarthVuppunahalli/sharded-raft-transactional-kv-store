package main

import (
	"context"
	"encoding/json"
	"fmt"
	"io"
	"net/http"
	"net/url"
	"sort"
	"strings"
	"sync"
	"time"

	"github.com/SiddarthVuppunahalli/sharded-raft-transactional-kv-store/transactions"
)

var traceSlots = make(chan struct{}, 16)

func parseTraceURLs(raw string) ([]string, error) {
	var urls []string
	for _, item := range strings.Split(raw, ",") {
		item = strings.TrimRight(strings.TrimSpace(item), "/")
		u, err := url.Parse(item)
		if err != nil || u.Host == "" || (u.Scheme != "http" && u.Scheme != "https") || u.User != nil || u.RawQuery != "" || u.ForceQuery || u.Fragment != "" {
			return nil, fmt.Errorf("node-http-urls must contain HTTP(S) base URLs without credentials, query or fragment")
		}
		urls = append(urls, item)
	}
	if len(urls) > 16 {
		return nil, fmt.Errorf("at most 16 trace endpoints are supported")
	}
	return urls, nil
}

type traceSource struct {
	URL       string `json:"url"`
	Available bool   `json:"available"`
	Truncated bool   `json:"truncated"`
	Instance  string `json:"instance,omitempty"`
	batch     transactions.TraceBatch
}

func (s *demoServer) traceRound(ctx context.Context, id string) []traceSource {
	sources := make([]traceSource, len(s.traceURLs))
	var wg sync.WaitGroup
	for i, base := range s.traceURLs {
		wg.Add(1)
		go func(i int, base string) {
			defer wg.Done()
			source := traceSource{URL: base}
			defer func() { sources[i] = source }()
			request, err := http.NewRequestWithContext(ctx, "GET", base+"/_debug/transactions/events?id="+url.QueryEscape(id), nil)
			if err != nil {
				return
			}
			client := s.traceClient
			if client == nil {
				client = &http.Client{Timeout: 900 * time.Millisecond}
			}
			response, err := client.Do(request)
			if err != nil {
				return
			}
			defer response.Body.Close()
			if response.StatusCode != 200 {
				return
			}
			if err = json.NewDecoder(io.LimitReader(response.Body, 1<<20)).Decode(&source.batch); err != nil || source.batch.Instance == "" {
				return
			}
			for _, event := range source.batch.Events {
				if event.TransactionID != id || event.Instance != source.batch.Instance || event.ID == "" || event.NodeID == 0 || event.Time.IsZero() {
					return
				}
			}
			source.Available, source.Truncated, source.Instance = true, source.batch.Truncated, source.batch.Instance
		}(i, base)
	}
	wg.Wait()
	return sources
}

// SSE reconnects every 20s, within the adapter's 22s request / 30s write limits.
// Browser event IDs deduplicate replay. Polling reads only ephemeral trace rings.
func (s *demoServer) trace(w http.ResponseWriter, r *http.Request) {
	id := r.URL.Query().Get("id")
	if !transactions.TraceID(id) {
		respond(w, 400, map[string]string{"error": "invalid demo transaction ID"})
		return
	}
	flusher, ok := w.(http.Flusher)
	if !ok {
		respond(w, 500, map[string]string{"error": "streaming unavailable"})
		return
	}
	select {
	case traceSlots <- struct{}{}:
		defer func() { <-traceSlots }()
	default:
		respond(w, 429, map[string]string{"error": "too many trace streams"})
		return
	}
	w.Header().Set("Content-Type", "text/event-stream")
	w.Header().Set("Cache-Control", "no-store")
	w.Header().Set("X-Accel-Buffering", "no")
	_, _ = io.WriteString(w, "retry: 1500\n\n")
	flusher.Flush()
	ctx, cancel := context.WithTimeout(r.Context(), 20*time.Second)
	defer cancel()
	seen := map[string]bool{}
	lastStatus := ""
	write := func(kind string, value any) bool {
		data, err := json.Marshal(value)
		if err != nil {
			return false
		}
		_, err = fmt.Fprintf(w, "event: %s\ndata: %s\n\n", kind, data)
		flusher.Flush()
		return err == nil
	}
	for ctx.Err() == nil {
		sources := s.traceRound(ctx, id)
		if ctx.Err() != nil {
			return
		}
		status, _ := json.Marshal(sources)
		if string(status) != lastStatus {
			if !write("sources", sources) {
				return
			}
			lastStatus = string(status)
		}
		var events []transactions.TraceEvent
		for _, source := range sources {
			if !source.Available {
				continue
			}
			for _, event := range source.batch.Events {
				if !seen[event.ID] {
					events = append(events, event)
				}
			}
		}
		// Best-effort display order within a poll; no synchronized-clock claim.
		sort.SliceStable(events, func(i, j int) bool {
			if events[i].Instance == events[j].Instance {
				return events[i].Sequence < events[j].Sequence
			}
			return events[i].Time.Before(events[j].Time)
		})
		for _, event := range events {
			if seen[event.ID] {
				continue
			}
			if len(seen) >= 8192 {
				write("capture-limit", map[string]string{"message": "Stream capture limit reached; capture is partial"})
				return
			}
			seen[event.ID] = true
			if !write("trace", event) {
				return
			}
		}
		timer := time.NewTimer(400 * time.Millisecond)
		select {
		case <-ctx.Done():
			timer.Stop()
			return
		case <-timer.C:
		}
		if _, err := io.WriteString(w, ": heartbeat\n\n"); err != nil {
			return
		}
		flusher.Flush()
	}
}
