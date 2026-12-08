package main

import (
	"context"
	"fmt"
	"net/http"
	"strconv"
	"time"
	"unicode/utf8"

	"github.com/SiddarthVuppunahalli/sharded-raft-transactional-kv-store/transactions"
)

type replicaStatus struct {
	ID       uint64   `json:"id"`
	StartKey string   `json:"startKey"`
	EndKey   string   `json:"endKey"`
	Replicas []uint64 `json:"replicas"`
	LeaderID uint64   `json:"leaderId"`
	State    string   `json:"state"`
	Term     string   `json:"term"`
	Commit   string   `json:"commitIndex"`
	Applied  string   `json:"appliedIndex"`
}
type metadataPeerStatus struct {
	URL     string `json:"url"`
	Serving bool   `json:"serving"`
	Error   string `json:"error,omitempty"`
}

func (s *demoServer) lookup(w http.ResponseWriter, r *http.Request) {
	key := r.URL.Query().Get("key")
	if key == "" || len(key) > 256 || !utf8.ValidString(key) {
		respond(w, 400, map[string]string{"error": "enter a UTF-8 key from 1 to 256 bytes"})
		return
	}
	value, err := s.metadata.Lookup(r.Context(), key)
	if err != nil {
		respond(w, 503, map[string]any{"error": err.Error(), "key": key})
		return
	}
	respond(w, 200, map[string]any{"key": key, "version": strconv.FormatUint(value.Version, 10), "range": value.Range, "observedAt": time.Now().UTC().Format(time.RFC3339)})
}

type timestampClock interface {
	NextTimestamp(context.Context) (uint64, error)
}
type timestampReader interface {
	ReadSnapshot(context.Context, uint64, string, uint64) (transactions.ReadResult, error)
}
type heldSnapshot struct {
	Timestamp uint64
	Bindings  [2]transactions.RangeBinding
	Created   time.Time
}
type snapshotValue struct {
	Key   string `json:"key"`
	Found bool   `json:"found"`
	Value string `json:"value"`
}

// readHeld always re-reads the database at the original metadata-issued timestamp.
// Displaying cached capture values would not demonstrate MVCC version retention.
func (s *demoServer) readHeld(ctx context.Context, held heldSnapshot) ([2]snapshotValue, error) {
	var values [2]snapshotValue
	if s.reader == nil {
		return values, fmt.Errorf("timestamp reader is unavailable")
	}
	for i, key := range accountKeys {
		route, err := s.metadata.Lookup(ctx, key)
		if err != nil {
			return values, err
		}
		if !transactions.SameRangeBindings([]transactions.RangeBinding{held.Bindings[i]}, []transactions.RangeBinding{route.Range.Binding()}) {
			return values, fmt.Errorf("range topology changed since capture; capture a new snapshot")
		}
		if hints, ok := s.reader.(interface{ SetLeader(uint64, uint64) }); ok {
			hints.SetLeader(route.Range.ID, route.Range.LeaderID)
		}
		read, err := s.reader.ReadSnapshot(ctx, held.Bindings[i].ID, key, held.Timestamp)
		if err != nil {
			return values, err
		}
		if len(read.Blocking) != 0 {
			return values, fmt.Errorf("snapshot contains unresolved intents")
		}
		values[i] = snapshotValue{Key: key, Found: read.Value.Found, Value: string(read.Value.Value)}
	}
	return values, nil
}

func (s *demoServer) newHeld(ctx context.Context) (heldSnapshot, error) {
	var held heldSnapshot
	if s.clock == nil {
		return held, fmt.Errorf("timestamp allocator is unavailable")
	}
	// Resolve both physical ranges, then issue one shared timestamp. Reads on
	// either side of a concurrent commit still use this same snapshot boundary.
	for i, key := range accountKeys {
		route, err := s.metadata.Lookup(ctx, key)
		if err != nil {
			return held, err
		}
		held.Bindings[i] = route.Range.Binding()
	}
	stamp, err := s.clock.NextTimestamp(ctx)
	if err != nil {
		return held, err
	}
	if stamp == 0 {
		return held, fmt.Errorf("timestamp allocator returned zero")
	}
	held.Timestamp, held.Created = stamp, time.Now()
	return held, nil
}

func (s *demoServer) captureSnapshot(w http.ResponseWriter, r *http.Request) {
	var body struct{}
	if !decode(w, r, &body) {
		return
	}
	held, err := s.newHeld(r.Context())
	if err != nil {
		respond(w, 503, map[string]string{"error": err.Error()})
		return
	}
	values, err := s.readHeld(r.Context(), held)
	if err != nil {
		respond(w, 503, map[string]string{"error": err.Error()})
		return
	}
	id, err := transactions.NewID()
	if err != nil {
		respond(w, 500, map[string]string{"error": "could not create snapshot handle"})
		return
	}
	s.snapshotMu.Lock()
	if s.snapshots == nil {
		s.snapshots = map[string]heldSnapshot{}
	}
	for key, value := range s.snapshots {
		if time.Since(value.Created) > 15*time.Minute {
			delete(s.snapshots, key)
		}
	}
	if len(s.snapshots) >= 16 {
		var oldest string
		for key, value := range s.snapshots {
			if oldest == "" || value.Created.Before(s.snapshots[oldest].Created) {
				oldest = key
			}
		}
		delete(s.snapshots, oldest)
	}
	s.snapshots[id] = held
	s.snapshotMu.Unlock()
	respond(w, 200, map[string]any{"id": id, "timestamp": strconv.FormatUint(held.Timestamp, 10), "values": values, "capturedAt": held.Created.UTC().Format(time.RFC3339), "expiresInSeconds": 900})
}

func (s *demoServer) compareSnapshot(w http.ResponseWriter, r *http.Request) {
	s.snapshotMu.Lock()
	held, ok := s.snapshots[r.PathValue("id")]
	if ok && time.Since(held.Created) > 15*time.Minute {
		delete(s.snapshots, r.PathValue("id"))
		ok = false
	}
	s.snapshotMu.Unlock()
	if !ok {
		respond(w, 404, map[string]string{"error": "snapshot handle expired or adapter restarted; capture a new snapshot"})
		return
	}
	old, err := s.readHeld(r.Context(), held)
	if err != nil {
		respond(w, 503, map[string]string{"error": err.Error()})
		return
	}
	latest, err := s.newHeld(r.Context())
	if err != nil {
		respond(w, 503, map[string]string{"error": err.Error()})
		return
	}
	if latest.Timestamp <= held.Timestamp {
		respond(w, 503, map[string]string{"error": "metadata timestamp did not advance beyond the captured snapshot"})
		return
	}
	current, err := s.readHeld(r.Context(), latest)
	if err != nil {
		respond(w, 503, map[string]string{"error": err.Error()})
		return
	}
	respond(w, 200, map[string]any{"id": r.PathValue("id"), "snapshotTimestamp": strconv.FormatUint(held.Timestamp, 10), "snapshotValues": old, "latestTimestamp": strconv.FormatUint(latest.Timestamp, 10), "latestValues": current, "observedAt": time.Now().UTC().Format(time.RFC3339)})
}
