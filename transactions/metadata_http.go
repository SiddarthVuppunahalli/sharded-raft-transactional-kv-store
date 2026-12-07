package transactions

import (
	"bytes"
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"net/http"
	"net/url"
	"strings"
	"time"
)

var ErrNoRangeLeader = errors.New("metadata range has no known leader")

type MetadataHTTPError struct{ Status int }

func (e *MetadataHTTPError) Error() string {
	return fmt.Sprintf("metadata API returned HTTP %d", e.Status)
}

// HTTPMetadata and HTTPJournal share the same service base, including /be when
// deployed behind the teammate's reverse proxy. No request uses the live service
// unless a caller explicitly configures that base URL.
type HTTPMetadata struct {
	BaseURL   string
	Client    *http.Client
	Endpoints *MetadataEndpoints // optional shared replica pool; overrides BaseURL/Client
}

type MetadataRange struct {
	ID         uint64   `json:"id"`
	StartKey   string   `json:"startKey"`
	EndKey     string   `json:"endKey"`
	ReplicaIDs []uint64 `json:"replicaIds"`
	LeaderID   uint64   `json:"leaderId"`
}

type Route struct {
	Version uint64        `json:"version"`
	Range   MetadataRange `json:"range"`
}

func metadataRequest(ctx context.Context, client *http.Client, base, path string, body, out any) error {
	if !validMetadataURL(base) {
		return fmt.Errorf("metadata base URL must be HTTP(S) without query or fragment")
	}
	method := http.MethodGet
	var reader io.Reader
	if body != nil {
		data, err := json.Marshal(body)
		if err != nil {
			return err
		}
		reader, method = bytes.NewReader(data), http.MethodPost
	}
	req, err := http.NewRequestWithContext(ctx, method, strings.TrimRight(base, "/")+path, reader)
	if err != nil {
		return err
	}
	req.Header.Set("Content-Type", "application/json")
	if client == nil {
		client = &http.Client{Timeout: 5 * time.Second}
	}
	response, err := client.Do(req)
	if err != nil {
		return &metadataTransportError{err}
	}
	defer response.Body.Close()
	if response.StatusCode != http.StatusOK {
		return &MetadataHTTPError{Status: response.StatusCode}
	}
	data, err := io.ReadAll(io.LimitReader(response.Body, (4<<20)+1))
	if err != nil {
		return &metadataTransportError{err}
	}
	if len(data) > 4<<20 {
		return fmt.Errorf("metadata response exceeds 4 MiB")
	}
	if out == nil {
		return nil
	}
	return json.Unmarshal(data, out)
}

func (m *HTTPMetadata) request(ctx context.Context, path string, body, out any) error {
	if m.Endpoints != nil {
		return m.Endpoints.Request(ctx, path, body, out)
	}
	return metadataRequest(ctx, m.Client, m.BaseURL, path, body, out)
}

func (m *HTTPMetadata) NextTimestamp(ctx context.Context) (uint64, error) {
	var out struct {
		Timestamp uint64 `json:"timestamp"`
	}
	if err := m.request(ctx, "/internal/timestamps/next", struct{}{}, &out); err != nil {
		return 0, err
	}
	if out.Timestamp == 0 {
		return 0, fmt.Errorf("metadata returned a zero timestamp")
	}
	return out.Timestamp, nil
}

func (m *HTTPMetadata) Lookup(ctx context.Context, key string) (Route, error) {
	var route Route
	if err := m.request(ctx, "/api/metadata/lookup?key="+url.QueryEscape(key), nil, &route); err != nil {
		return route, err
	}
	r := route.Range
	if r.ID == 0 || len(r.ReplicaIDs) == 0 || (r.EndKey != "" && r.StartKey >= r.EndKey) || key < r.StartKey || (r.EndKey != "" && key >= r.EndKey) {
		return route, fmt.Errorf("invalid metadata range descriptor")
	}
	seen, leader := map[uint64]bool{}, false
	for _, id := range r.ReplicaIDs {
		if id == 0 || seen[id] {
			return route, fmt.Errorf("invalid replica set")
		}
		seen[id], leader = true, leader || id == r.LeaderID
	}
	if r.LeaderID == 0 {
		return route, ErrNoRangeLeader
	}
	if !leader {
		return route, fmt.Errorf("range leader is not a replica")
	}
	return route, nil
}
