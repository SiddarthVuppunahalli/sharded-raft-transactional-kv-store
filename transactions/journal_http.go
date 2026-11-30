package transactions

import (
	"bytes"
	"context"
	"encoding/json"
	"fmt"
	"io"
	"net/http"
	"net/url"
	"strings"
	"time"
)

// HTTPJournal uses the metadata leader-forwarding API. Callers supply deadlines;
// an HTTP timeout is an unknown outcome, not evidence of an aborted decision.
type HTTPJournal struct {
	BaseURL string
	Client  *http.Client
}

func (j *HTTPJournal) request(ctx context.Context, path string, body any, out any) error {
	method := "GET"
	var data io.Reader
	if body != nil {
		encoded, err := json.Marshal(body)
		if err != nil {
			return err
		}
		data = bytes.NewReader(encoded)
		method = "POST"
	}
	req, err := http.NewRequestWithContext(ctx, method, strings.TrimRight(j.BaseURL, "/")+"/internal/transactions"+path, data)
	if err != nil {
		return err
	}
	req.Header.Set("Content-Type", "application/json")
	client := j.Client
	if client == nil {
		client = &http.Client{Timeout: 5 * time.Second}
	}
	response, err := client.Do(req)
	if err != nil {
		return err
	}
	defer response.Body.Close()
	if response.StatusCode != http.StatusOK {
		return fmt.Errorf("metadata transaction API returned %d", response.StatusCode)
	}
	return json.NewDecoder(io.LimitReader(response.Body, 4<<20)).Decode(out)
}
func (j *HTTPJournal) Begin(ctx context.Context, id string, ids []uint64, hash string) (r Record, err error) {
	err = j.request(ctx, "/begin", map[string]any{"txnId": id, "participants": ids, "requestHash": hash}, &r)
	return
}
func (j *HTTPJournal) Decide(ctx context.Context, id, status string) (r Record, err error) {
	err = j.request(ctx, "/decide", map[string]any{"txnId": id, "status": status}, &r)
	return
}
func (j *HTTPJournal) Get(ctx context.Context, id string) (r Record, err error) {
	err = j.request(ctx, "/status?txnId="+url.QueryEscape(id), nil, &r)
	return
}
func (j *HTTPJournal) Outstanding(ctx context.Context) ([]Record, error) {
	var out struct {
		Transactions []Record `json:"transactions"`
	}
	err := j.request(ctx, "", nil, &out)
	return out.Transactions, err
}
func (j *HTTPJournal) Ack(ctx context.Context, id string, rid uint64) error {
	var out Record
	return j.request(ctx, "/ack", map[string]any{"txnId": id, "rangeId": rid}, &out)
}
