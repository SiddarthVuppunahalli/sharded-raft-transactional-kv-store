package transactions

import (
	"context"
	"fmt"
	"net/http"
	"net/url"
)

// HTTPJournal uses the metadata leader-forwarding API. Callers supply deadlines;
// an HTTP timeout is an unknown outcome, not evidence of an aborted decision.
type HTTPJournal struct {
	BaseURL   string
	Client    *http.Client
	Endpoints *MetadataEndpoints // optional shared replica pool; overrides BaseURL/Client
}

func (j *HTTPJournal) request(ctx context.Context, path string, body any, out any) error {
	if j.Endpoints != nil {
		return j.Endpoints.Request(ctx, "/internal/transactions"+path, body, out)
	}
	return metadataRequest(ctx, j.Client, j.BaseURL, "/internal/transactions"+path, body, out)
}
func (j *HTTPJournal) Begin(ctx context.Context, id string, ids []uint64, hash string) (r Record, err error) {
	err = j.request(ctx, "/begin", map[string]any{"txnId": id, "participants": ids, "requestHash": hash}, &r)
	if err == nil {
		err = validateRecord(r)
		if err == nil && (r.ID != id || r.Hash != hash || !sameParticipants(r.Participants, ids)) {
			err = fmt.Errorf("begin response does not match request")
		}
	}
	return
}

func (j *HTTPJournal) BeginOwned(ctx context.Context, id string, ids []uint64, hash, owner string) (r Record, err error) {
	err = j.request(ctx, "/begin", map[string]any{"txnId": id, "participants": ids, "requestHash": hash, "ownerToken": owner}, &r)
	if err == nil {
		err = validateRecord(r)
		if err == nil && (owner == "" || r.ID != id || r.Hash != hash || !sameParticipants(r.Participants, ids) || (r.Status == "PENDING" && r.OwnerToken == "")) {
			err = fmt.Errorf("begin response does not support or match the owned transaction")
		}
	}
	return
}

func (j *HTTPJournal) DecideOwned(ctx context.Context, id, status, owner string) (r Record, err error) {
	err = j.request(ctx, "/decide", map[string]any{"txnId": id, "status": status, "ownerToken": owner}, &r)
	if err == nil {
		err = validateRecord(r)
		if err == nil && (owner == "" || r.ID != id || r.Status != status || r.OwnerToken != owner) {
			err = fmt.Errorf("decision response does not match the owned transaction")
		}
	}
	return
}

func (j *HTTPJournal) Renew(ctx context.Context, id, owner string) (r Record, err error) {
	err = j.request(ctx, "/renew", map[string]any{"txnId": id, "ownerToken": owner}, &r)
	if err == nil {
		err = validateRecord(r)
		if err == nil && (owner == "" || r.ID != id || r.OwnerToken != owner) {
			err = fmt.Errorf("renew response does not match the owned transaction")
		}
	}
	return
}
func (j *HTTPJournal) Decide(ctx context.Context, id, status string) (r Record, err error) {
	err = j.request(ctx, "/decide", map[string]any{"txnId": id, "status": status}, &r)
	if err == nil {
		err = validateRecord(r)
		if err == nil && (r.ID != id || r.Status != status) {
			err = fmt.Errorf("decision response does not match request")
		}
	}
	return
}
func (j *HTTPJournal) Get(ctx context.Context, id string) (r Record, err error) {
	err = j.request(ctx, "/status?txnId="+url.QueryEscape(id), nil, &r)
	if err == nil {
		err = validateRecord(r)
		if err == nil && r.ID != id {
			err = fmt.Errorf("status response has the wrong transaction ID")
		}
	}
	return
}
func (j *HTTPJournal) Outstanding(ctx context.Context) ([]Record, error) {
	var out struct {
		Transactions *[]Record `json:"transactions"`
	}
	err := j.request(ctx, "", nil, &out)
	if err == nil && out.Transactions == nil {
		err = fmt.Errorf("outstanding response is missing transactions array")
	}
	if err == nil {
		for _, r := range *out.Transactions {
			if err = validateRecord(r); err != nil {
				break
			}
		}
	}
	if err != nil {
		return nil, err
	}
	return *out.Transactions, nil
}
func (j *HTTPJournal) Ack(ctx context.Context, id string, rid uint64) error {
	var out Record
	if err := j.request(ctx, "/ack", map[string]any{"txnId": id, "rangeId": rid}, &out); err != nil {
		return err
	}
	if err := validateRecord(out); err != nil {
		return err
	}
	for _, ack := range out.Acknowledged {
		if ack == rid && out.ID == id && out.Status != "PENDING" {
			return nil
		}
	}
	return fmt.Errorf("ack response did not acknowledge the requested participant")
}
