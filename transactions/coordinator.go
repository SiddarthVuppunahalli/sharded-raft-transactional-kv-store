package transactions

import (
	"context"
	"crypto/sha256"
	"encoding/hex"
	"encoding/json"
	"errors"
	"fmt"
	"sort"
	"sync"
)

// Record is authoritative only after the metadata Raft command commits.
type Record struct {
	ID           string   `json:"txnId"`
	Hash         string   `json:"requestHash"`
	Participants []uint64 `json:"participants"`
	Acknowledged []uint64 `json:"acknowledged"`
	Start        uint64   `json:"startTimestamp"`
	Commit       uint64   `json:"commitTimestamp"`
	Status       string   `json:"status"`
}

type Journal interface {
	Begin(context.Context, string, []uint64, string) (Record, error)
	Decide(context.Context, string, string) (Record, error)
	Get(context.Context, string) (Record, error)
	Outstanding(context.Context) ([]Record, error)
	Ack(context.Context, string, uint64) error
}

// Participant implementations must use the range's replicated durable state,
// not a coordinator-local map. Routing must refresh after NOT_LEADER.
type Participant interface {
	Prepare(context.Context, uint64, Intent) error
	Finish(context.Context, uint64, string, string, uint64) error
}

type Coordinator struct {
	Journal     Journal
	Participant Participant
}

// Commit journals the full participant set before sending any prepare. Every
// uncertain metadata write is resolved by querying the journal, never by guessing.
// This low-level protocol is not the public snapshot-read Txn handler yet.
func (c *Coordinator) Commit(ctx context.Context, id string, requests map[uint64]Intent) (Record, error) {
	if id == "" || len(requests) == 0 {
		return Record{}, fmt.Errorf("transaction ID and participants required")
	}
	ids := make([]uint64, 0, len(requests))
	for rid := range requests {
		if rid == 0 {
			return Record{}, fmt.Errorf("invalid range ID")
		}
		ids = append(ids, rid)
	}
	sort.Slice(ids, func(i, j int) bool { return ids[i] < ids[j] })
	// Start and ID are assigned by the journal/coordinator, not by the caller.
	normalized := map[uint64]Intent{}
	for _, rid := range ids {
		in := requests[rid]
		in.ID = id
		in.Start = 0
		normalized[rid] = in
	}
	wire, err := json.Marshal(normalized)
	if err != nil {
		return Record{}, err
	}
	sum := sha256.Sum256(wire)
	record, err := c.Journal.Begin(ctx, id, ids, hex.EncodeToString(sum[:]))
	if err != nil {
		return Record{}, err
	}
	return c.CommitBegun(ctx, record, normalized)
}

// CommitBegun continues an already journaled request. The caller binds the
// original request hash in Begin before reading/preparing.
func (c *Coordinator) CommitBegun(ctx context.Context, record Record, requests map[uint64]Intent) (Record, error) {
	ids := make([]uint64, 0, len(requests))
	for id := range requests {
		ids = append(ids, id)
	}
	if record.ID == "" || record.Start == 0 || !sameParticipants(ids, record.Participants) {
		return Record{}, fmt.Errorf("participant request does not match begun transaction")
	}
	if record.Status != "PENDING" {
		return record, c.deliver(ctx, record)
	}
	decision := "COMMITTED"
	var wg sync.WaitGroup
	var mu sync.Mutex
	for _, rid := range ids {
		rid := rid
		wg.Add(1)
		go func() {
			defer wg.Done()
			in := requests[rid]
			in.ID, in.Start = record.ID, record.Start
			if err := c.Participant.Prepare(ctx, rid, in); err != nil {
				mu.Lock()
				decision = "ABORTED"
				mu.Unlock()
			}
		}()
	}
	wg.Wait()
	id := record.ID
	record, err := c.Journal.Decide(ctx, id, decision)
	if err != nil {
		record, err = c.Journal.Get(ctx, id)
		if err != nil {
			return Record{}, err
		}
		if record.Status == "PENDING" {
			return record, fmt.Errorf("decision outcome unresolved; recovery required")
		}
	}
	return record, c.deliver(ctx, record)
}

func (c *Coordinator) deliver(ctx context.Context, r Record) error {
	if r.Status != "COMMITTED" && r.Status != "ABORTED" {
		return fmt.Errorf("cannot deliver an unknown decision")
	}
	acked := map[uint64]bool{}
	for _, id := range r.Acknowledged {
		acked[id] = true
	}
	var failures []error
	for _, rid := range r.Participants {
		if acked[rid] {
			continue
		}
		if err := c.Participant.Finish(ctx, rid, r.ID, r.Status, r.Commit); err != nil {
			failures = append(failures, err)
			continue
		}
		if err := c.Journal.Ack(ctx, r.ID, rid); err != nil {
			failures = append(failures, err)
		}
	}
	return errors.Join(failures...)
}

// Recover replays terminal decisions. Pending records are left alone because an
// active coordinator may still be preparing. An ownership/lease protocol is
// required before automatically aborting abandoned pending transactions.
func (c *Coordinator) Recover(ctx context.Context) error {
	records, err := c.Journal.Outstanding(ctx)
	if err != nil {
		return err
	}
	var failures []error
	for _, r := range records {
		if r.Status == "PENDING" {
			continue
		}
		if err := c.deliver(ctx, r); err != nil {
			failures = append(failures, err)
		}
	}
	return errors.Join(failures...)
}
