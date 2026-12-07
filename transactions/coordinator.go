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
	"time"
)

// Record is authoritative only after the metadata Raft command commits.
type Record struct {
	ID                string         `json:"txnId"`
	Hash              string         `json:"requestHash"`
	Participants      []uint64       `json:"participants"`
	Acknowledged      []uint64       `json:"acknowledged"`
	Start             uint64         `json:"startTimestamp"`
	Commit            uint64         `json:"commitTimestamp"`
	Status            string         `json:"status"`
	OwnerToken        string         `json:"ownerToken,omitempty"`
	LeaseExpires      uint64         `json:"leaseExpiresAtTick,omitempty"`
	ParticipantRanges []RangeBinding `json:"participantRanges,omitempty"`
}

// LeasedJournal extends the baseline contract without silently upgrading legacy
// PENDING records. Metadata alone advances lease ticks and journals expiry aborts.
type LeasedJournal interface {
	Journal
	BeginOwned(context.Context, string, []uint64, string, string) (Record, error)
	DecideOwned(context.Context, string, string, string) (Record, error)
	Renew(context.Context, string, string) (Record, error)
}

var ErrOwnerBusy = errors.New("transaction is pending under another coordinator owner")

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
	Observe           func(TraceEvent) // optional synchronous in-memory sink; must not perform I/O
	Journal           Journal
	Participant       Participant
	OwnerToken        string         // opt-in; unique to this coordinator process incarnation
	RenewInterval     time.Duration  // zero = five seconds; configure before use
	ParticipantRanges []RangeBinding // optional immutable descriptors bound at Begin
}

func (c *Coordinator) Begin(ctx context.Context, id string, ids []uint64, hash string) (record Record, err error) {
	defer func() {
		if err == nil {
			c.trace(id, "begin_confirmed", 0, record.Status)
		}
	}()
	if len(c.ParticipantRanges) > 0 {
		j, ok := c.Journal.(RoutedJournal)
		if !ok {
			return Record{}, fmt.Errorf("journal does not support topology bindings")
		}
		r, err := j.BeginRouted(ctx, id, ids, hash, c.OwnerToken, c.ParticipantRanges)
		if err == nil && r.Status == "PENDING" && r.OwnerToken != c.OwnerToken {
			err = ErrOwnerBusy
		}
		return r, err
	}
	if c.OwnerToken == "" {
		return c.Journal.Begin(ctx, id, ids, hash)
	}
	j, ok := c.Journal.(LeasedJournal)
	if !ok {
		return Record{}, fmt.Errorf("journal does not support coordinator leases")
	}
	r, err := j.BeginOwned(ctx, id, ids, hash, c.OwnerToken)
	if err == nil && r.Status == "PENDING" && r.OwnerToken != c.OwnerToken {
		err = ErrOwnerBusy
	}
	return r, err
}

// Commit journals the full participant set before sending any prepare. Every
// uncertain metadata write is resolved by querying the journal, never by guessing.
// The public snapshot-read Txn handler also uses CommitBegun below.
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
	record, err := c.Begin(ctx, id, ids, hex.EncodeToString(sum[:]))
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
	workCtx := ctx
	stop := func() {}
	var leased LeasedJournal
	if record.OwnerToken != "" || c.OwnerToken != "" {
		if record.OwnerToken == "" || record.OwnerToken != c.OwnerToken {
			return record, ErrOwnerBusy
		}
		var ok bool
		leased, ok = c.Journal.(LeasedJournal)
		if !ok {
			return record, fmt.Errorf("journal does not support coordinator leases")
		}
		// Refresh ownership before preparing; the Begin reply may predate expiry.
		original := record
		renewed, err := leased.Renew(ctx, record.ID, c.OwnerToken)
		if err != nil {
			actual, queryErr := c.Journal.Get(ctx, original.ID)
			if queryErr == nil && actual.Status != "PENDING" {
				return actual, c.deliver(ctx, actual)
			}
			return actual, errors.Join(err, queryErr)
		}
		if renewed.Start != original.Start || renewed.Hash != original.Hash || !sameParticipants(renewed.Participants, original.Participants) || !SameRangeBindings(renewed.ParticipantRanges, original.ParticipantRanges) {
			return Record{}, fmt.Errorf("renewal changed immutable transaction fields")
		}
		record = renewed
		if record.Status != "PENDING" {
			return record, c.deliver(ctx, record)
		}
		workCtx, stop = c.maintainLease(ctx, leased, record.ID)
		defer stop()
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
			coordinatorCrashPoint("before-prepare", record, rid)
			c.trace(record.ID, "prepare_sent", rid, "")
			if err := c.Participant.Prepare(workCtx, rid, in); err != nil {
				c.trace(record.ID, "prepare_unconfirmed", rid, "")
				mu.Lock()
				decision = "ABORTED"
				mu.Unlock()
			} else {
				c.trace(record.ID, "prepare_confirmed", rid, "")
				coordinatorCrashPoint("after-prepare", record, rid)
			}
		}()
	}
	wg.Wait()
	if decision == "COMMITTED" {
		coordinatorCrashPoint("after-prepared", record, 0)
	}
	id := record.ID
	var err error
	if workCtx.Err() != nil && ctx.Err() == nil {
		// Renewal uncertainty stops new work. Only a journal query can establish
		// whether metadata has already expired/decided this transaction.
		err = fmt.Errorf("coordinator lease renewal stopped; decision unresolved")
	} else if leased != nil {
		c.trace(id, "decision_requested", 0, decision)
		record, err = leased.DecideOwned(workCtx, id, decision, c.OwnerToken)
	} else {
		c.trace(id, "decision_requested", 0, decision)
		record, err = c.Journal.Decide(ctx, id, decision)
	}
	stop()
	if err != nil {
		record, err = c.Journal.Get(ctx, id)
		if err != nil {
			return Record{}, err
		}
		if record.Status == "PENDING" {
			return record, fmt.Errorf("decision outcome unresolved; recovery required")
		}
	}
	coordinatorCrashPoint("after-decision", record, 0)
	return record, c.deliver(ctx, record)
}

func (c *Coordinator) maintainLease(ctx context.Context, journal LeasedJournal, id string) (context.Context, func()) {
	work, cancel := context.WithCancel(ctx)
	done := make(chan struct{})
	interval := c.RenewInterval
	if interval <= 0 {
		interval = 5 * time.Second
	}
	go func() {
		defer close(done)
		timer := time.NewTicker(interval)
		defer timer.Stop()
		for {
			select {
			case <-work.Done():
				return
			case <-timer.C:
				attempt, finish := context.WithTimeout(work, 2*time.Second)
				r, err := journal.Renew(attempt, id, c.OwnerToken)
				finish()
				if err != nil || r.Status != "PENDING" {
					cancel()
					return
				}
			}
		}
	}()
	return work, func() { cancel(); <-done }
}

func (c *Coordinator) deliver(ctx context.Context, r Record) error {
	if r.Status != "COMMITTED" && r.Status != "ABORTED" {
		return fmt.Errorf("cannot deliver an unknown decision")
	}
	c.trace(r.ID, "decision_confirmed", 0, r.Status)
	acked := map[uint64]bool{}
	for _, id := range r.Acknowledged {
		acked[id] = true
	}
	var failures []error
	for _, rid := range r.Participants {
		if acked[rid] {
			continue
		}
		c.trace(r.ID, "finish_sent", rid, r.Status)
		if err := c.Participant.Finish(ctx, rid, r.ID, r.Status, r.Commit); err != nil {
			c.trace(r.ID, "delivery_unconfirmed", rid, r.Status)
			failures = append(failures, err)
			continue
		}
		coordinatorCrashPoint("after-finish", r, rid)
		if err := c.Journal.Ack(ctx, r.ID, rid); err != nil {
			c.trace(r.ID, "ack_unconfirmed", rid, r.Status)
			failures = append(failures, err)
		} else {
			c.trace(r.ID, "ack_confirmed", rid, r.Status)
		}
	}
	return errors.Join(failures...)
}

// Recover replays terminal decisions, including metadata-journaled lease-expiry
// aborts. PENDING records remain untouched: only metadata's committed tick can
// expire an owned transaction; a local timeout/unknown outcome is never an abort.
func (c *Coordinator) Recover(ctx context.Context) error {
	records, err := c.Journal.Outstanding(ctx)
	if err != nil {
		return err
	}
	var failures []error
	for _, r := range records {
		if r.Status == "PENDING" || coordinatorCrashRecoveryPaused(r.ID) {
			continue
		}
		c.trace(r.ID, "recovery_delivery", 0, r.Status)
		if err := c.deliver(ctx, r); err != nil {
			failures = append(failures, err)
		}
	}
	return errors.Join(failures...)
}
