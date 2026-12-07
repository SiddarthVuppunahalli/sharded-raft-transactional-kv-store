package transactions

import (
	"context"
	"errors"
	"sync"
	"testing"
	"time"
)

type leaseJournal struct {
	mu             sync.Mutex
	r              Record
	renews         int
	renewed        chan struct{}
	failRenew      bool
	expireOnDecide bool
}

func (j *leaseJournal) Begin(ctx context.Context, id string, ids []uint64, hash string) (Record, error) {
	return j.BeginOwned(ctx, id, ids, hash, "")
}
func (j *leaseJournal) BeginOwned(_ context.Context, id string, ids []uint64, hash, owner string) (Record, error) {
	j.mu.Lock()
	defer j.mu.Unlock()
	j.r = Record{ID: id, Participants: ids, Hash: hash, Start: 1, Status: "PENDING", OwnerToken: owner, LeaseExpires: 30}
	return j.r, nil
}
func (j *leaseJournal) Decide(ctx context.Context, id, status string) (Record, error) {
	return j.DecideOwned(ctx, id, status, "")
}
func (j *leaseJournal) DecideOwned(_ context.Context, id, status, owner string) (Record, error) {
	j.mu.Lock()
	defer j.mu.Unlock()
	if j.expireOnDecide {
		j.r.Status = "ABORTED"
		return Record{}, errors.New("lost expired decision reply")
	}
	if owner != j.r.OwnerToken {
		return Record{}, ErrOwnerBusy
	}
	j.r.Status = status
	if status == "COMMITTED" {
		j.r.Commit = 2
	}
	return j.r, nil
}
func (j *leaseJournal) Renew(_ context.Context, id, owner string) (Record, error) {
	j.mu.Lock()
	defer j.mu.Unlock()
	j.renews++
	if j.failRenew && j.renews > 1 {
		return Record{}, errors.New("renewal unavailable")
	}
	if owner != j.r.OwnerToken {
		return Record{}, ErrOwnerBusy
	}
	if j.renews == 3 && j.renewed != nil {
		close(j.renewed)
	}
	return j.r, nil
}
func (j *leaseJournal) Get(context.Context, string) (Record, error) {
	j.mu.Lock()
	defer j.mu.Unlock()
	return j.r, nil
}
func (j *leaseJournal) Outstanding(context.Context) ([]Record, error) {
	j.mu.Lock()
	defer j.mu.Unlock()
	return []Record{j.r}, nil
}
func (j *leaseJournal) Ack(_ context.Context, _ string, id uint64) error {
	j.mu.Lock()
	defer j.mu.Unlock()
	j.r.Acknowledged = append(j.r.Acknowledged, id)
	return nil
}

type leaseParticipant struct {
	wait        <-chan struct{}
	prepareDone chan struct{}
	finishes    int
}

func (p *leaseParticipant) Prepare(ctx context.Context, _ uint64, _ Intent) error {
	if p.prepareDone != nil {
		defer close(p.prepareDone)
	}
	select {
	case <-ctx.Done():
		return ctx.Err()
	case <-p.wait:
		return nil
	}
}
func (p *leaseParticipant) Finish(context.Context, uint64, string, string, uint64) error {
	p.finishes++
	return nil
}

func TestLeaseRenewalRunsDuringPrepareAndStopsAfterDecision(t *testing.T) {
	j := &leaseJournal{renewed: make(chan struct{})}
	p := &leaseParticipant{wait: j.renewed}
	c := &Coordinator{Journal: j, Participant: p, OwnerToken: "process-1", RenewInterval: time.Millisecond}
	ctx, cancel := context.WithTimeout(context.Background(), time.Second)
	defer cancel()
	r, err := c.Commit(ctx, "txn", map[uint64]Intent{1: {}})
	if err != nil || r.Status != "COMMITTED" || p.finishes != 1 {
		t.Fatalf("leased commit: %+v %v", r, err)
	}
	j.mu.Lock()
	before := j.renews
	j.mu.Unlock()
	if before < 3 {
		t.Fatal("no renewals while prepare blocked")
	}
	time.Sleep(10 * time.Millisecond)
	j.mu.Lock()
	after := j.renews
	j.mu.Unlock()
	if before != after {
		t.Fatal("renewal worker outlived the completed request")
	}
	if ctx.Err() != nil {
		t.Fatal("commit used the entire deadline")
	}
}

func TestRenewalFailureCancelsWorkWithoutInventingAbort(t *testing.T) {
	j := &leaseJournal{failRenew: true}
	p := &leaseParticipant{wait: make(chan struct{}), prepareDone: make(chan struct{})}
	c := &Coordinator{Journal: j, Participant: p, OwnerToken: "process-1", RenewInterval: time.Millisecond}
	ctx, cancel := context.WithTimeout(context.Background(), time.Second)
	defer cancel()
	r, err := c.Commit(ctx, "txn", map[uint64]Intent{1: {}})
	if err == nil || r.Status != "PENDING" || p.finishes != 0 {
		t.Fatalf("renewal failure guessed abort: %+v %v", r, err)
	}
	select {
	case <-p.prepareDone:
	default:
		t.Fatal("prepare not canceled")
	}
}

func TestExpiryWinningDecisionRaceIsDeliveredAsActualAbort(t *testing.T) {
	j := &leaseJournal{expireOnDecide: true}
	ready := make(chan struct{})
	close(ready)
	p := &leaseParticipant{wait: ready}
	c := &Coordinator{Journal: j, Participant: p, OwnerToken: "process-1"}
	r, err := c.Commit(context.Background(), "txn", map[uint64]Intent{1: {}})
	if err != nil || r.Status != "ABORTED" || r.Commit != 0 || p.finishes != 1 {
		t.Fatalf("expiry race: %+v %v", r, err)
	}
}
