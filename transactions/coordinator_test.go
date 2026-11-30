package transactions

import (
	"context"
	"errors"
	"testing"
)

type fakeJournal struct {
	r         Record
	events    *[]string
	uncertain bool
}

func (j *fakeJournal) Begin(_ context.Context, id string, ids []uint64, h string) (Record, error) {
	*j.events = append(*j.events, "begin")
	j.r = Record{ID: id, Hash: h, Participants: ids, Start: 1, Status: "PENDING"}
	return j.r, nil
}
func (j *fakeJournal) Decide(_ context.Context, _ string, status string) (Record, error) {
	*j.events = append(*j.events, "decide")
	j.r.Status = status
	if status == "COMMITTED" {
		j.r.Commit = 2
	}
	if j.uncertain {
		return Record{}, errors.New("lost reply")
	}
	return j.r, nil
}
func (j *fakeJournal) Get(context.Context, string) (Record, error)   { return j.r, nil }
func (j *fakeJournal) Outstanding(context.Context) ([]Record, error) { return []Record{j.r}, nil }
func (j *fakeJournal) Ack(_ context.Context, _ string, rid uint64) error {
	j.r.Acknowledged = append(j.r.Acknowledged, rid)
	return nil
}

type fakeParticipants struct {
	journal     *fakeJournal
	failPrepare uint64
	failFinish  uint64
	finished    map[uint64]string
}

func (p *fakeParticipants) Prepare(_ context.Context, rid uint64, in Intent) error {
	if p.journal.r.ID != in.ID || in.Start != p.journal.r.Start {
		return errors.New("prepare preceded durable begin")
	}
	if rid == p.failPrepare {
		return errors.New("prepare reply lost")
	}
	return nil
}
func (p *fakeParticipants) Finish(_ context.Context, rid uint64, _ string, status string, ts uint64) error {
	if p.journal.r.Status != status || p.journal.r.Commit != ts {
		return errors.New("delivery preceded durable decision")
	}
	if p.failFinish == rid {
		return errors.New("participant unavailable")
	}
	p.finished[rid] = status
	return nil
}
func setupCoordinator() (*Coordinator, *fakeJournal, *fakeParticipants) {
	events := []string{}
	j := &fakeJournal{events: &events}
	p := &fakeParticipants{journal: j, finished: map[uint64]string{}}
	return &Coordinator{Journal: j, Participant: p}, j, p
}
func request() map[uint64]Intent {
	return map[uint64]Intent{1: {Writes: []Write{{Key: "a"}}}, 2: {Writes: []Write{{Key: "z"}}}}
}
func TestCoordinatorDurableOrderingAndUnknownDecision(t *testing.T) {
	c, j, p := setupCoordinator()
	j.uncertain = true
	r, err := c.Commit(context.Background(), "t", request())
	must(t, err)
	if r.Status != "COMMITTED" || len(p.finished) != 2 {
		t.Fatal("lost commit reply was not resolved", r)
	}
}
func TestCoordinatorAbortIncludesUncertainParticipant(t *testing.T) {
	c, _, p := setupCoordinator()
	p.failPrepare = 2
	r, err := c.Commit(context.Background(), "t", request())
	must(t, err)
	if r.Status != "ABORTED" || p.finished[1] != "ABORTED" || p.finished[2] != "ABORTED" {
		t.Fatal("uncertain prepare was omitted", r)
	}
}
func TestCoordinatorRecoveryReplaysOnlyUnacknowledgedDecisions(t *testing.T) {
	c, j, p := setupCoordinator()
	p.failFinish = 2
	r, err := c.Commit(context.Background(), "t", request())
	if err == nil || r.Status != "COMMITTED" {
		t.Fatal("delivery failure erased committed outcome")
	}
	if len(j.r.Acknowledged) != 1 {
		t.Fatal(j.r)
	}
	p.failFinish = 0
	must(t, c.Recover(context.Background()))
	if p.finished[2] != "COMMITTED" {
		t.Fatal("recovery lost decision")
	}
	must(t, c.Recover(context.Background()))
	if len(j.r.Acknowledged) != 2 {
		t.Fatal("acked participant was redelivered")
	}
}
func TestRecoveryDoesNotAbortAnActiveCoordinator(t *testing.T) {
	c, j, p := setupCoordinator()
	j.r = Record{ID: "pending", Participants: []uint64{1, 2}, Status: "PENDING"}
	must(t, c.Recover(context.Background()))
	if len(p.finished) != 0 || j.r.Status != "PENDING" {
		t.Fatal("guessed an abort")
	}
}
