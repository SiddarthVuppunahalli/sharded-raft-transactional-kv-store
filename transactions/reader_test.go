package transactions

import (
	"context"
	"errors"
	"testing"
	"time"
)

type readDecisionFunc func(context.Context, string) (Record, error)

func (f readDecisionFunc) Get(ctx context.Context, id string) (Record, error) { return f(ctx, id) }

type stateReaderParticipant struct {
	state           *State
	reads, finishes int
	finishErr       error
}

func (p *stateReaderParticipant) ReadSnapshot(_ context.Context, _ uint64, key string, snapshot uint64) (ReadResult, error) {
	p.reads++
	return p.state.ReadSnapshot(key, snapshot)
}

func (p *stateReaderParticipant) Finish(_ context.Context, _ uint64, id, status string, timestamp uint64) error {
	p.finishes++
	if p.finishErr != nil {
		return p.finishErr
	}
	return p.state.Finish(id, status, timestamp)
}

func preparedReaderState(t *testing.T) *State {
	t.Helper()
	s := NewState()
	put(t, s, "old", 1, 2, "key", "old")
	must(t, s.Prepare(Intent{ID: "new", Start: 3, Writes: []Write{{Key: "key", Value: []byte("new")}}}))
	return s
}

func TestSnapshotReaderResolvesOnlyKnownDecisions(t *testing.T) {
	for _, test := range []struct {
		name, status     string
		commit, snapshot uint64
		want             string
	}{
		{"commit-before-snapshot", "COMMITTED", 5, 8, "new"},
		{"commit-after-snapshot", "COMMITTED", 10, 8, "old"},
		{"abort", "ABORTED", 0, 8, "old"},
	} {
		t.Run(test.name, func(t *testing.T) {
			p := &stateReaderParticipant{state: preparedReaderState(t)}
			calls := 0
			journal := readDecisionFunc(func(_ context.Context, id string) (Record, error) {
				calls++
				if p.finishes != 0 {
					t.Fatal("reconsulted metadata after finish")
				}
				if id != "new" {
					t.Fatal(id)
				}
				if calls == 1 {
					return Record{}, errors.New("metadata unavailable or record missing")
				}
				record := Record{ID: id, Start: 3, Participants: []uint64{1, 2}, Status: "PENDING"}
				if calls > 2 {
					record.Status, record.Commit = test.status, test.commit
				}
				return record, nil
			})
			r := SnapshotReader{Journal: journal, Participant: p, RetryInterval: time.Nanosecond}
			ctx, cancel := context.WithTimeout(context.Background(), time.Second)
			defer cancel()
			value, err := r.Read(ctx, 1, "key", test.snapshot)
			if err != nil || !value.Found || string(value.Value) != test.want || p.finishes != 1 || p.reads != 4 {
				t.Fatalf("value=%+v err=%v finishes=%d reads=%d", value, err, p.finishes, p.reads)
			}
		})
	}
}

func TestSnapshotReaderUnknownOutcomeCancellationPreservesIntent(t *testing.T) {
	for _, missing := range []bool{false, true} {
		p := &stateReaderParticipant{state: preparedReaderState(t)}
		ctx, cancel := context.WithCancel(context.Background())
		journal := readDecisionFunc(func(context.Context, string) (Record, error) {
			cancel()
			if missing {
				return Record{}, errors.New("unknown transaction")
			}
			return Record{ID: "new", Start: 3, Status: "PENDING", Participants: []uint64{1}}, nil
		})
		r := SnapshotReader{Journal: journal, Participant: p}
		value, err := r.Read(ctx, 1, "key", 8)
		cancel()
		if !errors.Is(err, context.Canceled) || !errors.Is(err, ErrUnresolved) || value.Found || p.finishes != 0 || len(p.state.Intents) != 1 {
			t.Fatalf("unknown outcome guessed: value=%+v err=%v finishes=%d", value, err, p.finishes)
		}
	}
}

func TestSnapshotReaderRejectsMismatchedMetadata(t *testing.T) {
	for _, mutate := range []func(*Record){
		func(r *Record) { r.ID = "wrong" },
		func(r *Record) { r.Start++ },
		func(r *Record) { r.Participants = []uint64{2} },
		func(r *Record) { r.Commit = r.Start },
		func(r *Record) { r.Status = "UNKNOWN" },
		func(r *Record) { r.Status = "ABORTED" }, // abort with a commit timestamp
	} {
		p := &stateReaderParticipant{state: preparedReaderState(t)}
		r := SnapshotReader{Participant: p, Journal: readDecisionFunc(func(context.Context, string) (Record, error) {
			record := Record{ID: "new", Start: 3, Status: "COMMITTED", Commit: 5, Participants: []uint64{1}}
			mutate(&record)
			return record, nil
		})}
		if _, err := r.Read(context.Background(), 1, "key", 8); err == nil || p.finishes != 0 {
			t.Fatalf("invalid decision delivered: err=%v finishes=%d", err, p.finishes)
		}
	}
}

func TestSnapshotReaderRequiresSuccessfulFinishAndIgnoresFutureIntent(t *testing.T) {
	p := &stateReaderParticipant{state: preparedReaderState(t), finishErr: errors.New("lost finish response")}
	r := SnapshotReader{Participant: p, Journal: readDecisionFunc(func(context.Context, string) (Record, error) {
		return Record{ID: "new", Start: 3, Status: "COMMITTED", Commit: 5, Participants: []uint64{1}}, nil
	})}
	if value, err := r.Read(context.Background(), 1, "key", 8); !errors.Is(err, ErrUnresolved) || value.Found {
		t.Fatalf("finish failure exposed value: %+v %v", value, err)
	}
	value, err := r.Read(context.Background(), 1, "key", 2)
	if err != nil || string(value.Value) != "old" || p.finishes != 1 {
		t.Fatalf("future intent blocked historical snapshot: %+v %v", value, err)
	}
}
