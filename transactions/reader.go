package transactions

import (
	"context"
	"errors"
	"fmt"
	"time"
)

type SnapshotParticipant interface {
	ReadSnapshot(context.Context, uint64, string, uint64) (ReadResult, error)
	Finish(context.Context, uint64, string, string, uint64) error
}

type DecisionReader interface {
	Get(context.Context, string) (Record, error)
}

type SnapshotReader struct {
	Journal       DecisionReader
	Participant   SnapshotParticipant
	RetryInterval time.Duration
}

// Read retries unknown outcomes until cancellation. A terminal journal decision
// is validated against the observed intent and replicated through Finish, then
// a fresh ordered read is issued. Missing/unavailable metadata never means abort.
// The caller must supply a snapshot issued by metadata, not an invented timestamp.
func (r *SnapshotReader) Read(ctx context.Context, rangeID uint64, key string, snapshot uint64) (Value, error) {
	if r.Journal == nil || r.Participant == nil || rangeID == 0 || key == "" || snapshot == 0 {
		return Value{}, fmt.Errorf("journal, participant, range, key and snapshot are required")
	}
	delay := r.RetryInterval
	if delay <= 0 {
		delay = 25 * time.Millisecond
	}
	var lastUnknown error
	for {
		if err := ctx.Err(); err != nil {
			return Value{}, errors.Join(err, lastUnknown)
		}
		read, err := r.Participant.ReadSnapshot(ctx, rangeID, key, snapshot)
		if err == nil {
			if len(read.Blocking) != 0 {
				return Value{}, fmt.Errorf("snapshot result contains unresolved intents without an error")
			}
			return read.Value, nil
		}
		if !errors.Is(err, ErrUnresolved) {
			return Value{}, err
		}
		if len(read.Blocking) == 0 {
			return Value{}, fmt.Errorf("unresolved snapshot is missing intent references")
		}
		lastUnknown = ErrUnresolved
		resolved := false
		for _, intent := range read.Blocking {
			record, err := r.Journal.Get(ctx, intent.ID)
			if err != nil {
				lastUnknown = errors.Join(ErrUnresolved, err)
				continue
			}
			if err := validateReadDecision(record, intent, rangeID); err != nil {
				return Value{}, err
			}
			if record.Status == "PENDING" {
				continue
			}
			if err := r.Participant.Finish(ctx, rangeID, record.ID, record.Status, record.Commit); err != nil {
				return Value{}, errors.Join(ErrUnresolved, err)
			}
			resolved = true
		}
		if resolved {
			continue
		}
		timer := time.NewTimer(delay)
		select {
		case <-ctx.Done():
			timer.Stop()
			return Value{}, errors.Join(ctx.Err(), lastUnknown)
		case <-timer.C:
		}
	}
}

func validateReadDecision(record Record, intent IntentRef, rangeID uint64) error {
	if intent.ID == "" || intent.Start == 0 || record.ID != intent.ID || record.Start != intent.Start {
		return fmt.Errorf("journal decision does not match prepared intent")
	}
	hasRange := false
	for _, id := range record.Participants {
		hasRange = hasRange || id == rangeID
	}
	if !hasRange {
		return fmt.Errorf("journal participant set does not contain range %d", rangeID)
	}
	switch record.Status {
	case "COMMITTED":
		if record.Commit > record.Start {
			return nil
		}
	case "PENDING", "ABORTED":
		if record.Commit == 0 {
			return nil
		}
	}
	return fmt.Errorf("invalid journal decision for prepared intent")
}
