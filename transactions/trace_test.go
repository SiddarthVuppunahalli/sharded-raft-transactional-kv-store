package transactions

import (
	"context"
	"sync"
	"testing"
)

func TestTraceLogIsBoundedFilteredAndConcurrent(t *testing.T) {
	log := NewTraceLog("boot-A", 3, 8)
	log.Emit(TraceEvent{TransactionID: "ordinary-request", Kind: "ignored"})
	if len(log.Read("ordinary-request").Events) != 0 {
		t.Fatal("ordinary traffic was retained")
	}
	var wg sync.WaitGroup
	for i := 0; i < 32; i++ {
		wg.Add(1)
		go func() { defer wg.Done(); log.Emit(TraceEvent{TransactionID: "viz-request", Kind: "prepare_sent"}) }()
	}
	wg.Wait()
	batch := log.Read("viz-request")
	if len(batch.Events) != 8 || !batch.Truncated {
		t.Fatal("trace ring was not bounded", batch)
	}
	for i, event := range batch.Events {
		if event.Sequence != uint64(25+i) || event.Instance != "boot-A" || event.NodeID != 3 || event.ID == "" || event.Time.IsZero() {
			t.Fatalf("bad event: %+v", event)
		}
	}
	if len(log.Read("viz-other").Events) != 0 {
		t.Fatal("cross-request trace leak")
	}
	var nilLog *TraceLog
	nilLog.Emit(TraceEvent{TransactionID: "viz-noop"})
}

func TestTraceDecisionAndRecoveryDoNotInventAcknowledgments(t *testing.T) {
	c, j, p := setupCoordinator()
	log := NewTraceLog("coordinator", 1, 128)
	c.Observe = log.Emit
	j.uncertain = true // decision committed but its response was lost
	p.failFinish = 2
	r, err := c.Commit(context.Background(), "viz-recovery", request())
	if err == nil || r.Status != "COMMITTED" {
		t.Fatalf("expected committed decision with pending delivery: %+v %v", r, err)
	}
	before := log.Read(r.ID).Events
	prepared := map[uint64]bool{}
	decision := false
	for _, event := range before {
		switch event.Kind {
		case "prepare_confirmed":
			prepared[event.RangeID] = true
		case "decision_confirmed":
			if !prepared[1] || !prepared[2] {
				t.Fatal("decision traced before prepares")
			}
			decision = true
		case "finish_sent":
			if !decision {
				t.Fatal("finish traced before durable decision")
			}
		case "ack_confirmed":
			if event.RangeID == 2 {
				t.Fatal("failed delivery was acknowledged in trace")
			}
		}
	}
	if !decision {
		t.Fatal("lost decision response was not resolved")
	}
	p.failFinish = 0
	if err = c.Recover(context.Background()); err != nil {
		t.Fatal(err)
	}
	var recovered, ack bool
	for _, event := range log.Read(r.ID).Events {
		recovered = recovered || event.Kind == "recovery_delivery"
		ack = ack || (event.Kind == "ack_confirmed" && event.RangeID == 2)
	}
	if !recovered || !ack {
		t.Fatal("recovery delivery was not traced")
	}
}
