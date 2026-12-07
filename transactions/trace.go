package transactions

import (
	"fmt"
	"regexp"
	"strings"
	"sync"
	"time"
)

// Trace events are bounded, volatile observations, never recovery state.
// Only explicit visualizer IDs are retained; no keys, values or owner tokens.
var traceIDPattern = regexp.MustCompile(`^viz-[a-zA-Z0-9-]{1,110}$`)

func TraceID(id string) bool { return strings.HasPrefix(id, "viz-") && traceIDPattern.MatchString(id) }

type TraceEvent struct {
	ID            string    `json:"id"`
	Sequence      uint64    `json:"sequence"`
	Instance      string    `json:"instance"`
	NodeID        uint64    `json:"nodeId"`
	TransactionID string    `json:"transactionId"`
	RangeID       uint64    `json:"rangeId,omitempty"`
	Kind          string    `json:"kind"`
	Decision      string    `json:"decision,omitempty"`
	Time          time.Time `json:"time"`
}

type TraceBatch struct {
	Instance  string       `json:"instance"`
	Events    []TraceEvent `json:"events"`
	Truncated bool         `json:"truncated"`
}

type TraceLog struct {
	mu       sync.Mutex
	instance string
	nodeID   uint64
	events   []TraceEvent
	next     uint64
	count    int
}

func NewTraceLog(instance string, nodeID uint64, capacity int) *TraceLog {
	if capacity < 1 {
		capacity = 2048
	}
	return &TraceLog{instance: instance, nodeID: nodeID, events: make([]TraceEvent, capacity)}
}

func (l *TraceLog) Emit(event TraceEvent) {
	if l == nil || !TraceID(event.TransactionID) {
		return
	}
	l.mu.Lock()
	defer l.mu.Unlock()
	l.next++
	event.Sequence, event.Instance, event.NodeID = l.next, l.instance, l.nodeID
	event.ID = fmt.Sprintf("%s:%d", l.instance, l.next)
	event.Time = time.Now().UTC()
	l.events[(l.next-1)%uint64(len(l.events))] = event
	if l.count < len(l.events) {
		l.count++
	}
}

func (l *TraceLog) Read(id string) TraceBatch {
	if l == nil {
		return TraceBatch{Events: []TraceEvent{}}
	}
	l.mu.Lock()
	defer l.mu.Unlock()
	batch := TraceBatch{Instance: l.instance, Events: []TraceEvent{}, Truncated: l.next > uint64(len(l.events))}
	first := l.next - uint64(l.count)
	for i := 0; i < l.count; i++ {
		event := l.events[(first+uint64(i))%uint64(len(l.events))]
		if event.TransactionID == id {
			batch.Events = append(batch.Events, event)
		}
	}
	return batch
}

func (c *Coordinator) trace(id, kind string, rid uint64, decision string) {
	if c.Observe != nil && TraceID(id) {
		c.Observe(TraceEvent{TransactionID: id, Kind: kind, RangeID: rid, Decision: decision})
	}
}
