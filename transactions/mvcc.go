// Package transactions contains the deterministic transaction state machine.
// The caller must replicate commands through range Raft and atomically persist
// the resulting state before returning a YES vote. This package alone does not
// supply durability or a distributed service.
package transactions

import (
	"bytes"
	"encoding/json"
	"errors"
	"fmt"
	"reflect"
	"sort"
)

var (
	ErrConflict   = errors.New("snapshot write conflict")
	ErrUnresolved = errors.New("prepared intent requires a durable decision")
)

type Version struct {
	Timestamp uint64
	Value     []byte
	Deleted   bool
}
type Write struct {
	Key    string
	Value  []byte
	Delete bool
}
type Compare struct {
	Key   string
	Found bool
	Value []byte
}
type Intent struct {
	ID       string
	Start    uint64
	Writes   []Write
	Compares []Compare
}
type Outcome struct {
	Status    string
	Timestamp uint64
}
type Value struct {
	Value []byte
	Found bool
}

type IntentRef struct {
	ID    string
	Start uint64
}

// ReadResult is captured at the range's ordered apply point. Blocking intents
// identify the journal records a resolver must consult before retrying.
type ReadResult struct {
	Value    Value
	Blocking []IntentRef
}

// State belongs to one range. Calls must be serialized by its Raft apply loop.
// Keep all terminal outcomes until a safe retry/GC horizon is implemented.
type State struct {
	Versions map[string][]Version
	Intents  map[string]Intent
	Outcomes map[string]Outcome
}

func NewState() *State {
	return &State{Versions: map[string][]Version{}, Intents: map[string]Intent{}, Outcomes: map[string]Outcome{}}
}

func (s *State) Encode() ([]byte, error) { return json.Marshal(s) }
func Decode(data []byte) (*State, error) {
	s := NewState()
	if err := json.Unmarshal(data, s); err != nil {
		return nil, err
	}
	if s.Versions == nil || s.Intents == nil || s.Outcomes == nil {
		return nil, fmt.Errorf("invalid MVCC state")
	}
	return s, nil
}

func (s *State) visible(key string, snapshot uint64) Value {
	versions := s.Versions[key]
	for i := len(versions) - 1; i >= 0; i-- {
		v := versions[i]
		if v.Timestamp <= snapshot {
			if v.Deleted {
				return Value{}
			}
			return Value{Value: bytes.Clone(v.Value), Found: true}
		}
	}
	return Value{}
}

// Read never guesses an intent's outcome. Its caller queries metadata and
// replicates the known outcome, or retries if it remains pending/unavailable.
func (s *State) Read(key string, snapshot uint64) (Value, error) {
	result, err := s.ReadSnapshot(key, snapshot)
	return result.Value, err
}

func (s *State) ReadSnapshot(key string, snapshot uint64) (ReadResult, error) {
	if key == "" || snapshot == 0 {
		return ReadResult{}, fmt.Errorf("key and snapshot timestamp are required")
	}
	var result ReadResult
	for _, in := range s.Intents {
		if in.Start <= snapshot {
			for _, w := range in.Writes {
				if w.Key == key {
					result.Blocking = append(result.Blocking, IntentRef{ID: in.ID, Start: in.Start})
					break
				}
			}
		}
	}
	if len(result.Blocking) > 0 {
		sort.Slice(result.Blocking, func(i, j int) bool { return result.Blocking[i].ID < result.Blocking[j].ID })
		return result, ErrUnresolved
	}
	result.Value = s.visible(key, snapshot)
	return result, nil
}

// Prepare is all-or-nothing. Even failed guards never leave partial locks.
func (s *State) Prepare(in Intent) error {
	if in.ID == "" || in.Start == 0 {
		return fmt.Errorf("ID and start are required")
	}
	// Read-only participants retain a durable empty intent so the same 2PC
	// delivery/recovery protocol can finalize every journaled range.
	if _, ok := s.Outcomes[in.ID]; ok {
		return fmt.Errorf("transaction is already finalized")
	}
	if old, ok := s.Intents[in.ID]; ok {
		if reflect.DeepEqual(old, in) {
			return nil
		}
		return fmt.Errorf("transaction payload changed")
	}
	keys := map[string]bool{}
	for _, w := range in.Writes {
		if w.Key == "" || keys[w.Key] {
			return fmt.Errorf("empty or duplicate write key")
		}
		keys[w.Key] = true
	}
	for _, c := range in.Compares {
		if c.Key == "" {
			return fmt.Errorf("empty compare key")
		}
		keys[c.Key] = true
	}
	for key := range keys {
		versions := s.Versions[key]
		if len(versions) > 0 && versions[len(versions)-1].Timestamp > in.Start {
			return ErrConflict
		}
		for _, other := range s.Intents {
			for _, w := range other.Writes {
				if w.Key == key {
					return ErrConflict
				}
			}
			// A guard on a different key must remain true until this decision.
			for _, c := range other.Compares {
				if c.Key == key {
					return ErrConflict
				}
			}
		}
	}
	for _, c := range in.Compares {
		v := s.visible(c.Key, in.Start)
		if c.Found != v.Found || (c.Found && !bytes.Equal(c.Value, v.Value)) {
			return ErrConflict
		}
	}
	// Clone through the wire representation so callers cannot mutate prepared data.
	encoded, _ := json.Marshal(in)
	var copy Intent
	_ = json.Unmarshal(encoded, &copy)
	s.Intents[in.ID] = copy
	return nil
}

func (s *State) Finish(id, status string, timestamp uint64) error {
	if id == "" || (status != "COMMITTED" && status != "ABORTED") {
		return fmt.Errorf("invalid decision")
	}
	if status == "ABORTED" && timestamp != 0 {
		return fmt.Errorf("abort must not have a commit timestamp")
	}
	next := Outcome{Status: status, Timestamp: timestamp}
	if old, ok := s.Outcomes[id]; ok {
		if old == next {
			return nil
		}
		return fmt.Errorf("decision is immutable")
	}
	in, ok := s.Intents[id]
	if status == "COMMITTED" {
		if !ok || timestamp <= in.Start {
			return fmt.Errorf("commit requires a prepared intent and a later timestamp")
		}
		for _, w := range in.Writes {
			versions := s.Versions[w.Key]
			versions = append(versions, Version{Timestamp: timestamp, Value: bytes.Clone(w.Value), Deleted: w.Delete})
			sort.Slice(versions, func(i, j int) bool { return versions[i].Timestamp < versions[j].Timestamp })
			s.Versions[w.Key] = versions
		}
	}
	// Remember abort even if prepare has not arrived: delayed prepare is fenced.
	s.Outcomes[id] = next
	delete(s.Intents, id)
	return nil
}
