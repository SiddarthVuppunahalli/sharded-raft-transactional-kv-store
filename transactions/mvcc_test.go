package transactions

import (
	"errors"
	"testing"
)

func must(t *testing.T, err error) {
	t.Helper()
	if err != nil {
		t.Fatal(err)
	}
}
func put(t *testing.T, s *State, id string, start, commit uint64, key, value string) {
	t.Helper()
	must(t, s.Prepare(Intent{ID: id, Start: start, Writes: []Write{{Key: key, Value: []byte(value)}}}))
	must(t, s.Finish(id, "COMMITTED", commit))
}
func TestSnapshotsAndTombstones(t *testing.T) {
	s := NewState()
	put(t, s, "a", 1, 2, "key", "old")
	put(t, s, "b", 3, 4, "key", "new")
	v, err := s.Read("key", 2)
	must(t, err)
	if string(v.Value) != "old" {
		t.Fatal(v)
	}
	must(t, s.Prepare(Intent{ID: "delete", Start: 5, Writes: []Write{{Key: "key", Delete: true}}}))
	must(t, s.Finish("delete", "COMMITTED", 6))
	v, err = s.Read("key", 6)
	must(t, err)
	if v.Found {
		t.Fatal("tombstone is visible")
	}
	v, err = s.Read("key", 4)
	must(t, err)
	if string(v.Value) != "new" {
		t.Fatal("lost historical version")
	}
}
func TestPreparedIntentBlocksAndSurvivesRestore(t *testing.T) {
	s := NewState()
	put(t, s, "a", 1, 2, "key", "old")
	in := Intent{ID: "b", Start: 3, Writes: []Write{{Key: "key", Value: []byte("new")}}}
	must(t, s.Prepare(in))
	data, err := s.Encode()
	must(t, err)
	s, err = Decode(data)
	must(t, err)
	if _, err = s.Read("key", 4); !errors.Is(err, ErrUnresolved) {
		t.Fatal(err)
	}
	v, err := s.Read("key", 2)
	must(t, err)
	if string(v.Value) != "old" {
		t.Fatal(v)
	}
	must(t, s.Finish("b", "COMMITTED", 5))
	v, err = s.Read("key", 4)
	must(t, err)
	if string(v.Value) != "old" {
		t.Fatal("future commit leaked into snapshot")
	}
}
func TestFirstCommitterWinsAndPrepareIsAtomic(t *testing.T) {
	s := NewState()
	put(t, s, "a", 1, 3, "key", "new")
	err := s.Prepare(Intent{ID: "stale", Start: 2, Writes: []Write{{Key: "other"}, {Key: "key"}}})
	if !errors.Is(err, ErrConflict) || len(s.Intents) != 0 {
		t.Fatal("partial prepare", err)
	}
	must(t, s.Prepare(Intent{ID: "b", Start: 4, Writes: []Write{{Key: "key"}}}))
	if err = s.Prepare(Intent{ID: "c", Start: 4, Writes: []Write{{Key: "key"}}}); !errors.Is(err, ErrConflict) {
		t.Fatal(err)
	}
}
func TestAbortFencesLatePrepareAndDecisionsAreIdempotent(t *testing.T) {
	s := NewState()
	must(t, s.Finish("late", "ABORTED", 0))
	must(t, s.Finish("late", "ABORTED", 0))
	if s.Prepare(Intent{ID: "late", Start: 1, Writes: []Write{{Key: "key"}}}) == nil {
		t.Fatal("late prepare accepted")
	}
	if s.Finish("late", "COMMITTED", 2) == nil {
		t.Fatal("decision changed")
	}
}
func TestGuardConflictAndPayloadOwnership(t *testing.T) {
	s := NewState()
	put(t, s, "a", 1, 2, "key", "value")
	in := Intent{ID: "b", Start: 3, Writes: []Write{{Key: "other", Value: []byte("safe")}}, Compares: []Compare{{Key: "key", Found: true, Value: []byte("wrong")}}}
	if !errors.Is(s.Prepare(in), ErrConflict) {
		t.Fatal("guard accepted")
	}
	in.Compares[0].Value = []byte("value")
	must(t, s.Prepare(in))
	must(t, s.Prepare(in))
	in.Writes[0].Value[0] = 'X'
	must(t, s.Finish("b", "COMMITTED", 4))
	v, err := s.Read("other", 4)
	must(t, err)
	if string(v.Value) != "safe" {
		t.Fatal("caller mutated prepared value")
	}
}
