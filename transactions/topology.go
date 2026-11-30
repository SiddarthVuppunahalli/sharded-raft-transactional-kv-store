package transactions

import (
	"context"
	"fmt"
	"reflect"
	"sort"
)

// RangeBinding is a physical identity, excluding the changeable leader hint.
// Retained transaction history pins these boundaries and replica IDs.
type RangeBinding struct {
	ID         uint64   `json:"id"`
	StartKey   string   `json:"startKey"`
	EndKey     string   `json:"endKey"`
	ReplicaIDs []uint64 `json:"replicaIds"`
}

func (b RangeBinding) Validate() error {
	return validateBindings(Record{Participants: []uint64{b.ID}, ParticipantRanges: []RangeBinding{b}})
}

func (r MetadataRange) Binding() RangeBinding {
	ids := append([]uint64(nil), r.ReplicaIDs...)
	sort.Slice(ids, func(i, j int) bool { return ids[i] < ids[j] })
	return RangeBinding{ID: r.ID, StartKey: r.StartKey, EndKey: r.EndKey, ReplicaIDs: ids}
}

func SameRangeBindings(a, b []RangeBinding) bool {
	canonical := func(in []RangeBinding) []RangeBinding {
		out := make([]RangeBinding, len(in))
		for i, r := range in {
			out[i] = MetadataRange{ID: r.ID, StartKey: r.StartKey, EndKey: r.EndKey, ReplicaIDs: r.ReplicaIDs}.Binding()
		}
		sort.Slice(out, func(i, j int) bool { return out[i].ID < out[j].ID })
		return out
	}
	return reflect.DeepEqual(canonical(a), canonical(b))
}

func validateBindings(r Record) error {
	if len(r.ParticipantRanges) == 0 {
		return nil
	}
	ids := make([]uint64, 0, len(r.ParticipantRanges))
	seen := map[uint64]bool{}
	for _, b := range r.ParticipantRanges {
		if b.ID == 0 || seen[b.ID] || len(b.ReplicaIDs) == 0 || (b.EndKey != "" && b.StartKey >= b.EndKey) {
			return fmt.Errorf("invalid participant range binding")
		}
		seen[b.ID] = true
		replicas := map[uint64]bool{}
		for _, id := range b.ReplicaIDs {
			if id == 0 || replicas[id] {
				return fmt.Errorf("invalid participant range replicas")
			}
			replicas[id] = true
		}
		ids = append(ids, b.ID)
	}
	if !sameParticipants(ids, r.Participants) {
		return fmt.Errorf("participant range bindings do not match participants")
	}
	return nil
}

type RoutedJournal interface {
	Journal
	BeginRouted(context.Context, string, []uint64, string, string, []RangeBinding) (Record, error)
}

func (j *HTTPJournal) BeginRouted(ctx context.Context, id string, ids []uint64, hash, owner string, ranges []RangeBinding) (r Record, err error) {
	body := map[string]any{"txnId": id, "participants": ids, "requestHash": hash, "participantRanges": ranges}
	if owner != "" {
		body["ownerToken"] = owner
	}
	err = j.request(ctx, "/begin", body, &r)
	if err == nil {
		err = validateRecord(r)
	}
	if err == nil && (r.ID != id || r.Hash != hash || !sameParticipants(r.Participants, ids) ||
		(len(r.ParticipantRanges) > 0 && !SameRangeBindings(r.ParticipantRanges, ranges)) ||
		(r.Status == "PENDING" && (len(r.ParticipantRanges) == 0 || (owner != "" && r.OwnerToken == "")))) {
		err = fmt.Errorf("begin response does not support or match participant topology bindings")
	}
	return
}
