package transactions

import (
	"context"
	"encoding/json"
	"io"
	"net/http"
	"strings"
	"testing"
)

func TestRoutedBeginBindsDescriptorsAndOwnerWithoutLeaderHints(t *testing.T) {
	ranges := []RangeBinding{{ID: 1, EndKey: "m", ReplicaIDs: []uint64{1, 2, 3}}, {ID: 2, StartKey: "m", ReplicaIDs: []uint64{1, 2, 3}}}
	j := &HTTPJournal{BaseURL: "https://metadata.test/be", Client: &http.Client{Transport: metadataTransport(func(req *http.Request) (*http.Response, error) {
		if req.URL.Path != "/be/internal/transactions/begin" {
			t.Fatal(req.URL)
		}
		var body struct {
			Owner  string         `json:"ownerToken"`
			Ranges []RangeBinding `json:"participantRanges"`
		}
		if err := json.NewDecoder(req.Body).Decode(&body); err != nil || body.Owner != "owner" || !SameRangeBindings(body.Ranges, ranges) {
			t.Fatalf("routing lost: %+v %v", body, err)
		}
		r := Record{ID: "id", Hash: strings.Repeat("a", 64), Participants: []uint64{1, 2}, Start: 1, Status: "PENDING", OwnerToken: "owner", LeaseExpires: 30, ParticipantRanges: body.Ranges}
		data, _ := json.Marshal(r)
		return metadataResponse(200, string(data)), nil
	})}}
	c := Coordinator{Journal: j, OwnerToken: "owner", ParticipantRanges: ranges}
	if _, err := c.Begin(context.Background(), "id", []uint64{1, 2}, strings.Repeat("a", 64)); err != nil {
		t.Fatal(err)
	}
}

func TestRoutedBeginRejectsMissingAndMalformedBindings(t *testing.T) {
	expected := []RangeBinding{{ID: 1, EndKey: "m", ReplicaIDs: []uint64{1}}}
	for _, b := range [][]RangeBinding{nil, {{ID: 2, EndKey: "m", ReplicaIDs: []uint64{1}}}, {{ID: 1, EndKey: "g", ReplicaIDs: []uint64{1}}}, {{ID: 1, EndKey: "m", ReplicaIDs: []uint64{1, 1}}}} {
		j := &HTTPJournal{BaseURL: "https://metadata.test", Client: &http.Client{Transport: metadataTransport(func(*http.Request) (*http.Response, error) {
			r := Record{ID: "id", Hash: strings.Repeat("a", 64), Participants: []uint64{1}, Start: 1, Status: "PENDING", ParticipantRanges: b}
			data, _ := json.Marshal(r)
			return &http.Response{StatusCode: 200, Body: io.NopCloser(strings.NewReader(string(data)))}, nil
		})}}
		if _, err := j.BeginRouted(context.Background(), "id", []uint64{1}, strings.Repeat("a", 64), "", expected); err == nil {
			t.Fatal("invalid binding response accepted", b)
		}
	}
}

func TestBindingsExcludeLeaderChangesAndNormalizeReplicaOrder(t *testing.T) {
	a := MetadataRange{ID: 1, EndKey: "m", ReplicaIDs: []uint64{1, 2, 3}, LeaderID: 1}.Binding()
	b := MetadataRange{ID: 1, EndKey: "m", ReplicaIDs: []uint64{3, 2, 1}, LeaderID: 3}.Binding()
	if !SameRangeBindings([]RangeBinding{a}, []RangeBinding{b}) {
		t.Fatal("leader changes invalidated identity")
	}
	b.StartKey = "a"
	if SameRangeBindings([]RangeBinding{a}, []RangeBinding{b}) {
		t.Fatal("boundary change ignored")
	}
}
