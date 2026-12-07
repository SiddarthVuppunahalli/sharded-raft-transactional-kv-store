package multiraft

import (
	"encoding/json"
	"fmt"
	"io"
	"sort"
	"strings"

	"github.com/SiddarthVuppunahalli/sharded-raft-transactional-kv-store/transactions"
)

// ParseLayout describes a complete static deployment, including ranges that a
// particular node does not host. Maintenance migration creates a new deployment
// from this layout; it never edits live group membership.
func ParseLayout(data string) ([]RangeDescriptor, map[uint64][]uint64, error) {
	var bindings []transactions.RangeBinding
	d := json.NewDecoder(strings.NewReader(data))
	d.DisallowUnknownFields()
	if err := d.Decode(&bindings); err != nil {
		return nil, nil, err
	}
	var extra any
	if err := d.Decode(&extra); err != io.EOF {
		return nil, nil, fmt.Errorf("trailing layout content")
	}
	if len(bindings) == 0 {
		return nil, nil, fmt.Errorf("layout must contain ranges")
	}
	sort.Slice(bindings, func(i, j int) bool { return bindings[i].StartKey < bindings[j].StartKey })
	if bindings[0].StartKey != "" || bindings[len(bindings)-1].EndKey != "" {
		return nil, nil, fmt.Errorf("layout must cover the full keyspace")
	}
	out := make([]RangeDescriptor, 0, len(bindings))
	replicas := map[uint64][]uint64{}
	for i, b := range bindings {
		if err := b.Validate(); err != nil {
			return nil, nil, err
		}
		if _, ok := replicas[b.ID]; ok {
			return nil, nil, fmt.Errorf("duplicate range ID %d", b.ID)
		}
		if i > 0 && (bindings[i-1].EndKey == "" || bindings[i-1].EndKey != b.StartKey) {
			return nil, nil, fmt.Errorf("layout has a gap or overlap")
		}
		out = append(out, RangeDescriptor{ID: b.ID, StartKey: b.StartKey, EndKey: b.EndKey})
		replicas[b.ID] = append([]uint64(nil), b.ReplicaIDs...)
	}
	return out, replicas, nil
}
