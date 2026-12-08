package server

import (
	"fmt"
	"sort"

	"github.com/SiddarthVuppunahalli/sharded-raft-transactional-kv-store/transactions"
)

func configuredReplicaIDs(cfg Config, rangeID uint64) []uint64 {
	var ids []uint64
	if cfg.RangeReplicas != nil {
		ids = append(ids, cfg.RangeReplicas[rangeID]...)
	} else {
		for id := range cfg.Peers {
			ids = append(ids, id)
		}
	}
	sort.Slice(ids, func(i, j int) bool { return ids[i] < ids[j] })
	return ids
}

func validatePlacement(cfg Config) error {
	if cfg.RangeReplicas == nil {
		return nil
	}
	if len(cfg.RangeReplicas) != len(cfg.Ranges) {
		return fmt.Errorf("range placement must cover every descriptor")
	}
	seen := map[uint64]bool{}
	for _, d := range cfg.Ranges {
		if seen[d.ID] {
			return fmt.Errorf("duplicate range ID")
		}
		seen[d.ID] = true
		b := transactions.RangeBinding{ID: d.ID, StartKey: d.StartKey, EndKey: d.EndKey, ReplicaIDs: cfg.RangeReplicas[d.ID]}
		if err := b.Validate(); err != nil {
			return err
		}
		for _, id := range b.ReplicaIDs {
			if _, ok := cfg.Peers[id]; !ok {
				return fmt.Errorf("range %d references unknown peer %d", d.ID, id)
			}
		}
	}
	return nil
}

// Coordinators may route to a range hosted exclusively on other nodes. Validate
// the immutable deployment descriptor here; each serving participant separately
// checks its actual Raft voters and persisted identity before prepare/finish.
func (n *Node) validateRoutedBinding(b transactions.RangeBinding) error {
	// A range this node hosts is checked against its live Raft group and
	// persisted identity, which stay correct after online splits (a split
	// shrinks its parent and creates ranges absent from the startup config).
	if _, hosted := n.manager.Group(b.ID); hosted {
		return n.validateLocalBinding(b)
	}
	for _, d := range n.cfg.Ranges {
		if d.ID != b.ID {
			continue
		}
		expected := transactions.RangeBinding{ID: d.ID, StartKey: d.StartKey, EndKey: d.EndKey, ReplicaIDs: configuredReplicaIDs(n.cfg, d.ID)}
		if !transactions.SameRangeBindings([]transactions.RangeBinding{expected}, []transactions.RangeBinding{b}) {
			return fmt.Errorf("range %d metadata differs from configured deployment", b.ID)
		}
		return nil
	}
	return fmt.Errorf("range %d is not configured", b.ID)
}
