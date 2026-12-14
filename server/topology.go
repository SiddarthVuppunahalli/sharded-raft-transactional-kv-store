package server

import (
	"fmt"

	"github.com/SiddarthVuppunahalli/sharded-raft-transactional-kv-store/transactions"
)

func (n *Node) localBinding(id uint64) (transactions.RangeBinding, error) {
	g, ok := n.manager.Group(id)
	if !ok {
		return transactions.RangeBinding{}, fmt.Errorf("range %d is not hosted locally", id)
	}
	d := g.Descriptor()
	state := g.Status()
	if len(state.Config.Voters[1]) > 0 || len(state.Config.Learners) > 0 || len(state.Config.LearnersNext) > 0 {
		return transactions.RangeBinding{}, fmt.Errorf("range %d membership transition is not supported by static transaction fencing", id)
	}
	voters := state.Config.Voters.IDs()
	expected := configuredReplicaIDs(n.cfg, id)
	if len(voters) != len(expected) {
		return transactions.RangeBinding{}, fmt.Errorf("range %d actual voters differ from configured static peers", id)
	}
	ids := make([]uint64, 0, len(voters))
	for _, id := range expected {
		if _, ok := voters[id]; !ok {
			return transactions.RangeBinding{}, fmt.Errorf("range %d has an unconfigured voter", d.ID)
		}
		ids = append(ids, id)
	}
	return transactions.MetadataRange{ID: id, StartKey: d.StartKey, EndKey: d.EndKey, ReplicaIDs: ids}.Binding(), nil
}

func (n *Node) validateLocalBinding(b transactions.RangeBinding) error {
	local, err := n.localBinding(b.ID)
	if err != nil {
		return err
	}
	if !transactions.SameRangeBindings([]transactions.RangeBinding{local}, []transactions.RangeBinding{b}) {
		return fmt.Errorf("range %d metadata boundaries or replicas differ from local storage", b.ID)
	}
	if sm, ok := n.sm.(*pebbleStateMachine); ok {
		if store := sm.store(b.ID); store != nil {
			return store.BindRangeIdentity(local)
		}
	}
	return fmt.Errorf("range %d topology fencing requires persistent local storage", b.ID)
}

// validateDecisionBinding checks a binding before delivering a journaled
// decision. The range may have split since the transaction began, so it accepts
// the same range with a smaller end key. This is safe because a split is
// rejected while the range holds a prepared intent: at the split point the
// transaction was either already finished here, and its outcome was kept, or
// not prepared here, and a later prepare with the old boundaries is refused.
// Requiring exact boundaries would deadlock with metadata, which publishes the
// new boundaries only after every open transaction is acknowledged.
func (n *Node) validateDecisionBinding(b transactions.RangeBinding) error {
	local, err := n.localBinding(b.ID)
	if err != nil {
		return err
	}
	shrunk := local.EndKey != "" && (b.EndKey == "" || local.EndKey < b.EndKey)
	if shrunk && local.StartKey == b.StartKey {
		b.EndKey = local.EndKey
	}
	return n.validateLocalBinding(b)
}
