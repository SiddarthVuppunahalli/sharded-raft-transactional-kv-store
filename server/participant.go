package server

import (
	"context"
	"fmt"

	"github.com/SiddarthVuppunahalli/sharded-raft-transactional-kv-store/multiraft"
	"github.com/SiddarthVuppunahalli/sharded-raft-transactional-kv-store/transactions"
)

// These methods are an embedded participant adapter. The caller must route to a
// node hosting the range and use authoritative metadata decisions for Finish.
// Public participant RPC registration and remote routing are separate work.
func (n *Node) Prepare(ctx context.Context, rangeID uint64, intent transactions.Intent) error {
	return n.proposeParticipant(ctx, rangeID, multiraft.TransactionCommand{Intent: &intent})
}

func (n *Node) Finish(ctx context.Context, rangeID uint64, id, status string, timestamp uint64) error {
	return n.proposeParticipant(ctx, rangeID, multiraft.TransactionCommand{ID: id, Status: status, Timestamp: timestamp})
}

func (n *Node) proposeParticipant(ctx context.Context, rangeID uint64, command multiraft.TransactionCommand) error {
	group, ok := n.manager.Group(rangeID)
	if !ok {
		return fmt.Errorf("range %d is not hosted by this node", rangeID)
	}
	_, _, err := n.proposeGroup(ctx, group, multiraft.Command{Op: "txn", Transaction: &command})
	return err
}

// ReadSnapshot waits for a replicated read command, capturing its result in the
// Raft apply loop. Even unresolved reads have passed the quorum barrier and
// carry the exact blocking intent references observed there.
func (n *Node) ReadSnapshot(ctx context.Context, rangeID uint64, key string, snapshot uint64) (transactions.ReadResult, error) {
	group, ok := n.manager.Group(rangeID)
	if !ok {
		return transactions.ReadResult{}, fmt.Errorf("range %d is not hosted by this node", rangeID)
	}
	result, _, err := n.proposeGroup(ctx, group, multiraft.Command{Op: "snapshot", Key: key, Snapshot: snapshot})
	if result.snapshot != nil {
		return *result.snapshot, err
	}
	if err == nil {
		err = fmt.Errorf("snapshot command returned no ordered result")
	}
	return transactions.ReadResult{}, err
}

var _ transactions.Participant = (*Node)(nil)
var _ transactions.SnapshotParticipant = (*Node)(nil)
