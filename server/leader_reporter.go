package server

import (
	"context"
	"errors"
	"log"
	"net/http"
	"time"

	"github.com/SiddarthVuppunahalli/sharded-raft-transactional-kv-store/transactions"
)

// leaderReporter keeps the metadata service's leader record current: when
// this node leads a range that metadata attributes to someone else, it
// proposes set_leader. Without this the router keeps sending requests to a
// crashed leader, which can never answer not_leader.
type leaderReporter struct {
	n        *Node
	interval time.Duration
	metadata *transactions.MetadataEndpoints
}

type metadataRanges struct {
	Version int64 `json:"version"`
	Ranges  []struct {
		ID       uint64 `json:"id"`
		LeaderID uint64 `json:"leaderId"`
	} `json:"ranges"`
}

func (r *leaderReporter) run(ctx context.Context) {
	t := time.NewTicker(r.interval)
	defer t.Stop()
	for {
		select {
		case <-ctx.Done():
			return
		case <-t.C:
			if err := r.reconcile(ctx); err != nil && ctx.Err() == nil {
				log.Printf("leader reporter: %v", err)
			}
		}
	}
}

func (r *leaderReporter) reconcile(ctx context.Context) error {
	var leading []uint64
	for _, g := range r.n.manager.Groups() {
		if g.IsLeader() {
			leading = append(leading, g.Descriptor().ID)
		}
	}
	if len(leading) == 0 {
		return nil
	}
	snap, err := r.ranges(ctx)
	if err != nil {
		return err
	}
	for _, rid := range leading {
		for _, mr := range snap.Ranges {
			if mr.ID != rid || mr.LeaderID == r.n.cfg.NodeID {
				continue
			}
			body := map[string]any{
				"type": "set_leader", "expectedVersion": snap.Version, "rangeId": rid, "leaderId": r.n.cfg.NodeID,
			}
			err := r.metadata.Request(ctx, "/api/metadata/commands", body, nil)
			var httpErr *transactions.MetadataHTTPError
			if errors.As(err, &httpErr) && httpErr.Status == http.StatusConflict {
				return nil // version moved; retry on the next tick with fresh state
			}
			if err != nil {
				return err
			}
			log.Printf("leader reporter: metadata now lists node %d as leader of range %d", r.n.cfg.NodeID, rid)
			return nil // one change per tick: each bumps the version
		}
	}
	return nil
}

func (r *leaderReporter) ranges(ctx context.Context) (*metadataRanges, error) {
	var out metadataRanges
	err := r.metadata.Request(ctx, "/api/metadata/ranges", nil, &out)
	return &out, err
}

func newLeaderReporter(n *Node) *leaderReporter {
	return &leaderReporter{n: n, metadata: n.metadataAPI, interval: 300 * time.Millisecond}
}
