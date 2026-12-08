package server

import (
	"context"
	"errors"
	"fmt"
	"log"
	"net/http"
	"os"
	"path/filepath"
	"sort"
	"strconv"
	"strings"
	"time"

	"go.etcd.io/raft/v3"

	"github.com/SiddarthVuppunahalli/sharded-raft-transactional-kv-store/multiraft"
	"github.com/SiddarthVuppunahalli/sharded-raft-transactional-kv-store/transactions"
)

// Range splits
//
// A split is an ordinary command in the parent range's Raft log, so every
// replica splits at the same log position: keys >= the split key move into a
// new Raft group with the same replicas, and the parent keeps the lower half.
// The parent's leader then publishes the new layout to the metadata service,
// and routers pick it up on their next lookup.

type rangeStore struct {
	desc     multiraft.RangeDescriptor
	parentID uint64
	store    *multiraft.PebbleStorage
	dir      string
}

func (n *Node) rangeDir(id uint64) string {
	return filepath.Join(n.cfg.DataDir, fmt.Sprintf("range-%d", id))
}

// discoverRanges returns the ranges this node hosts. A fresh node uses the
// configured static ranges; a node with data uses the boundaries persisted in
// each range directory, which include the results of earlier splits. A child
// directory whose parent still covers its keys belongs to a split that crashed
// before the parent committed it: the split replays from the parent's log, so
// the stale child is discarded.
func (n *Node) discoverRanges() ([]rangeStore, error) {
	var out []rangeStore
	if n.cfg.DataDir == "" {
		for _, d := range n.cfg.Ranges {
			out = append(out, rangeStore{desc: d})
		}
		return out, nil
	}
	dirs, err := filepath.Glob(filepath.Join(n.cfg.DataDir, "range-*"))
	if err != nil {
		return nil, err
	}
	configured := map[uint64]multiraft.RangeDescriptor{}
	for _, d := range n.cfg.Ranges {
		configured[d.ID] = d
	}
	for _, dir := range dirs {
		id, err := strconv.ParseUint(strings.TrimPrefix(filepath.Base(dir), "range-"), 10, 64)
		if err != nil || id == 0 {
			continue
		}
		st, err := multiraft.OpenPebbleStorage(dir)
		if err != nil {
			closeRangeStores(out)
			return nil, err
		}
		d, parent, ok, err := st.LoadDescriptor()
		if err != nil {
			_ = st.Close()
			closeRangeStores(out)
			return nil, err
		}
		if !ok {
			cd, known := configured[id]
			if !known {
				log.Printf("range %d: no persisted descriptor and not configured; ignoring %s", id, dir)
				_ = st.Close()
				continue
			}
			d = cd
		}
		out = append(out, rangeStore{desc: d, parentID: parent, store: st, dir: dir})
	}
	if len(out) == 0 {
		for _, d := range n.cfg.Ranges {
			out = append(out, rangeStore{desc: d})
		}
		return out, nil
	}
	kept := out[:0]
	for _, r := range out {
		stale := false
		if r.parentID != 0 {
			for _, p := range out {
				if p.desc.ID == r.parentID && p.desc.Contains(r.desc.StartKey) {
					stale = true
				}
			}
		}
		if stale {
			log.Printf("range %d: split from range %d did not complete; discarding %s (the split replays from range %d's log)", r.desc.ID, r.parentID, r.dir, r.parentID)
			_ = r.store.Close()
			if err := os.RemoveAll(r.dir); err != nil {
				closeRangeStores(kept)
				return nil, err
			}
			continue
		}
		kept = append(kept, r)
	}
	sort.Slice(kept, func(i, j int) bool { return kept[i].desc.StartKey < kept[j].desc.StartKey })
	return kept, nil
}

func closeRangeStores(rs []rangeStore) {
	for _, r := range rs {
		if r.store != nil {
			_ = r.store.Close()
		}
	}
}

// PrepareSplit implements multiraft.Splitter. It runs inside the parent's
// Raft loop while applying the split command.
func (n *Node) PrepareSplit(index uint64, parent *multiraft.Group, left, right multiraft.RangeDescriptor) (error, error) {
	if _, exists := n.manager.Group(right.ID); exists {
		return fmt.Errorf("range %d already exists", right.ID), nil
	}
	parentStore, durable := parent.Storage().(*multiraft.PebbleStorage)
	if !durable {
		return nil, nil // in-memory ranges keep no per-range data to move
	}
	dir := n.rangeDir(right.ID)
	if err := os.MkdirAll(dir, 0o755); err != nil {
		return nil, err
	}
	child, err := multiraft.OpenPebbleStorage(dir)
	if err != nil {
		return nil, err
	}
	if has, err := child.HasState(); err != nil || has {
		_ = child.Close()
		if err == nil {
			err = fmt.Errorf("range %d directory already holds Raft state", right.ID)
		}
		return nil, err
	}
	rejection, err := parentStore.SplitInto(index, left, right, child)
	if err != nil || rejection != nil {
		_ = child.Close()
		return rejection, err
	}
	n.smu.Lock()
	n.pendingChildren[right.ID] = child
	n.smu.Unlock()
	return nil, nil
}

// FinishSplit implements multiraft.Splitter: it starts the new range's Raft
// group on this replica.
func (n *Node) FinishSplit(parent *multiraft.Group, right multiraft.RangeDescriptor) error {
	n.smu.Lock()
	child := n.pendingChildren[right.ID]
	delete(n.pendingChildren, right.ID)
	n.parents[right.ID] = parent.Descriptor().ID
	replicas := append([]uint64(nil), n.replicas[parent.Descriptor().ID]...)
	n.replicas[right.ID] = replicas
	n.smu.Unlock()
	var storage *multiraft.PebbleStorage
	if child != nil {
		storage = child
	}
	g, err := n.newGroup(right, storage, raftPeersOf(replicas))
	if err != nil {
		return err
	}
	log.Printf("range %d split: new range %d [%q, %q)", right.ID, right.ID, right.StartKey, right.EndKey)
	n.startGroup(g)
	return nil
}

// newGroup creates and registers a range group. A nil storage means an
// in-memory Raft log.
func (n *Node) newGroup(desc multiraft.RangeDescriptor, st *multiraft.PebbleStorage, peers []raft.Peer) (*multiraft.Group, error) {
	gc := multiraft.GroupConfig{
		Descriptor: desc,
		NodeID:     n.cfg.NodeID,
		Peers:      peers,
		Transport:  n.transport.ForRange(desc.ID),
		Applied:    n.applied,
		Splitter:   n,
	}
	if st != nil {
		gc.Storage = st
		if p, ok := n.sm.(*pebbleStateMachine); ok {
			p.add(desc.ID, st)
		}
		n.smu.Lock()
		n.storages = append(n.storages, st)
		n.smu.Unlock()
	}
	g, err := multiraft.NewGroup(gc)
	if err != nil {
		return nil, err
	}
	if err := n.manager.Add(g); err != nil {
		g.Stop()
		return nil, err
	}
	return g, nil
}

// startGroup runs a group's Raft loop once the node is serving. Groups that
// exist before Serve are started by Serve itself.
func (n *Node) startGroup(g *multiraft.Group) {
	n.smu.Lock()
	ctx := n.runCtx
	n.smu.Unlock()
	if ctx == nil {
		return
	}
	n.groupsWG.Add(1)
	go func() {
		defer n.groupsWG.Done()
		if err := g.Run(ctx); err != nil && !errors.Is(err, context.Canceled) {
			log.Printf("range %d raft loop stopped: %v", g.Descriptor().ID, err)
		}
	}()
}

// SplitRange splits a range at key. With rangeID 0 the range owning key is
// used. It returns once the split is applied on this node; the metadata
// service is updated by the range leader shortly after.
func (n *Node) SplitRange(ctx context.Context, rangeID uint64, key string) (left, right multiraft.RangeDescriptor, err error) {
	n.splitMu.Lock()
	defer n.splitMu.Unlock()
	var g *multiraft.Group
	if rangeID == 0 {
		g, err = n.manager.Lookup(key)
		if err != nil {
			return left, right, err
		}
	} else {
		var ok bool
		if g, ok = n.manager.Group(rangeID); !ok {
			return left, right, fmt.Errorf("range %d is not hosted on this node", rangeID)
		}
	}
	d := g.Descriptor()
	if key == "" || key == d.StartKey || !d.Contains(key) {
		return left, right, fmt.Errorf("split key %q must lie strictly inside range %d [%q, %q)", key, d.ID, d.StartKey, d.EndKey)
	}
	newID, err := n.newRangeID(ctx)
	if err != nil {
		return left, right, err
	}
	res, _, err := n.proposeGroup(ctx, g, multiraft.Command{Op: "split", Key: key, Split: &multiraft.SplitCommand{NewRangeID: newID}})
	if err != nil {
		return left, right, err
	}
	if res.err != nil {
		return left, right, res.err
	}
	child, ok := n.manager.Group(newID)
	if !ok {
		return left, right, fmt.Errorf("range %d was not created", newID)
	}
	return g.Descriptor(), child.Descriptor(), nil
}

// newRangeID picks an ID no range has used. With a metadata service the ID
// comes from its replicated counter, so concurrent splits started on
// different nodes can never pick the same ID.
func (n *Node) newRangeID(ctx context.Context) (uint64, error) {
	var maxID uint64
	for _, g := range n.manager.Groups() {
		if id := g.Descriptor().ID; id > maxID {
			maxID = id
		}
	}
	if n.metadataAPI == nil {
		return maxID + 1, nil
	}
	if snap, err := n.metadataRanges(ctx); err == nil {
		for _, r := range snap.Ranges {
			if r.ID > maxID {
				maxID = r.ID
			}
		}
	}
	for i := 0; i < 1000; i++ {
		var out struct {
			Timestamp uint64 `json:"timestamp"`
		}
		if err := n.metadataAPI.Request(ctx, "/internal/timestamps/next", map[string]any{}, &out); err != nil {
			return 0, fmt.Errorf("allocate range ID: %w", err)
		}
		if out.Timestamp > maxID {
			return out.Timestamp, nil
		}
	}
	return 0, fmt.Errorf("allocate range ID: counter did not pass %d", maxID)
}

// Metadata view used by the topology reconciler.
type metaRange struct {
	ID         uint64   `json:"id"`
	StartKey   *string  `json:"startKey"`
	EndKey     *string  `json:"endKey"`
	ReplicaIDs []uint64 `json:"replicaIds"`
	LeaderID   uint64   `json:"leaderId"`
}

func (m metaRange) start() string {
	if m.StartKey == nil {
		return ""
	}
	return *m.StartKey
}

func (m metaRange) end() string {
	if m.EndKey == nil {
		return ""
	}
	return *m.EndKey
}

type metaSnapshot struct {
	Version int64       `json:"version"`
	Ranges  []metaRange `json:"ranges"`
}

func (n *Node) metadataRanges(ctx context.Context) (*metaSnapshot, error) {
	var out metaSnapshot
	err := n.metadataAPI.Request(ctx, "/api/metadata/ranges", nil, &out)
	return &out, err
}

func keyOrNil(k string) any {
	if k == "" {
		return nil
	}
	return k
}

// publishSplits makes the metadata map match splits that this node, as the
// leader of the parent range, has applied. It sends at most one change per
// call. done reports whether it changed anything.
func (n *Node) publishSplits(ctx context.Context, snap *metaSnapshot) (done bool, err error) {
	byID := map[uint64]metaRange{}
	for _, r := range snap.Ranges {
		byID[r.ID] = r
	}
	groups := n.manager.Groups()
	for _, g := range groups {
		if !g.IsLeader() {
			continue
		}
		d := g.Descriptor()
		mr, ok := byID[d.ID]
		if !ok || (mr.start() == d.StartKey && mr.end() == d.EndKey) {
			continue
		}
		if mr.start() != d.StartKey || d.EndKey == "" || (mr.end() != "" && d.EndKey >= mr.end()) {
			continue // not a split of this range; leave it to an operator
		}
		// Collect the local ranges that now cover [d.EndKey, mr.end()).
		var covering []multiraft.RangeDescriptor
		for _, o := range groups {
			od := o.Descriptor()
			if od.StartKey >= d.EndKey && (mr.end() == "" || od.StartKey < mr.end()) {
				covering = append(covering, od)
			}
		}
		sort.Slice(covering, func(i, j int) bool { return covering[i].StartKey < covering[j].StartKey })
		next := d.EndKey
		complete := true
		for _, c := range covering {
			if c.StartKey != next {
				complete = false
				break
			}
			if _, exists := byID[c.ID]; exists || !n.descendsFrom(c.ID, d.ID) {
				complete = false
				break
			}
			next = c.EndKey
			if next == "" {
				break
			}
		}
		if !complete || next != mr.end() {
			continue // a child is not created here yet; try again next tick
		}
		leaderOf := func(id uint64) uint64 {
			if og, ok := n.manager.Group(id); ok {
				lead := og.LeaderID()
				for _, r := range mr.ReplicaIDs {
					if r == lead {
						return lead
					}
				}
			}
			return 0
		}
		ranges := []map[string]any{{
			"id": d.ID, "startKey": keyOrNil(d.StartKey), "endKey": keyOrNil(d.EndKey),
			"replicaIds": mr.ReplicaIDs, "leaderId": leaderOf(d.ID),
		}}
		for _, c := range covering {
			ranges = append(ranges, map[string]any{
				"id": c.ID, "startKey": keyOrNil(c.StartKey), "endKey": keyOrNil(c.EndKey),
				"replicaIds": mr.ReplicaIDs, "leaderId": leaderOf(c.ID),
			})
		}
		body := map[string]any{
			"type": "replace_ranges", "expectedVersion": snap.Version,
			"removeRangeIds": []uint64{d.ID}, "ranges": ranges,
		}
		if err := n.metadataAPI.Request(ctx, "/api/metadata/commands", body, nil); err != nil {
			var httpErr *transactions.MetadataHTTPError
			if errors.As(err, &httpErr) && httpErr.Status == http.StatusConflict {
				return false, nil // version moved or transactions still open; retry next tick
			}
			return false, err
		}
		log.Printf("published split of range %d to metadata: %d ranges now cover [%q, %q)", d.ID, len(ranges), d.StartKey, mr.end())
		return true, nil
	}
	return false, nil
}

// autoSplitLoop splits ranges this node leads once they hold more than
// threshold live keys, at their median key.
func (n *Node) autoSplitLoop(ctx context.Context, threshold int) {
	t := time.NewTicker(5 * time.Second)
	defer t.Stop()
	for {
		select {
		case <-ctx.Done():
			return
		case <-t.C:
		}
		for _, g := range n.manager.Groups() {
			if !g.IsLeader() {
				continue
			}
			st, ok := g.Storage().(*multiraft.PebbleStorage)
			if !ok {
				continue
			}
			median, count, err := st.MedianKey()
			if err != nil || count <= threshold {
				continue
			}
			d := g.Descriptor()
			if median == d.StartKey || !d.Contains(median) {
				continue
			}
			sctx, cancel := context.WithTimeout(ctx, 10*time.Second)
			left, right, err := n.SplitRange(sctx, d.ID, median)
			cancel()
			if err != nil {
				log.Printf("auto-split of range %d (%d keys) failed: %v", d.ID, count, err)
				continue
			}
			log.Printf("auto-split range %d (%d keys) at %q into %d and %d", d.ID, count, median, left.ID, right.ID)
			break // one split per tick
		}
	}
}

// Leadership rebalancing

// leaderCounts returns, for every node, how many ranges it leads, and the
// ranges each node leads.
func (n *Node) leaderCounts() (map[uint64]int, map[uint64][]uint64) {
	counts := map[uint64]int{}
	led := map[uint64][]uint64{}
	for id := range n.cfg.Peers {
		counts[id] = 0
	}
	for _, g := range n.manager.Groups() {
		if lead := g.LeaderID(); lead != raft.None {
			counts[lead]++
			led[lead] = append(led[lead], g.Descriptor().ID)
		}
	}
	return counts, led
}

type leaderMove struct {
	RangeID uint64 `json:"rangeId"`
	From    uint64 `json:"from"`
	To      uint64 `json:"to"`
}

// planRebalance moves leadership from the busiest to the least busy node
// until no node leads more than one range above any other.
func (n *Node) planRebalance() []leaderMove {
	counts, led := n.leaderCounts()
	var moves []leaderMove
	for {
		var maxN, minN uint64
		for id := range counts {
			if maxN == 0 || counts[id] > counts[maxN] || (counts[id] == counts[maxN] && id < maxN) {
				maxN = id
			}
			if minN == 0 || counts[id] < counts[minN] || (counts[id] == counts[minN] && id < minN) {
				minN = id
			}
		}
		if maxN == 0 || counts[maxN]-counts[minN] <= 1 || len(led[maxN]) == 0 {
			return moves
		}
		// Move a range that the least busy node also replicates.
		pick := -1
		for i := len(led[maxN]) - 1; i >= 0; i-- {
			if containsID(n.rangeReplicas(led[maxN][i]), minN) {
				pick = i
				break
			}
		}
		if pick < 0 {
			return moves
		}
		rid := led[maxN][pick]
		led[maxN] = append(led[maxN][:pick], led[maxN][pick+1:]...)
		counts[maxN]--
		counts[minN]++
		moves = append(moves, leaderMove{RangeID: rid, From: maxN, To: minN})
	}
}

// transferLeader moves leadership of a range this node leads to target and
// waits up to timeout for the new leader to take over.
func (n *Node) transferLeader(ctx context.Context, g *multiraft.Group, target uint64, timeout time.Duration) error {
	if !containsID(n.rangeReplicas(g.Descriptor().ID), target) {
		return fmt.Errorf("node %d is not a replica of range %d", target, g.Descriptor().ID)
	}
	if g.LeaderID() == target {
		return nil
	}
	if !g.IsLeader() {
		return fmt.Errorf("node %d does not lead range %d", n.cfg.NodeID, g.Descriptor().ID)
	}
	g.TransferLeader(ctx, target)
	deadline := time.Now().Add(timeout)
	for time.Now().Before(deadline) {
		if g.LeaderID() == target {
			return nil
		}
		select {
		case <-ctx.Done():
			return ctx.Err()
		case <-time.After(50 * time.Millisecond):
		}
	}
	return fmt.Errorf("range %d: leadership did not move to node %d within %s", g.Descriptor().ID, target, timeout)
}

// autoRebalanceLoop hands off one range at a time while this node leads more
// than its fair share. Every node runs the same rule, so leadership spreads
// out without central coordination.
func (n *Node) autoRebalanceLoop(ctx context.Context, interval time.Duration) {
	t := time.NewTicker(interval)
	defer t.Stop()
	for {
		select {
		case <-ctx.Done():
			return
		case <-t.C:
		}
		counts, led := n.leaderCounts()
		total := 0
		for _, c := range counts {
			total += c
		}
		fair := (total + len(counts) - 1) / len(counts)
		self := n.cfg.NodeID
		if counts[self] <= fair || len(led[self]) == 0 {
			continue
		}
		var target uint64
		for id, c := range counts {
			if id != self && (target == 0 || c < counts[target] || (c == counts[target] && id < target)) {
				target = id
			}
		}
		if target == 0 || counts[target] >= counts[self]-1 {
			continue
		}
		rid := led[self][len(led[self])-1]
		if g, ok := n.manager.Group(rid); ok {
			if err := n.transferLeader(ctx, g, target, 3*time.Second); err != nil {
				log.Printf("auto-rebalance: %v", err)
			} else {
				log.Printf("auto-rebalance: moved leadership of range %d to node %d", rid, target)
			}
		}
	}
}

// descendsFrom reports whether range id was created, directly or through
// further splits, by splitting ancestor.
func (n *Node) descendsFrom(id, ancestor uint64) bool {
	n.smu.Lock()
	defer n.smu.Unlock()
	for i := 0; i < 64; i++ {
		p, ok := n.parents[id]
		if !ok {
			return false
		}
		if p == ancestor {
			return true
		}
		id = p
	}
	return false
}
