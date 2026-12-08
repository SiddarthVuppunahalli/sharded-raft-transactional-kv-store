package server

import (
	"context"
	"fmt"
	"testing"
	"time"

	"github.com/SiddarthVuppunahalli/sharded-raft-transactional-kv-store/client"
	"github.com/SiddarthVuppunahalli/sharded-raft-transactional-kv-store/multiraft"
	"github.com/SiddarthVuppunahalli/sharded-raft-transactional-kv-store/transactions"
)

// waitRange waits until every node hosts rangeID with an elected leader.
func waitRange(t *testing.T, nodes map[uint64]*Node, rangeID uint64) {
	t.Helper()
	deadline := time.Now().Add(10 * time.Second)
	for time.Now().Before(deadline) {
		ready := true
		for _, n := range nodes {
			g, ok := n.manager.Group(rangeID)
			if !ok || g.LeaderID() == 0 {
				ready = false
			}
		}
		if ready {
			return
		}
		time.Sleep(50 * time.Millisecond)
	}
	t.Fatalf("range %d did not start on every node", rangeID)
}

func getEventually(t *testing.T, ctx context.Context, c *client.Client, key, want string) {
	t.Helper()
	deadline := time.Now().Add(10 * time.Second)
	for {
		gctx, cancel := context.WithTimeout(ctx, 2*time.Second)
		v, found, err := c.Get(gctx, []byte(key))
		cancel()
		if err == nil && found && string(v) == want {
			return
		}
		if time.Now().After(deadline) {
			t.Fatalf("get %s = %q found=%v err=%v, want %q", key, v, found, err, want)
		}
		_ = c.Refresh(ctx)
		time.Sleep(100 * time.Millisecond)
	}
}

// TestSplitPebbleRangeSurvivesRestart splits a live range of a Pebble-backed
// cluster, checks data on both sides of the split point, restarts a node from
// disk and checks it comes back with the split ranges and their data.
func TestSplitPebbleRangeSurvivesRestart(t *testing.T) {
	addrs := freeAddrs(t, 3)
	peers := map[uint64]string{}
	for i, a := range addrs {
		peers[uint64(i+1)] = a
	}
	ranges := []multiraft.RangeDescriptor{{ID: 1, StartKey: "", EndKey: "m"}, {ID: 2, StartKey: "m"}}
	dirs := map[uint64]string{}
	cancels := map[uint64]context.CancelFunc{}
	nodes := map[uint64]*Node{}
	start := func(id uint64) {
		node, err := NewNode(Config{NodeID: id, ListenAddr: peers[id], Peers: peers, Ranges: ranges, DataDir: dirs[id]})
		if err != nil {
			t.Fatalf("start node %d: %v", id, err)
		}
		ctx, cancel := context.WithCancel(context.Background())
		cancels[id] = cancel
		nodes[id] = node
		go func() { _ = node.Serve(ctx) }()
	}
	for id := range peers {
		dirs[id] = t.TempDir()
		start(id)
	}
	t.Cleanup(func() {
		for _, c := range cancels {
			c()
		}
		time.Sleep(300 * time.Millisecond) // let Pebble close before TempDir cleanup
	})

	c, err := client.New(addrs)
	if err != nil {
		t.Fatal(err)
	}
	defer c.Close()
	waitLeaders(t, c, 2)
	ctx, cancel := context.WithTimeout(context.Background(), 60*time.Second)
	defer cancel()
	keys := []string{"apple", "banana", "cherry", "grape", "kiwi", "lemon", "mango", "zebra"}
	for _, k := range keys {
		if err := c.Put(ctx, []byte(k), []byte("v-"+k)); err != nil {
			t.Fatalf("put %s: %v", k, err)
		}
	}

	left, right, err := nodes[2].SplitRange(ctx, 0, "grape")
	if err != nil {
		t.Fatalf("split: %v", err)
	}
	if left.ID != 1 || left.EndKey != "grape" || right.StartKey != "grape" || right.EndKey != "m" {
		t.Fatalf("split produced %+v and %+v", left, right)
	}
	waitRange(t, nodes, right.ID)
	for id, n := range nodes {
		g, _ := n.manager.Group(1)
		if d := g.Descriptor(); d.EndKey != "grape" {
			t.Fatalf("node %d: range 1 = %+v after split", id, d)
		}
	}

	// Transaction routing accepts the split ranges as they are now, even
	// though neither matches the startup configuration.
	for id, n := range nodes {
		for _, d := range []multiraft.RangeDescriptor{left, right} {
			b := transactions.RangeBinding{ID: d.ID, StartKey: d.StartKey, EndKey: d.EndKey, ReplicaIDs: []uint64{1, 2, 3}}
			if err := n.validateRoutedBinding(b); err != nil {
				t.Fatalf("node %d: routed binding of split range %d: %v", id, d.ID, err)
			}
		}
		stale := transactions.RangeBinding{ID: 1, StartKey: "", EndKey: "m", ReplicaIDs: []uint64{1, 2, 3}}
		if n.validateRoutedBinding(stale) == nil {
			t.Fatalf("node %d accepted range 1's pre-split boundaries", id)
		}
	}

	// Splitting again at a key that is not strictly inside a range fails.
	if _, _, err := nodes[1].SplitRange(ctx, right.ID, "apple"); err == nil {
		t.Fatal("split outside the range succeeded")
	}

	_ = c.Refresh(ctx)
	for _, k := range keys {
		getEventually(t, ctx, c, k, "v-"+k)
	}
	if err := c.Put(ctx, []byte("honeydew"), []byte("new")); err != nil {
		t.Fatalf("write to new range: %v", err)
	}
	if err := c.Put(ctx, []byte("fig"), []byte("new")); err != nil {
		t.Fatalf("write to shrunk range: %v", err)
	}

	// Restart node 3 from disk: it must rediscover three ranges and serve
	// data from the new one on its own.
	cancels[3]()
	time.Sleep(500 * time.Millisecond)
	start(3)
	if got := len(nodes[3].manager.Groups()); got != 3 {
		t.Fatalf("restarted node hosts %d ranges, want 3", got)
	}
	if g, ok := nodes[3].manager.Group(right.ID); !ok || g.Descriptor() != right {
		t.Fatalf("restarted node lost range %d", right.ID)
	}
	only3, _ := client.New([]string{addrs[2]})
	defer only3.Close()
	for _, kv := range [][2]string{{"honeydew", "new"}, {"kiwi", "v-kiwi"}, {"fig", "new"}, {"zebra", "v-zebra"}} {
		getEventually(t, ctx, only3, kv[0], kv[1])
	}

	// Leadership of the new range can be moved to any replica.
	waitRange(t, nodes, right.ID)
	g, _ := nodes[1].manager.Group(right.ID)
	target := uint64(1)
	if g.LeaderID() == 1 {
		target = 2
	}
	if err := nodes[1].moveLeader(ctx, g, target, false); err != nil {
		// Node 1 forwards to the leader only over HTTP, which this test does
		// not start; transfer on the leader itself instead.
		leader := nodes[g.LeaderID()]
		lg, _ := leader.manager.Group(right.ID)
		if err := leader.transferLeader(ctx, lg, target, 5*time.Second); err != nil {
			t.Fatalf("transfer leadership: %v", err)
		}
	}
}

// TestSplitInMemoryAndRebalancePlan splits an in-memory range and checks the
// rebalance plan never leaves a node more than one leader ahead.
func TestSplitInMemoryAndRebalancePlan(t *testing.T) {
	tc := startCluster(t, 3)
	c, err := client.New(tc.addrs)
	if err != nil {
		t.Fatal(err)
	}
	defer c.Close()
	waitLeaders(t, c, 2)
	ctx, cancel := context.WithTimeout(context.Background(), 30*time.Second)
	defer cancel()
	for i := 0; i < 4; i++ {
		_, right, err := tc.nodes[1].SplitRange(ctx, 0, fmt.Sprintf("s%d", i))
		if err != nil {
			t.Fatalf("split %d: %v", i, err)
		}
		waitRange(t, tc.nodes, right.ID)
	}
	if got := len(tc.nodes[1].manager.Groups()); got != 6 {
		t.Fatalf("node 1 hosts %d ranges after 4 splits, want 6", got)
	}
	for _, g := range tc.nodes[1].manager.Groups() {
		waitRange(t, tc.nodes, g.Descriptor().ID)
	}
	if err := c.Put(ctx, []byte("s2-key"), []byte("x")); err != nil {
		t.Fatal(err)
	}
	getEventually(t, ctx, c, "s2-key", "x")

	moves := tc.nodes[1].planRebalance()
	counts, _ := tc.nodes[1].leaderCounts()
	for _, m := range moves {
		counts[m.From]--
		counts[m.To]++
	}
	lo, hi := 1<<30, 0
	for _, v := range counts {
		lo, hi = min(lo, v), max(hi, v)
	}
	if hi-lo > 1 {
		t.Fatalf("leaders per node after plan = %v", counts)
	}
}
