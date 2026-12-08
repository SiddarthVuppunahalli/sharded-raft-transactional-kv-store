package server

import (
	"strconv"

	"github.com/prometheus/client_golang/prometheus"
)

var raftMetrics = []*prometheus.Desc{
	prometheus.NewDesc("kv_raft_leader_id", "Locally observed leader ID; zero means unknown. Not proof of quorum.", []string{"node_id", "range_id"}, nil),
	prometheus.NewDesc("kv_raft_term", "Locally observed Raft term.", []string{"node_id", "range_id"}, nil),
	prometheus.NewDesc("kv_raft_commit_index", "Locally observed Raft commit index.", []string{"node_id", "range_id"}, nil),
	prometheus.NewDesc("kv_raft_applied_index", "Index applied by this node's application state machine.", []string{"node_id", "range_id"}, nil),
}

type raftCollector struct{ node *Node }

func (c *raftCollector) Describe(ch chan<- *prometheus.Desc) {
	for _, d := range raftMetrics {
		ch <- d
	}
}
func (c *raftCollector) Collect(ch chan<- prometheus.Metric) {
	n := c.node
	for _, g := range n.manager.Groups() {
		id := g.Descriptor().ID
		st := g.Status()
		values := []uint64{st.Lead, st.Term, st.Commit, n.appliedIndexOf(id)}
		for i, value := range values {
			ch <- prometheus.MustNewConstMetric(raftMetrics[i], prometheus.GaugeValue, float64(value), strconv.FormatUint(n.cfg.NodeID, 10), strconv.FormatUint(id, 10))
		}
	}
}
