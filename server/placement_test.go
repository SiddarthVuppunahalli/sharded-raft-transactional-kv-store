package server

import (
	"context"
	"encoding/json"
	"fmt"
	"io"
	"net"
	"net/http"
	"strings"
	"sync"
	"testing"
	"time"

	"github.com/SiddarthVuppunahalli/sharded-raft-transactional-kv-store/api/kvpb"
	"github.com/SiddarthVuppunahalli/sharded-raft-transactional-kv-store/multiraft"
	"github.com/SiddarthVuppunahalli/sharded-raft-transactional-kv-store/transactions"
	"google.golang.org/grpc"
	"google.golang.org/grpc/credentials/insecure"
	"google.golang.org/grpc/test/bufconn"
)

func TestPublicCoordinatorAcrossRangesNotHostedLocally(t *testing.T) {
	fixture := &transactionMetadataFixture{records: map[string]transactions.Record{}, replicaSets: map[uint64][]uint64{1: {1}, 2: {2}}}
	metadata := metadataFailoverTransport(func(req *http.Request) (*http.Response, error) {
		if req.URL.Path == "/be/api/metadata/lookup" {
			b := transactions.MetadataRange{ID: 1, EndKey: "m", ReplicaIDs: []uint64{1}, LeaderID: 1}
			if req.URL.Query().Get("key") >= "m" {
				b = transactions.MetadataRange{ID: 2, StartKey: "m", ReplicaIDs: []uint64{2}, LeaderID: 2}
			}
			data, _ := json.Marshal(transactions.Route{Version: 1, Range: b})
			return &http.Response{StatusCode: 200, Header: http.Header{}, Body: io.NopCloser(strings.NewReader(string(data)))}, nil
		}
		return fixture.RoundTrip(req)
	})
	listeners := map[string]*bufconn.Listener{"node1": bufconn.Listen(1 << 20), "node2": bufconn.Listen(1 << 20)}
	dialer := grpc.WithContextDialer(func(ctx context.Context, addr string) (net.Conn, error) {
		for key, l := range listeners {
			if strings.Contains(addr, key) {
				return l.DialContext(ctx)
			}
		}
		return nil, fmt.Errorf("unknown node %s", addr)
	})
	ctx, cancel := context.WithCancel(context.Background())
	dirs := []string{t.TempDir(), t.TempDir()}
	var nodes []*Node
	var servers []*grpc.Server
	var wg sync.WaitGroup
	t.Cleanup(func() {
		cancel()
		for _, s := range servers {
			s.Stop()
		}
		for _, n := range nodes {
			n.manager.Stop()
			n.transport.Close()
			n.txns.remote.Close()
		}
		wg.Wait()
		for _, n := range nodes {
			n.closeStorages()
		}
		for _, l := range listeners {
			_ = l.Close()
		}
	})
	for id := uint64(1); id <= 2; id++ {
		n, err := NewNode(Config{NodeID: id, Peers: map[uint64]string{1: "passthrough:///node1", 2: "passthrough:///node2"},
			Ranges: []multiraft.RangeDescriptor{{ID: 1, EndKey: "m"}, {ID: 2, StartKey: "m"}}, RangeReplicas: map[uint64][]uint64{1: {1}, 2: {2}},
			DataDir: dirs[id-1], EnableTransactions: true, EnableTopologyFencing: true, MetadataURL: "https://metadata.test/be", MetadataHTTPClient: &http.Client{Transport: metadata}})
		if err != nil {
			t.Fatal(err)
		}
		nodes = append(nodes, n)
		if len(n.manager.Groups()) != 1 || n.manager.Groups()[0].Descriptor().ID != id {
			t.Fatal("node hosted an unassigned range")
		}
		n.txns.remote.DialOptions = []grpc.DialOption{dialer}
		s := grpc.NewServer()
		servers = append(servers, s)
		kvpb.RegisterKVServer(s, &kvService{n: n})
		kvpb.RegisterTxnParticipantServer(s, n.cfg.Participant)
		l := listeners[fmt.Sprintf("node%d", id)]
		wg.Add(1)
		go func() { defer wg.Done(); _ = s.Serve(l) }()
		wg.Add(1)
		go func() { defer wg.Done(); n.applyLoop(ctx) }()
		for _, g := range n.manager.Groups() {
			wg.Add(1)
			go func() { defer wg.Done(); _ = g.Run(ctx) }()
		}
	}
	deadline := time.Now().Add(5 * time.Second)
	for !nodes[0].manager.Groups()[0].IsLeader() || !nodes[1].manager.Groups()[0].IsLeader() {
		if time.Now().After(deadline) {
			t.Fatal("no range leader")
		}
		time.Sleep(10 * time.Millisecond)
	}
	conn, err := grpc.NewClient("passthrough:///node1", dialer, grpc.WithTransportCredentials(insecure.NewCredentials()))
	if err != nil {
		t.Fatal(err)
	}
	defer conn.Close()
	kv := kvpb.NewKVClient(conn)
	callCtx, stop := context.WithTimeout(ctx, 10*time.Second)
	defer stop()
	result, err := kv.Txn(callCtx, &kvpb.TxnRequest{TxnId: "different-placement", Ops: []*kvpb.TxnOp{txnPut("apple", "90"), txnPut("zebra", "110")}})
	if err != nil || result.Status != kvpb.TxnStatus_COMMITTED {
		t.Fatalf("%+v %v", result, err)
	}
	for i, key := range []string{"apple", "zebra"} {
		v, err := nodes[i].transactionalRead(callCtx, key, 0)
		if err != nil || string(v.Value) != []string{"90", "110"}[i] {
			t.Fatalf("%+v %v", v, err)
		}
	}
	wrong := transactions.RangeBinding{ID: 2, StartKey: "m", ReplicaIDs: []uint64{1, 2}}
	if nodes[0].validateRoutedBinding(wrong) == nil {
		t.Fatal("coordinator accepted wrong remote placement")
	}
}
