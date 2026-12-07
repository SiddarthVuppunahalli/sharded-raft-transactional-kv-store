package client

import (
	"context"
	"net"
	"testing"
	"time"

	"github.com/SiddarthVuppunahalli/sharded-raft-transactional-kv-store/api/kvpb"
	"google.golang.org/grpc"
	"google.golang.org/grpc/credentials/insecure"
	"google.golang.org/grpc/test/bufconn"
)

type placementAdmin struct {
	kvpb.UnimplementedAdminServer
	id uint64
}

func (a *placementAdmin) Status(context.Context, *kvpb.StatusRequest) (*kvpb.StatusResponse, error) {
	d := &kvpb.RangeDescriptor{RangeId: a.id, ReplicaNodeIds: []uint64{a.id}}
	if a.id == 1 {
		d.EndKey = []byte("m")
	} else {
		d.StartKey = []byte("m")
	}
	return &kvpb.StatusResponse{NodeId: a.id, Ranges: []*kvpb.RangeStatus{{Range: d, LeaderNodeId: a.id, RaftState: "StateLeader"}}}, nil
}
func TestRefreshMergesDisjointPlacementsAndKeepsKnownUnavailableRange(t *testing.T) {
	c, err := New([]string{"node1", "node2"})
	if err != nil {
		t.Fatal(err)
	}
	defer c.Close()
	var servers []*grpc.Server
	for i, addr := range c.addrs {
		l := bufconn.Listen(1 << 20)
		s := grpc.NewServer()
		servers = append(servers, s)
		kvpb.RegisterAdminServer(s, &placementAdmin{id: uint64(i + 1)})
		go s.Serve(l)
		conn, err := grpc.NewClient("passthrough:///"+addr, grpc.WithTransportCredentials(insecure.NewCredentials()), grpc.WithContextDialer(func(ctx context.Context, _ string) (net.Conn, error) { return l.DialContext(ctx) }))
		if err != nil {
			t.Fatal(err)
		}
		c.conns[addr] = conn
		t.Cleanup(func() { s.Stop(); _ = l.Close() })
	}
	ctx, cancel := context.WithTimeout(context.Background(), 3*time.Second)
	defer cancel()
	if err := c.Refresh(ctx); err != nil || c.RangeCount() != 2 {
		t.Fatalf("ranges=%d err=%v", c.RangeCount(), err)
	}
	servers[1].Stop()
	if err := c.Refresh(ctx); err != nil || c.RangeCount() != 2 {
		t.Fatalf("lost cached range: %d %v", c.RangeCount(), err)
	}
}
