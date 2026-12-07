package client

import (
	"context"
	"net"
	"sync/atomic"
	"testing"
	"time"

	"github.com/SiddarthVuppunahalli/sharded-raft-transactional-kv-store/api/kvpb"
	"google.golang.org/grpc"
	"google.golang.org/grpc/credentials/insecure"
	"google.golang.org/grpc/test/bufconn"
)

type routedGetServer struct {
	kvpb.UnimplementedKVServer
	routing *kvpb.RoutingError
	found   bool
	calls   atomic.Int32
}

func (s *routedGetServer) Get(context.Context, *kvpb.GetRequest) (*kvpb.GetResponse, error) {
	s.calls.Add(1)
	if s.routing != nil {
		// A redirect is a successful gRPC envelope, but contains no KV result.
		return &kvpb.GetResponse{RoutingError: s.routing}, nil
	}
	return &kvpb.GetResponse{RangeId: 1, Found: s.found, Value: []byte("recovered")}, nil
}

func connectGetServer(t *testing.T, c *Client, address string, service *routedGetServer) {
	t.Helper()
	listener := bufconn.Listen(1 << 20)
	server := grpc.NewServer()
	kvpb.RegisterKVServer(server, service)
	done := make(chan struct{})
	go func() { defer close(done); _ = server.Serve(listener) }()
	conn, err := grpc.NewClient("passthrough:///"+address, grpc.WithTransportCredentials(insecure.NewCredentials()), grpc.WithContextDialer(func(ctx context.Context, _ string) (net.Conn, error) { return listener.DialContext(ctx) }))
	if err != nil {
		t.Fatal(err)
	}
	c.conns[address] = conn
	t.Cleanup(func() { _ = conn.Close(); server.Stop(); _ = listener.Close(); <-done })
}

func TestGetRetriesRoutingResponsesInsteadOfReturningNotFound(t *testing.T) {
	for _, code := range []kvpb.RoutingError_Code{kvpb.RoutingError_NOT_LEADER, kvpb.RoutingError_NO_QUORUM, kvpb.RoutingError_RANGE_NOT_FOUND} {
		t.Run(code.String(), func(t *testing.T) {
			c, err := New([]string{"leader", "follower"})
			if err != nil {
				t.Fatal(err)
			}
			leader := &routedGetServer{found: true}
			follower := &routedGetServer{routing: &kvpb.RoutingError{Code: code, LeaderHintNodeId: 1}}
			connectGetServer(t, c, "leader", leader)
			connectGetServer(t, c, "follower", follower)
			// Empty routing cache means round robin tries the follower first.
			ctx, cancel := context.WithTimeout(context.Background(), time.Second)
			defer cancel()
			value, found, err := c.Get(ctx, []byte("b-recovered"))
			if err != nil || !found || string(value) != "recovered" {
				t.Fatalf("redirect became a false absence: value=%q found=%v err=%v", value, found, err)
			}
			if follower.calls.Load() != 1 || leader.calls.Load() != 1 {
				t.Fatalf("did not retry leader: follower=%d leader=%d", follower.calls.Load(), leader.calls.Load())
			}
		})
	}
}

func TestGetStillReturnsRealNotFound(t *testing.T) {
	c, err := New([]string{"leader"})
	if err != nil {
		t.Fatal(err)
	}
	leader := &routedGetServer{found: false}
	connectGetServer(t, c, "leader", leader)
	ctx, cancel := context.WithTimeout(context.Background(), time.Second)
	defer cancel()
	_, found, err := c.Get(ctx, []byte("absent"))
	if err != nil || found || leader.calls.Load() != 1 {
		t.Fatalf("real absence changed: found=%v err=%v", found, err)
	}
}

func TestGetRefreshesAStaleCachedLeaderFromAKnownHint(t *testing.T) {
	c, err := New([]string{"leader", "follower"})
	if err != nil {
		t.Fatal(err)
	}
	c.ranges = []*kvpb.RangeStatus{{Range: &kvpb.RangeDescriptor{RangeId: 1}, LeaderNodeId: 2}}
	leader := &routedGetServer{found: true}
	follower := &routedGetServer{routing: &kvpb.RoutingError{Code: kvpb.RoutingError_NOT_LEADER, LeaderHintNodeId: 1, LeaderHintAddr: "untrusted.invalid:9999"}}
	connectGetServer(t, c, "leader", leader)
	connectGetServer(t, c, "follower", follower)
	ctx, cancel := context.WithTimeout(context.Background(), time.Second)
	defer cancel()
	for range 2 {
		value, found, err := c.Get(ctx, []byte("b-recovered"))
		if err != nil || !found || string(value) != "recovered" {
			t.Fatalf("cached redirect: %q %v %v", value, found, err)
		}
	}
	if c.ranges[0].LeaderNodeId != 1 || follower.calls.Load() != 1 || leader.calls.Load() != 2 {
		t.Fatal("known leader hint was not remembered")
	}
}
