package client

import (
	"context"
	"net"
	"sync"
	"testing"
	"time"

	"github.com/SiddarthVuppunahalli/sharded-raft-transactional-kv-store/api/kvpb"
	"google.golang.org/grpc"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/credentials/insecure"
	"google.golang.org/grpc/status"
	"google.golang.org/grpc/test/bufconn"
)

type delayedPutServer struct {
	kvpb.UnimplementedKVServer
	delay time.Duration
	mu    sync.Mutex
	ids   []string
}

func (s *delayedPutServer) Put(ctx context.Context, req *kvpb.PutRequest) (*kvpb.PutResponse, error) {
	s.mu.Lock()
	s.ids = append(s.ids, req.RequestId)
	s.mu.Unlock()
	timer := time.NewTimer(s.delay)
	defer timer.Stop()
	select {
	case <-ctx.Done():
		return nil, status.FromContextError(ctx.Err()).Err()
	case <-timer.C:
		return &kvpb.PutResponse{}, nil
	}
}

func putTimeoutClient(t *testing.T, services ...*delayedPutServer) *Client {
	t.Helper()
	addresses := []string{"slow", "fallback"}[:len(services)]
	c, err := New(addresses)
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(c.Close)
	for i, service := range services {
		listener := bufconn.Listen(1 << 20)
		server := grpc.NewServer()
		kvpb.RegisterKVServer(server, service)
		go server.Serve(listener)
		t.Cleanup(func() { server.Stop(); _ = listener.Close() })
		conn, err := grpc.NewClient("passthrough:///"+addresses[i],
			grpc.WithTransportCredentials(insecure.NewCredentials()),
			grpc.WithContextDialer(func(ctx context.Context, _ string) (net.Conn, error) { return listener.DialContext(ctx) }))
		if err != nil {
			t.Fatal(err)
		}
		c.conns[addresses[i]] = conn
	}
	// Ensure the delayed node is tried first, rather than round-robin fallback.
	c.ranges = []*kvpb.RangeStatus{{Range: &kvpb.RangeDescriptor{RangeId: 1}, LeaderNodeId: 1}}
	return c
}

func TestDefaultTimeoutAllowsTransactionalWriteLongerThanOneSecond(t *testing.T) {
	c := putTimeoutClient(t, &delayedPutServer{delay: 1100 * time.Millisecond})
	ctx, cancel := context.WithTimeout(context.Background(), 3*time.Second)
	defer cancel()
	if err := c.Put(ctx, []byte("apple"), []byte("value")); err != nil {
		t.Fatalf("slow transaction was prematurely canceled: %v", err)
	}
}

func TestCallerDeadlineStillBoundsLongAttempt(t *testing.T) {
	c := putTimeoutClient(t, &delayedPutServer{delay: time.Second})
	ctx, cancel := context.WithTimeout(context.Background(), 80*time.Millisecond)
	defer cancel()
	started := time.Now()
	if err := c.Put(ctx, []byte("apple"), []byte("value")); status.Code(err) != codes.DeadlineExceeded {
		t.Fatalf("wanted caller deadline, got %v", err)
	}
	if time.Since(started) > time.Second {
		t.Fatal("attempt exceeded the shorter caller deadline")
	}
}

func TestAttemptOverrideFailsOverAndPreservesWriteIdentity(t *testing.T) {
	slow, fast := &delayedPutServer{delay: time.Second}, &delayedPutServer{}
	c := putTimeoutClient(t, slow, fast)
	c.AttemptTimeout = 200 * time.Millisecond
	ctx, cancel := context.WithTimeout(context.Background(), 3*time.Second)
	defer cancel()
	if err := c.Put(ctx, []byte("apple"), []byte("value")); err != nil {
		t.Fatal(err)
	}
	slow.mu.Lock()
	defer slow.mu.Unlock()
	fast.mu.Lock()
	defer fast.mu.Unlock()
	if len(slow.ids) != 1 || len(fast.ids) != 1 || slow.ids[0] == "" || slow.ids[0] != fast.ids[0] {
		t.Fatalf("write identity changed across timeout fallback: %v / %v", slow.ids, fast.ids)
	}
}
