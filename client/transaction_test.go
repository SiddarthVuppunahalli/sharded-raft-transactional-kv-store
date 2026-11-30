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

type retryTxnServer struct {
	kvpb.UnimplementedKVServer
	mu   sync.Mutex
	ids  []string
	fail bool
}

func (s *retryTxnServer) Txn(_ context.Context, req *kvpb.TxnRequest) (*kvpb.TxnResponse, error) {
	s.mu.Lock()
	defer s.mu.Unlock()
	s.ids = append(s.ids, req.TxnId)
	if s.fail {
		s.fail = false
		return nil, status.Error(codes.Unavailable, "lost committed response")
	}
	return &kvpb.TxnResponse{TxnId: []byte(req.TxnId), Status: kvpb.TxnStatus_COMMITTED}, nil
}
func TestTxnClientRetainsRetryIDWithoutReusingTemplateID(t *testing.T) {
	listener := bufconn.Listen(1 << 20)
	server := grpc.NewServer()
	service := &retryTxnServer{fail: true}
	kvpb.RegisterKVServer(server, service)
	done := make(chan struct{})
	go func() { defer close(done); _ = server.Serve(listener) }()
	conn, err := grpc.NewClient("passthrough:///test", grpc.WithTransportCredentials(insecure.NewCredentials()), grpc.WithContextDialer(func(ctx context.Context, _ string) (net.Conn, error) { return listener.DialContext(ctx) }))
	if err != nil {
		t.Fatal(err)
	}
	c, err := New([]string{"test"})
	if err != nil {
		t.Fatal(err)
	}
	c.conns["test"] = conn
	t.Cleanup(func() { c.Close(); server.Stop(); _ = listener.Close(); <-done })
	ctx, cancel := context.WithTimeout(context.Background(), 3*time.Second)
	defer cancel()
	template := &kvpb.TxnRequest{Ops: []*kvpb.TxnOp{{Type: kvpb.TxnOp_GET, Key: []byte("apple")}}}
	first, err := c.Txn(ctx, template)
	if err != nil {
		t.Fatal(err)
	}
	second, err := c.Txn(ctx, template)
	if err != nil {
		t.Fatal(err)
	}
	if template.TxnId != "" || string(first.TxnId) == string(second.TxnId) {
		t.Fatal("reusing a template reused its old transaction snapshot")
	}
	service.mu.Lock()
	ids := append([]string(nil), service.ids...)
	service.mu.Unlock()
	if len(ids) != 3 || ids[0] == "" || ids[0] != ids[1] || ids[2] == ids[0] {
		t.Fatalf("retry identity changed: %v", ids)
	}
	template.TxnId = "explicit-retry"
	for i := 0; i < 2; i++ {
		res, err := c.Txn(ctx, template)
		if err != nil || string(res.TxnId) != "explicit-retry" {
			t.Fatalf("explicit retry ID changed: %+v %v", res, err)
		}
	}
}
