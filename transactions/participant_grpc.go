package transactions

import (
	"context"
	"fmt"
	"sort"
	"sync"
	"time"

	"github.com/SiddarthVuppunahalli/sharded-raft-transactional-kv-store/api/kvpb"
	"google.golang.org/grpc"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/credentials/insecure"
	"google.golang.org/grpc/status"
)

// GRPCParticipant routes by range ID, including during recovery when only a
// journal record is available. Peer addresses come from node configuration;
// metadata/NOT_LEADER hints select a preferred node but cannot inject addresses.
type GRPCParticipant struct {
	mu             sync.Mutex
	peers          map[uint64]string
	conns          map[uint64]*grpc.ClientConn
	leaders        map[uint64]uint64
	closed         bool
	AttemptTimeout time.Duration
	// Set before first use. Tests can inject an in-memory gRPC dialer.
	DialOptions []grpc.DialOption
}

func NewGRPCParticipant(peers map[uint64]string) *GRPCParticipant {
	p := &GRPCParticipant{peers: map[uint64]string{}, conns: map[uint64]*grpc.ClientConn{}, leaders: map[uint64]uint64{}, AttemptTimeout: time.Second}
	for id, addr := range peers {
		p.peers[id] = addr
	}
	return p
}
func (p *GRPCParticipant) SetLeader(rangeID, nodeID uint64) {
	p.mu.Lock()
	defer p.mu.Unlock()
	if _, ok := p.peers[nodeID]; ok {
		p.leaders[rangeID] = nodeID
	}
}
func (p *GRPCParticipant) Close() {
	p.mu.Lock()
	defer p.mu.Unlock()
	p.closed = true
	for _, conn := range p.conns {
		_ = conn.Close()
	}
}
func (p *GRPCParticipant) targets(rangeID uint64) []uint64 {
	p.mu.Lock()
	defer p.mu.Unlock()
	var ids []uint64
	for id := range p.peers {
		if id != p.leaders[rangeID] {
			ids = append(ids, id)
		}
	}
	sort.Slice(ids, func(i, j int) bool { return ids[i] < ids[j] })
	if leader := p.leaders[rangeID]; leader != 0 {
		ids = append([]uint64{leader}, ids...)
	}
	return ids
}
func (p *GRPCParticipant) conn(id uint64) (*grpc.ClientConn, error) {
	p.mu.Lock()
	defer p.mu.Unlock()
	if p.closed {
		return nil, fmt.Errorf("participant client is closed")
	}
	if conn := p.conns[id]; conn != nil {
		return conn, nil
	}
	options := append([]grpc.DialOption{grpc.WithTransportCredentials(insecure.NewCredentials())}, p.DialOptions...)
	conn, err := grpc.NewClient(p.peers[id], options...)
	if err == nil {
		p.conns[id] = conn
	}
	return conn, err
}
func (p *GRPCParticipant) call(ctx context.Context, rangeID uint64, fn func(context.Context, *grpc.ClientConn) (*kvpb.RoutingError, error)) error {
	for {
		if err := ctx.Err(); err != nil {
			return err
		}
		ids := p.targets(rangeID)
		if len(ids) == 0 {
			return fmt.Errorf("no participant peers configured")
		}
		for _, id := range ids {
			conn, err := p.conn(id)
			if err != nil {
				return err
			}
			timeout := p.AttemptTimeout
			if timeout <= 0 {
				timeout = time.Second
			}
			attempt, cancel := context.WithTimeout(ctx, timeout)
			routing, err := fn(attempt, conn)
			cancel()
			if err == nil && routing == nil {
				p.SetLeader(rangeID, id)
				return nil
			}
			if routing != nil {
				if routing.LeaderHintNodeId != 0 {
					p.SetLeader(rangeID, routing.LeaderHintNodeId)
				}
				continue
			}
			switch status.Code(err) {
			case codes.Unavailable, codes.DeadlineExceeded, codes.Canceled:
			default:
				return err
			}
		}
		timer := time.NewTimer(25 * time.Millisecond)
		select {
		case <-ctx.Done():
			timer.Stop()
			return ctx.Err()
		case <-timer.C:
		}
	}
}
func (p *GRPCParticipant) Prepare(ctx context.Context, rid uint64, in Intent) error {
	writes := make([]*kvpb.TxnOp, 0, len(in.Writes))
	compares := make([]*kvpb.TxnCompare, 0, len(in.Compares))
	for _, w := range in.Writes {
		kind := kvpb.TxnOp_PUT
		if w.Delete {
			kind = kvpb.TxnOp_DELETE
		}
		writes = append(writes, &kvpb.TxnOp{Type: kind, Key: []byte(w.Key), Value: w.Value})
	}
	for _, c := range in.Compares {
		compares = append(compares, &kvpb.TxnCompare{Key: []byte(c.Key), ExpectFound: c.Found, ExpectedValue: c.Value})
	}
	return p.call(ctx, rid, func(ctx context.Context, conn *grpc.ClientConn) (*kvpb.RoutingError, error) {
		res, err := kvpb.NewTxnParticipantClient(conn).Prepare(ctx, &kvpb.PrepareRequest{TxnId: []byte(in.ID), RangeId: rid, StartTimestamp: &kvpb.Timestamp{WallTime: in.Start}, Writes: writes, Compares: compares})
		if err != nil {
			return nil, err
		}
		if res.RoutingError != nil {
			return res.RoutingError, nil
		}
		if res.Vote != kvpb.PrepareResponse_YES {
			return nil, fmt.Errorf("%w: %s", ErrConflict, res.Reason)
		}
		return nil, nil
	})
}
func (p *GRPCParticipant) Finish(ctx context.Context, rid uint64, id, decision string, timestamp uint64) error {
	if decision != "COMMITTED" && decision != "ABORTED" {
		return fmt.Errorf("unknown participant decision")
	}
	return p.call(ctx, rid, func(ctx context.Context, conn *grpc.ClientConn) (*kvpb.RoutingError, error) {
		client := kvpb.NewTxnParticipantClient(conn)
		if decision == "COMMITTED" {
			res, err := client.Commit(ctx, &kvpb.CommitRequest{TxnId: []byte(id), RangeId: rid, CommitTimestamp: &kvpb.Timestamp{WallTime: timestamp}})
			if err != nil {
				return nil, err
			}
			return res.RoutingError, nil
		}
		res, err := client.Abort(ctx, &kvpb.AbortRequest{TxnId: []byte(id), RangeId: rid})
		if err != nil {
			return nil, err
		}
		return res.RoutingError, nil
	})
}
func (p *GRPCParticipant) ReadSnapshot(ctx context.Context, rid uint64, key string, snapshot uint64) (ReadResult, error) {
	var result ReadResult
	err := p.call(ctx, rid, func(ctx context.Context, conn *grpc.ClientConn) (*kvpb.RoutingError, error) {
		res, err := kvpb.NewKVClient(conn).Get(ctx, &kvpb.GetRequest{Key: []byte(key), ReadTimestamp: &kvpb.Timestamp{WallTime: snapshot}})
		if err != nil {
			return nil, err
		}
		if res.RoutingError != nil {
			return res.RoutingError, nil
		}
		if res.RangeId != rid {
			return nil, status.Error(codes.FailedPrecondition, "snapshot routing changed range ID")
		}
		result.Value = Value{Found: res.Found, Value: res.Value}
		return nil, nil
	})
	return result, err
}
