package server

import (
	"context"
	"fmt"

	"github.com/SiddarthVuppunahalli/sharded-raft-transactional-kv-store/api/kvpb"
	"github.com/SiddarthVuppunahalli/sharded-raft-transactional-kv-store/transactions"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/status"
)

type participantService struct {
	kvpb.UnimplementedTxnParticipantServer
	n       *Node
	journal transactions.Journal
}

func (n *Node) participantRouting(rid uint64) *kvpb.RoutingError {
	g, ok := n.manager.Group(rid)
	if !ok {
		return &kvpb.RoutingError{Code: kvpb.RoutingError_RANGE_NOT_FOUND}
	}
	lead := g.LeaderID()
	if lead == n.cfg.NodeID {
		return nil
	}
	code := kvpb.RoutingError_NOT_LEADER
	if lead == 0 {
		code = kvpb.RoutingError_NO_QUORUM
	}
	return &kvpb.RoutingError{Code: code, LeaderHintNodeId: lead, LeaderHintAddr: n.cfg.Peers[lead]}
}
func (s *participantService) record(ctx context.Context, id string, rid uint64) (transactions.Record, error) {
	if id == "" || rid == 0 {
		return transactions.Record{}, status.Error(codes.InvalidArgument, "transaction and range IDs required")
	}
	r, err := s.journal.Get(ctx, id)
	if err != nil {
		return r, transactionError(err)
	}
	if r.ID != id || r.Start == 0 {
		return r, status.Error(codes.FailedPrecondition, "metadata record does not match transaction")
	}
	for _, participant := range r.Participants {
		if participant == rid {
			for _, b := range r.ParticipantRanges {
				if b.ID == rid {
					check := s.n.validateLocalBinding
					if r.Status != "PENDING" {
						check = s.n.validateDecisionBinding
					}
					if err := check(b); err != nil {
						return r, status.Error(codes.FailedPrecondition, err.Error())
					}
				}
			}
			return r, nil
		}
	}
	return r, status.Error(codes.FailedPrecondition, "range is not a journaled participant")
}
func (s *participantService) Prepare(ctx context.Context, req *kvpb.PrepareRequest) (*kvpb.PrepareResponse, error) {
	if req == nil || req.StartTimestamp == nil || req.StartTimestamp.WallTime == 0 || req.StartTimestamp.Logical != 0 {
		return nil, status.Error(codes.InvalidArgument, "monotonic start timestamp required")
	}
	if routing := s.n.participantRouting(req.RangeId); routing != nil {
		return &kvpb.PrepareResponse{RoutingError: routing}, nil
	}
	r, err := s.record(ctx, string(req.TxnId), req.RangeId)
	if err != nil {
		return nil, err
	}
	if r.Start != req.StartTimestamp.WallTime {
		return nil, status.Error(codes.FailedPrecondition, "start timestamp differs from journal")
	}
	if s.n.cfg.EnableTopologyFencing && len(r.ParticipantRanges) == 0 {
		return nil, status.Error(codes.FailedPrecondition, "prepare requires journaled participant range bindings")
	}
	if r.Status != "PENDING" {
		return &kvpb.PrepareResponse{Vote: kvpb.PrepareResponse_NO, Reason: "transaction already decided"}, nil
	}
	in := transactions.Intent{ID: r.ID, Start: r.Start}
	for _, op := range req.Writes {
		if op == nil || len(op.Key) == 0 || (op.Type != kvpb.TxnOp_PUT && op.Type != kvpb.TxnOp_DELETE) {
			return nil, status.Error(codes.InvalidArgument, "prepare accepts PUT/DELETE writes")
		}
		in.Writes = append(in.Writes, transactions.Write{Key: string(op.Key), Value: op.Value, Delete: op.Type == kvpb.TxnOp_DELETE})
	}
	for _, c := range req.Compares {
		if c == nil || len(c.Key) == 0 {
			return nil, status.Error(codes.InvalidArgument, "compare key required")
		}
		in.Compares = append(in.Compares, transactions.Compare{Key: string(c.Key), Found: c.ExpectFound, Value: c.ExpectedValue})
	}
	if err := s.n.Prepare(ctx, req.RangeId, in); err != nil {
		// Conflicts/finalized prepares are negative votes. Infrastructure failures
		// remain RPC errors, so neither case can be mistaken for durable YES.
		if err == transactions.ErrConflict {
			return &kvpb.PrepareResponse{Vote: kvpb.PrepareResponse_NO, Reason: err.Error()}, nil
		}
		return nil, transactionError(err)
	}
	return &kvpb.PrepareResponse{Vote: kvpb.PrepareResponse_YES}, nil
}
func (s *participantService) Commit(ctx context.Context, req *kvpb.CommitRequest) (*kvpb.CommitResponse, error) {
	if req == nil || req.CommitTimestamp == nil || req.CommitTimestamp.Logical != 0 {
		return nil, status.Error(codes.InvalidArgument, "commit timestamp required")
	}
	if routing := s.n.participantRouting(req.RangeId); routing != nil {
		return &kvpb.CommitResponse{RoutingError: routing}, nil
	}
	r, err := s.record(ctx, string(req.TxnId), req.RangeId)
	if err != nil {
		return nil, err
	}
	if r.Status != "COMMITTED" || r.Commit != req.CommitTimestamp.WallTime || r.Commit <= r.Start {
		return nil, status.Error(codes.FailedPrecondition, "commit does not match durable metadata decision")
	}
	if err := s.n.Finish(ctx, req.RangeId, r.ID, r.Status, r.Commit); err != nil {
		return nil, transactionError(err)
	}
	return &kvpb.CommitResponse{}, nil
}
func (s *participantService) Abort(ctx context.Context, req *kvpb.AbortRequest) (*kvpb.AbortResponse, error) {
	if req == nil {
		return nil, status.Error(codes.InvalidArgument, "abort request required")
	}
	if routing := s.n.participantRouting(req.RangeId); routing != nil {
		return &kvpb.AbortResponse{RoutingError: routing}, nil
	}
	r, err := s.record(ctx, string(req.TxnId), req.RangeId)
	if err != nil {
		return nil, err
	}
	if r.Status != "ABORTED" || r.Commit != 0 {
		return nil, status.Error(codes.FailedPrecondition, "abort does not match durable metadata decision")
	}
	if err := s.n.Finish(ctx, req.RangeId, r.ID, r.Status, 0); err != nil {
		return nil, transactionError(err)
	}
	return &kvpb.AbortResponse{}, nil
}
func (s *participantService) QueryStatus(ctx context.Context, req *kvpb.QueryStatusRequest) (*kvpb.QueryStatusResponse, error) {
	if req == nil || len(req.TxnId) == 0 {
		return nil, status.Error(codes.InvalidArgument, "transaction ID required")
	}
	r, err := s.journal.Get(ctx, string(req.TxnId))
	if err != nil {
		return nil, transactionError(err)
	}
	statusValue, ok := kvpb.TxnStatus_value[r.Status]
	if !ok || r.ID != string(req.TxnId) {
		return nil, status.Error(codes.Internal, fmt.Sprintf("invalid journal status %q", r.Status))
	}
	return &kvpb.QueryStatusResponse{Status: kvpb.TxnStatus(statusValue), CommitTimestamp: &kvpb.Timestamp{WallTime: r.Commit}}, nil
}
