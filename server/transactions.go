package server

import (
	"context"
	"crypto/sha256"
	"encoding/hex"
	"errors"
	"fmt"
	"log"
	"sort"
	"sync"
	"time"
	"unicode/utf8"

	"github.com/SiddarthVuppunahalli/sharded-raft-transactional-kv-store/api/kvpb"
	"github.com/SiddarthVuppunahalli/sharded-raft-transactional-kv-store/transactions"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/status"
	"google.golang.org/protobuf/proto"
)

type transactionMetadata interface {
	Lookup(context.Context, string) (transactions.Route, error)
	NextTimestamp(context.Context) (uint64, error)
}
type transactionParticipants interface {
	transactions.Participant
	transactions.SnapshotParticipant
}
type transactionRuntime struct {
	n           *Node
	journal     transactions.Journal
	metadata    transactionMetadata
	participant transactionParticipants
	remote      *transactions.GRPCParticipant
}

func (n *Node) configureTransactions() {
	metadata := &transactions.HTTPMetadata{Endpoints: n.metadataAPI}
	journal := &transactions.HTTPJournal{Endpoints: n.metadataAPI}
	remote := transactions.NewGRPCParticipant(n.cfg.Peers)
	remote.AttemptTimeout = n.cfg.RequestTimeout
	n.txns = &transactionRuntime{n: n, journal: journal, metadata: metadata, participant: remote, remote: remote}
	n.cfg.Txn = n.txns
	n.cfg.Participant = &participantService{n: n, journal: journal}
}
func (t *transactionRuntime) coordinator() *transactions.Coordinator {
	c := &transactions.Coordinator{Journal: t.journal, Participant: t.participant}
	c.Observe = t.n.traceLog.Emit
	if t.n.cfg.EnableTransactionRecovery {
		c.OwnerToken = t.n.reqPrefix
	}
	return c
}
func (t *transactionRuntime) recover(ctx context.Context) {
	defer t.n.groupsWG.Done()
	// Metadata lease ticks may durably abort abandoned owned transactions. This
	// worker delivers those explicit decisions; it never infers an abort locally.
	for {
		attempt, cancel := context.WithTimeout(ctx, 5*time.Second)
		err := t.coordinator().Recover(attempt)
		cancel()
		if err != nil && ctx.Err() == nil {
			log.Printf("transaction decision delivery pending: %v", err)
		}
		timer := time.NewTimer(time.Second)
		select {
		case <-ctx.Done():
			timer.Stop()
			return
		case <-timer.C:
		}
	}
}

func validateTxnRequest(req *kvpb.TxnRequest) error {
	if req == nil || len(req.TxnId) == 0 || len(req.TxnId) > 128 || !utf8.ValidString(req.TxnId) || len(req.Ops) == 0 {
		return status.Error(codes.InvalidArgument, "txn_id (1..128 bytes) and operations are required")
	}
	if len(req.Ops)+len(req.Compares) > 1024 {
		return status.Error(codes.InvalidArgument, "transaction exceeds 1024 operations/guards")
	}
	for _, op := range req.Ops {
		if op == nil || len(op.Key) == 0 || !utf8.Valid(op.Key) || (op.Type != kvpb.TxnOp_GET && op.Type != kvpb.TxnOp_PUT && op.Type != kvpb.TxnOp_DELETE) {
			return status.Error(codes.InvalidArgument, "operations require UTF-8 keys and GET/PUT/DELETE types")
		}
	}
	for _, c := range req.Compares {
		if c == nil || len(c.Key) == 0 || !utf8.Valid(c.Key) {
			return status.Error(codes.InvalidArgument, "compare requires a UTF-8 key")
		}
	}
	return nil
}

// Txn serves one-shot snapshot transactions. Every GET reads the pre-write
// snapshot, and repeated writes to one key use the last operation's value.
func (t *transactionRuntime) Txn(ctx context.Context, req *kvpb.TxnRequest) (*kvpb.TxnResponse, error) {
	if err := validateTxnRequest(req); err != nil {
		return nil, err
	}
	t.n.traceLog.Emit(transactions.TraceEvent{TransactionID: req.TxnId, Kind: "coordinator_received"})
	ctx, cancel := context.WithTimeout(ctx, 20*time.Second)
	defer cancel()
	keyRanges := map[string]uint64{}
	intents := map[uint64]transactions.Intent{}
	var routes []transactions.Route
	lookup := func(key string) error {
		if _, ok := keyRanges[key]; ok {
			return nil
		}
		var route transactions.Route
		for _, cached := range routes {
			r := cached.Range
			if key >= r.StartKey && (r.EndKey == "" || key < r.EndKey) {
				route = cached
				break
			}
		}
		if route.Range.ID == 0 {
			var err error
			route, err = t.metadata.Lookup(ctx, key)
			if err != nil {
				return err
			}
			routes = append(routes, route)
		}
		if t.n.cfg.EnableTopologyFencing {
			if err := t.n.validateRoutedBinding(route.Range.Binding()); err != nil {
				return err
			}
		}
		keyRanges[key] = route.Range.ID
		if _, ok := intents[route.Range.ID]; !ok {
			intents[route.Range.ID] = transactions.Intent{}
		}
		if t.remote != nil {
			t.remote.SetLeader(route.Range.ID, route.Range.LeaderID)
		}
		return nil
	}
	for _, op := range req.Ops {
		if err := lookup(string(op.Key)); err != nil {
			return nil, transactionError(err)
		}
	}
	for _, c := range req.Compares {
		if err := lookup(string(c.Key)); err != nil {
			return nil, transactionError(err)
		}
	}
	ids := make([]uint64, 0, len(intents))
	for id := range intents {
		ids = append(ids, id)
	}
	sort.Slice(ids, func(i, j int) bool { return ids[i] < ids[j] })
	wire, err := (proto.MarshalOptions{Deterministic: true}).Marshal(req)
	if err != nil {
		return nil, status.Error(codes.InvalidArgument, err.Error())
	}
	hash := sha256.Sum256(wire)
	coordinator := t.coordinator()
	if t.n.cfg.EnableTopologyFencing {
		for _, route := range routes {
			coordinator.ParticipantRanges = append(coordinator.ParticipantRanges, route.Range.Binding())
		}
	}
	record, err := coordinator.Begin(ctx, req.TxnId, ids, hex.EncodeToString(hash[:]))
	if err != nil {
		return nil, transactionError(err)
	}
	response := &kvpb.TxnResponse{TxnId: []byte(record.ID)}
	if record.Status == "ABORTED" {
		_, err = t.coordinator().CommitBegun(ctx, record, intents)
		if err != nil {
			return nil, transactionError(err)
		}
		response.Status = kvpb.TxnStatus_ABORTED
		response.AbortReason = "transaction aborted"
		return response, nil
	}
	lastWrites := map[string]transactions.Write{}
	for _, op := range req.Ops {
		if op.Type != kvpb.TxnOp_GET {
			lastWrites[string(op.Key)] = transactions.Write{Key: string(op.Key), Value: op.Value, Delete: op.Type == kvpb.TxnOp_DELETE}
		}
	}
	keys := make([]string, 0, len(lastWrites))
	for key := range lastWrites {
		keys = append(keys, key)
	}
	sort.Strings(keys)
	for _, key := range keys {
		rid := keyRanges[key]
		in := intents[rid]
		in.Writes = append(in.Writes, lastWrites[key])
		intents[rid] = in
	}
	for _, c := range req.Compares {
		rid := keyRanges[string(c.Key)]
		in := intents[rid]
		in.Compares = append(in.Compares, transactions.Compare{Key: string(c.Key), Found: c.ExpectFound, Value: c.ExpectedValue})
		intents[rid] = in
	}
	record, err = t.coordinator().CommitBegun(ctx, record, intents)
	if err != nil {
		return nil, transactionError(err)
	}
	if record.Status == "COMMITTED" {
		response.Status = kvpb.TxnStatus_COMMITTED
		response.CommitTimestamp = &kvpb.Timestamp{WallTime: record.Commit}
		// Operations/guards are fully specified before execution, so complete
		// 2PC first, then fetch GET results at the ORIGINAL pre-write snapshot.
		// A retry can therefore resume its own prepared intents without blocking
		// on them while their metadata decision is still PENDING.
		response.Results, err = t.snapshotResults(ctx, req, keyRanges, record.Start)
		if err != nil {
			return nil, transactionError(err)
		}
	} else {
		response.Status = kvpb.TxnStatus_ABORTED
		response.AbortReason = "transaction aborted"
	}
	return response, nil
}

func (t *transactionRuntime) snapshotResults(ctx context.Context, req *kvpb.TxnRequest, keyRanges map[string]uint64, snapshot uint64) ([]*kvpb.TxnOpResult, error) {
	reader := transactions.SnapshotReader{Journal: t.journal, Participant: t.participant}
	var reads []*kvpb.TxnOp
	for _, op := range req.Ops {
		if op.Type == kvpb.TxnOp_GET {
			reads = append(reads, op)
		}
	}
	results := make([]*kvpb.TxnOpResult, len(reads))
	readCtx, cancel := context.WithCancel(ctx)
	defer cancel()
	var wg sync.WaitGroup
	limit := make(chan struct{}, 32)
	failures := make(chan error, len(reads))
	for i, op := range reads {
		i, op := i, op
		wg.Add(1)
		go func() {
			defer wg.Done()
			select {
			case limit <- struct{}{}:
				defer func() { <-limit }()
			case <-readCtx.Done():
				failures <- readCtx.Err()
				return
			}
			read, err := reader.Read(readCtx, keyRanges[string(op.Key)], string(op.Key), snapshot)
			if err != nil {
				failures <- err
				cancel()
				return
			}
			results[i] = &kvpb.TxnOpResult{Key: op.Key, Found: read.Found, Value: read.Value}
		}()
	}
	wg.Wait()
	close(failures)
	if err := <-failures; err != nil {
		return nil, err
	}
	return results, nil
}

func transactionError(err error) error {
	if errors.Is(err, transactions.ErrConflict) {
		return status.Error(codes.Aborted, err.Error())
	}
	var httpErr *transactions.MetadataHTTPError
	if errors.As(err, &httpErr) && (httpErr.Status == 400 || httpErr.Status == 409) {
		return status.Error(codes.FailedPrecondition, err.Error())
	}
	if errors.Is(err, context.DeadlineExceeded) {
		return status.Error(codes.DeadlineExceeded, err.Error())
	}
	if errors.Is(err, context.Canceled) {
		return status.Error(codes.Canceled, err.Error())
	}
	if code := status.Code(err); code != codes.Unknown {
		return err
	}
	return status.Error(codes.Unavailable, err.Error())
}

func (n *Node) transactionalRead(ctx context.Context, key string, snapshot uint64) (transactions.Value, error) {
	group, err := n.manager.Lookup(key)
	if err != nil {
		return transactions.Value{}, err
	}
	if n.cfg.EnableTopologyFencing {
		route, err := n.txns.metadata.Lookup(ctx, key)
		if err != nil {
			return transactions.Value{}, err
		}
		if route.Range.ID != group.Descriptor().ID {
			return transactions.Value{}, fmt.Errorf("snapshot range differs from metadata")
		}
		if err := n.validateLocalBinding(route.Range.Binding()); err != nil {
			return transactions.Value{}, err
		}
	}
	if snapshot == 0 {
		snapshot, err = n.txns.metadata.NextTimestamp(ctx)
		if err != nil {
			return transactions.Value{}, err
		}
	}
	reader := transactions.SnapshotReader{Journal: n.txns.journal, Participant: n}
	return reader.Read(ctx, group.Descriptor().ID, key, snapshot)
}

func (n *Node) transactionalWrite(ctx context.Context, op, key string, value []byte, id string) error {
	if id == "" {
		var err error
		id, err = transactions.NewID()
		if err != nil {
			return err
		}
	}
	kind := kvpb.TxnOp_PUT
	if op == "delete" {
		kind = kvpb.TxnOp_DELETE
	}
	response, err := n.txns.Txn(ctx, &kvpb.TxnRequest{TxnId: id, Ops: []*kvpb.TxnOp{{Type: kind, Key: []byte(key), Value: value}}})
	if err != nil {
		return err
	}
	if response.Status != kvpb.TxnStatus_COMMITTED {
		return fmt.Errorf("%w: single-key transaction aborted", transactions.ErrConflict)
	}
	return nil
}
