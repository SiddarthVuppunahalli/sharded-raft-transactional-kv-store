package maintenance

import (
	"bytes"
	"context"
	"fmt"

	"github.com/SiddarthVuppunahalli/sharded-raft-transactional-kv-store/api/kvpb"
)

type TransactionClient interface {
	Txn(context.Context, *kvpb.TxnRequest) (*kvpb.TxnResponse, error)
}

// Import uses stable IDs and absent-key guards. Interrupted imports can retry
// the identical snapshot; existing unrelated values cause an explicit abort.
func Import(ctx context.Context, client TransactionClient, s Snapshot) error {
	if err := s.Validate(); err != nil {
		return err
	}
	for start := 0; start < len(s.Entries); start += 128 {
		end := start + 128
		if end > len(s.Entries) {
			end = len(s.Entries)
		}
		req := &kvpb.TxnRequest{TxnId: fmt.Sprintf("maintenance-%s-%d", s.SHA256[:32], start)}
		for _, entry := range s.Entries[start:end] {
			req.Ops = append(req.Ops, &kvpb.TxnOp{Type: kvpb.TxnOp_PUT, Key: []byte(entry.Key), Value: entry.Value})
			req.Compares = append(req.Compares, &kvpb.TxnCompare{Key: []byte(entry.Key), ExpectFound: false})
		}
		result, err := client.Txn(ctx, req)
		if err != nil {
			return err
		}
		if result.Status != kvpb.TxnStatus_COMMITTED {
			return fmt.Errorf("destination import aborted; fresh destination required")
		}
	}
	return Verify(ctx, client, s)
}

func Verify(ctx context.Context, client TransactionClient, s Snapshot) error {
	if err := s.Validate(); err != nil {
		return err
	}
	for start := 0; start < len(s.Entries); start += 128 {
		end := start + 128
		if end > len(s.Entries) {
			end = len(s.Entries)
		}
		req := &kvpb.TxnRequest{}
		for _, entry := range s.Entries[start:end] {
			req.Ops = append(req.Ops, &kvpb.TxnOp{Type: kvpb.TxnOp_GET, Key: []byte(entry.Key)})
		}
		result, err := client.Txn(ctx, req)
		if err != nil {
			return err
		}
		if result.Status != kvpb.TxnStatus_COMMITTED || len(result.Results) != end-start {
			return fmt.Errorf("incomplete verification read")
		}
		for i, value := range result.Results {
			if !value.Found || !bytes.Equal(value.Value, s.Entries[start+i].Value) {
				return fmt.Errorf("destination differs at key %q", s.Entries[start+i].Key)
			}
		}
	}
	return nil
}
