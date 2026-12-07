package maintenance

import (
	"context"
	"fmt"

	"github.com/SiddarthVuppunahalli/sharded-raft-transactional-kv-store/api/kvpb"
	"github.com/SiddarthVuppunahalli/sharded-raft-transactional-kv-store/transactions"
)

// Probe performs and cleans up a guarded two-range transfer on unique keys.
// Failures leave the destination unpublished; no compensating write is attempted
// after an unknown result. An operator can inspect the retained destination.
func Probe(ctx context.Context, c TransactionClient, ranges []transactions.RangeBinding) (map[string]any, error) {
	if len(ranges) < 2 {
		return nil, fmt.Errorf("probe needs two ranges")
	}
	nonce, err := transactions.NewID()
	if err != nil {
		return nil, err
	}
	keys := make([]string, 0, 2)
	ids := make([]uint64, 0, 2)
	for _, b := range ranges {
		key := b.StartKey + "!maintenance-" + nonce
		if b.EndKey != "" && key >= b.EndKey {
			continue
		}
		keys = append(keys, key)
		ids = append(ids, b.ID)
		if len(keys) == 2 {
			break
		}
	}
	if len(keys) != 2 {
		return nil, fmt.Errorf("range boundaries do not admit two probe keys")
	}
	call := func(suffix string, values []string, expect []string, remove bool) (*kvpb.TxnResponse, error) {
		r := &kvpb.TxnRequest{TxnId: "maintenance-probe-" + nonce + suffix}
		for i, key := range keys {
			if expect != nil {
				r.Compares = append(r.Compares, &kvpb.TxnCompare{Key: []byte(key), ExpectFound: expect[i] != "", ExpectedValue: []byte(expect[i])})
			}
			kind := kvpb.TxnOp_PUT
			if remove {
				kind = kvpb.TxnOp_DELETE
			}
			r.Ops = append(r.Ops, &kvpb.TxnOp{Type: kind, Key: []byte(key), Value: []byte(values[i])})
		}
		result, err := c.Txn(ctx, r)
		if err != nil {
			return nil, err
		}
		if result.Status != kvpb.TxnStatus_COMMITTED {
			return nil, fmt.Errorf("probe %s aborted", suffix)
		}
		return result, nil
	}
	if _, err := call("-seed", []string{"100", "100"}, []string{"", ""}, false); err != nil {
		return nil, err
	}
	committed, err := call("-transfer", []string{"90", "110"}, []string{"100", "100"}, false)
	if err != nil {
		return nil, err
	}
	read := &kvpb.TxnRequest{Ops: []*kvpb.TxnOp{{Type: kvpb.TxnOp_GET, Key: []byte(keys[0])}, {Type: kvpb.TxnOp_GET, Key: []byte(keys[1])}}}
	result, err := c.Txn(ctx, read)
	if err != nil {
		return nil, err
	}
	if result.Status != kvpb.TxnStatus_COMMITTED || len(result.Results) != 2 || !result.Results[0].Found || !result.Results[1].Found || string(result.Results[0].Value) != "90" || string(result.Results[1].Value) != "110" {
		return nil, fmt.Errorf("cross-range transfer verification failed")
	}
	if _, err := call("-cleanup", []string{"", ""}, []string{"90", "110"}, true); err != nil {
		return nil, err
	}
	return map[string]any{"status": "PASS", "range_ids": ids, "balances": []int{90, 110}, "total": 200, "commit_timestamp": committed.GetCommitTimestamp().GetWallTime(), "temporary_keys_deleted": true}, nil
}
