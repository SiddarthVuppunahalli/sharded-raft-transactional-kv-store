// Local-only protocol probe. The seed process exits without renewing or deciding.
package main

import (
	"context"
	"crypto/sha256"
	"encoding/hex"
	"encoding/json"
	"errors"
	"flag"
	"fmt"
	"os"
	"strings"
	"time"

	"github.com/SiddarthVuppunahalli/sharded-raft-transactional-kv-store/api/kvpb"
	"github.com/SiddarthVuppunahalli/sharded-raft-transactional-kv-store/client"
	"github.com/SiddarthVuppunahalli/sharded-raft-transactional-kv-store/transactions"
)

func run() error {
	mode := flag.String("mode", "seed", "seed or verify")
	prefix := flag.String("id", "", "unique probe prefix")
	base := flag.String("metadata-url", "http://localhost:18080", "metadata URL")
	addresses := flag.String("addrs", "localhost:7001,localhost:7002,localhost:7003", "node addresses by id")
	flag.Parse()
	if *prefix == "" || (*mode != "seed" && *mode != "verify") {
		return fmt.Errorf("mode and unique id required")
	}
	addrs := strings.Split(*addresses, ",")
	peers := map[uint64]string{}
	for i, a := range addrs {
		peers[uint64(i+1)] = a
	}
	p := transactions.NewGRPCParticipant(peers)
	defer p.Close()
	p.AttemptTimeout = 3 * time.Second
	kv, err := client.New(addrs)
	if err != nil {
		return err
	}
	defer kv.Close()
	kv.AttemptTimeout = 3 * time.Second
	j := &transactions.HTTPJournal{BaseURL: *base}
	metadata := &transactions.HTTPMetadata{BaseURL: *base}
	ctx, cancel := context.WithTimeout(context.Background(), 60*time.Second)
	defer cancel()
	output := []map[string]any{}
	for count := 0; count <= 2; count++ {
		id := fmt.Sprintf("%s-%d", *prefix, count)
		owner := "probe-" + id
		keys := []string{"b-" + id, "x-" + id}
		hash := sha256.Sum256([]byte(id))
		bindings := []transactions.RangeBinding{}
		for i, key := range keys {
			route, err := metadata.Lookup(ctx, key)
			if err != nil {
				return err
			}
			if route.Range.ID != uint64(i+1) {
				return fmt.Errorf("probe requires the default two-range map")
			}
			bindings = append(bindings, route.Range.Binding())
		}
		var record transactions.Record
		if *mode == "seed" {
			record, err = j.BeginRouted(ctx, id, []uint64{1, 2}, hex.EncodeToString(hash[:]), owner, bindings)
			if err != nil {
				return err
			}
			if record.Status != "PENDING" || record.OwnerToken != owner {
				return fmt.Errorf("unexpected initial record: %+v", record)
			}
			for i := 0; i < count; i++ {
				in := transactions.Intent{ID: id, Start: record.Start, Writes: []transactions.Write{{Key: keys[i], Value: []byte("must-not-commit")}}}
				if err := p.Prepare(ctx, uint64(i+1), in); err != nil {
					return err
				}
			}
		} else {
			record, err = j.Get(ctx, id)
			if err != nil {
				return err
			}
			if record.Status != "ABORTED" || record.Commit != 0 || len(record.Acknowledged) != 2 || record.OwnerToken != owner {
				return fmt.Errorf("recovery incomplete: %+v", record)
			}
			if !transactions.SameRangeBindings(record.ParticipantRanges, bindings) {
				return fmt.Errorf("recovered participant topology changed")
			}
			_, err = j.DecideOwned(ctx, id, "COMMITTED", owner)
			var status *transactions.MetadataHTTPError
			if !errors.As(err, &status) || (status.Status != 400 && status.Status != 409) {
				return fmt.Errorf("late commit not explicitly fenced: %v", err)
			}
			for i, key := range keys {
				in := transactions.Intent{ID: id, Start: record.Start, Writes: []transactions.Write{{Key: key, Value: []byte("must-not-commit")}}}
				if err := p.Prepare(ctx, uint64(i+1), in); !errors.Is(err, transactions.ErrConflict) {
					return fmt.Errorf("late prepare not fenced: %v", err)
				}
				_, found, err := kv.Get(ctx, []byte(key))
				if err != nil {
					return err
				}
				if found {
					return fmt.Errorf("aborted write became visible: %s", key)
				}
			}
			next, err := kv.Txn(ctx, &kvpb.TxnRequest{TxnId: id + "-after", Ops: []*kvpb.TxnOp{
				{Type: kvpb.TxnOp_PUT, Key: []byte(keys[0]), Value: []byte("recovered")},
				{Type: kvpb.TxnOp_PUT, Key: []byte(keys[1]), Value: []byte("recovered")},
			}})
			if err != nil {
				return err
			}
			if next.Status != kvpb.TxnStatus_COMMITTED {
				return fmt.Errorf("recovered keys remain blocked")
			}
			for _, key := range keys {
				value, found, err := kv.Get(ctx, []byte(key))
				if err != nil {
					return err
				}
				if !found || string(value) != "recovered" {
					return fmt.Errorf("new committed value missing: key=%s txn=%s commit=%d found=%v value=%q", key, id+"-after", next.GetCommitTimestamp().GetWallTime(), found, value)
				}
				if err := kv.Delete(ctx, []byte(key)); err != nil {
					return err
				}
			}
		}
		output = append(output, map[string]any{"record": record, "prepared_ranges": count, "keys": keys})
	}
	return json.NewEncoder(os.Stdout).Encode(output)
}
func main() {
	if err := run(); err != nil {
		fmt.Fprintln(os.Stderr, err)
		os.Exit(1)
	}
}
