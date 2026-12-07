// Command kvmigrate exports stopped MVCC volumes and imports/verifies latest
// values through the public transaction API in a fresh deployment epoch.
package main

import (
	"context"
	"encoding/json"
	"flag"
	"fmt"
	"io"
	"os"
	"strconv"
	"strings"
	"time"

	"github.com/SiddarthVuppunahalli/sharded-raft-transactional-kv-store/client"
	"github.com/SiddarthVuppunahalli/sharded-raft-transactional-kv-store/maintenance"
	"github.com/SiddarthVuppunahalli/sharded-raft-transactional-kv-store/transactions"
)

func run() error {
	if len(os.Args) < 2 {
		return fmt.Errorf("usage: kvmigrate export|import|verify [flags]")
	}
	action := os.Args[1]
	fs := flag.NewFlagSet(action, flag.ContinueOnError)
	layout := fs.String("layout-json", "", "complete source range bindings JSON")
	roots := fs.String("roots", "", "comma-separated source nodeID=/stopped/data/path")
	addrs := fs.String("addrs", "", "destination gRPC addresses in node-ID order")
	timeout := fs.Duration("timeout", 10*time.Minute, "operation timeout")
	if err := fs.Parse(os.Args[2:]); err != nil {
		return err
	}
	if action == "export" {
		var bindings []transactions.RangeBinding
		if err := json.Unmarshal([]byte(*layout), &bindings); err != nil {
			return err
		}
		dirs := map[uint64]string{}
		for _, part := range strings.Split(*roots, ",") {
			pair := strings.SplitN(part, "=", 2)
			if len(pair) != 2 || pair[1] == "" {
				return fmt.Errorf("invalid source root")
			}
			id, err := strconv.ParseUint(pair[0], 10, 64)
			if err != nil || id == 0 {
				return fmt.Errorf("invalid source node ID")
			}
			if _, exists := dirs[id]; exists {
				return fmt.Errorf("duplicate source root")
			}
			dirs[id] = pair[1]
		}
		snapshot, err := maintenance.Export(bindings, dirs)
		if err != nil {
			return err
		}
		return json.NewEncoder(os.Stdout).Encode(snapshot)
	}
	if action != "import" && action != "verify" && action != "probe" {
		return fmt.Errorf("unknown action %q", action)
	}
	if *addrs == "" {
		return fmt.Errorf("destination addresses required")
	}
	if action == "probe" {
		var bindings []transactions.RangeBinding
		if err := json.Unmarshal([]byte(*layout), &bindings); err != nil {
			return err
		}
		c, err := client.New(strings.Split(*addrs, ","))
		if err != nil {
			return err
		}
		defer c.Close()
		c.AttemptTimeout = 15 * time.Second
		ctx, cancel := context.WithTimeout(context.Background(), *timeout)
		defer cancel()
		result, err := maintenance.Probe(ctx, c, bindings)
		if err != nil {
			return err
		}
		return json.NewEncoder(os.Stdout).Encode(result)
	}
	var snapshot maintenance.Snapshot
	decoder := json.NewDecoder(io.LimitReader(os.Stdin, 256<<20))
	decoder.DisallowUnknownFields()
	if err := decoder.Decode(&snapshot); err != nil {
		return err
	}
	var extra any
	if err := decoder.Decode(&extra); err != io.EOF {
		return fmt.Errorf("invalid trailing snapshot content")
	}
	if err := snapshot.Validate(); err != nil {
		return err
	}
	c, err := client.New(strings.Split(*addrs, ","))
	if err != nil {
		return err
	}
	defer c.Close()
	c.AttemptTimeout = 15 * time.Second
	ctx, cancel := context.WithTimeout(context.Background(), *timeout)
	defer cancel()
	if action == "import" {
		err = maintenance.Import(ctx, c, snapshot)
	} else {
		err = maintenance.Verify(ctx, c, snapshot)
	}
	if err != nil {
		return err
	}
	return json.NewEncoder(os.Stdout).Encode(map[string]any{"status": "PASS", "action": action, "keys": len(snapshot.Entries), "source_sha256": snapshot.SHA256, "boundary": "latest values only; new transaction/snapshot epoch"})
}
func main() {
	if err := run(); err != nil {
		fmt.Fprintln(os.Stderr, err)
		os.Exit(1)
	}
}
