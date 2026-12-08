// Command kvnode runs one storage node of the sharded Raft KV store.
//
//	kvnode --id 1 --listen :7000 \
//	       --peers 1=kv1:7000,2=kv2:7000,3=kv3:7000 --splits m
//
// Every flag can also be set through an environment variable (KV_ID,
// KV_LISTEN, KV_PEERS, KV_SPLITS, KV_REQUEST_TIMEOUT, KV_DATA_DIR, KV_HTTP_LISTEN, KV_HTTP_PEERS, KV_METADATA_URL, KV_METADATA_URLS,
// KV_AUTO_SPLIT_KEYS, KV_AUTO_REBALANCE), which is what the
// Docker Compose deployment uses.
package main

import (
	"context"
	"flag"
	"fmt"
	"log"
	"net"
	"os"
	"os/signal"
	"sort"
	"strconv"
	"strings"
	"syscall"
	"time"

	"github.com/SiddarthVuppunahalli/sharded-raft-transactional-kv-store/multiraft"
	"github.com/SiddarthVuppunahalli/sharded-raft-transactional-kv-store/server"
)

func env(name, def string) string {
	if v := os.Getenv(name); v != "" {
		return v
	}
	return def
}

func main() {
	id := flag.Uint64("id", mustUint(env("KV_ID", "1")), "node id (1-based)")
	listen := flag.String("listen", env("KV_LISTEN", ":7000"), "listen address")
	peers := flag.String("peers", env("KV_PEERS", "1=localhost:7000"), "comma-separated id=host:port for all nodes, including this one")
	splits := flag.String("splits", env("KV_SPLITS", "m"), "comma-separated split keys; N splits create N+1 ranges")
	layout := flag.String("range-layout-json", env("KV_RANGE_LAYOUT_JSON", ""), "optional complete static range/replica layout JSON; overrides splits")
	dataDir := flag.String("data-dir", env("KV_DATA_DIR", ""), "directory for Pebble storage (empty = in-memory)")
	httpListen := flag.String("http-listen", env("KV_HTTP_LISTEN", ""), "HTTP range API listen address for the metadata router, e.g. :8080 (empty = disabled)")
	httpPeers := flag.String("http-peers", env("KV_HTTP_PEERS", ""), "id=host:port HTTP addresses of all nodes (default: --peers hosts with the --http-listen port)")
	metadataURL := flag.String("metadata-url", env("KV_METADATA_URL", ""), "preferred metadata service base URL; enables range leadership reporting")
	metadataURLs := flag.String("metadata-urls", env("KV_METADATA_URLS", ""), "comma-separated replica base URLs of the same metadata cluster, in fallback order")
	transactions := flag.Bool("transactions", env("KV_TRANSACTIONS", "false") == "true", "enable durable public transactions (requires metadata URL and data directory)")
	recovery := flag.Bool("transaction-recovery", env("KV_TXN_RECOVERY", "false") == "true", "enable coordinator leases (requires metadata lease API support)")
	autoSplit := flag.Int("auto-split-keys", atoi(env("KV_AUTO_SPLIT_KEYS", "0")), "split a range at its median key once it holds more live keys than this (0 = off)")
	autoRebalance := flag.Bool("auto-rebalance", env("KV_AUTO_REBALANCE", "false") == "true", "spread range leadership evenly across nodes")
	topology := flag.Bool("txn-topology-fencing", env("KV_TXN_TOPOLOGY_FENCING", "false") == "true", "bind transaction range identities (requires metadata topology support)")
	timeout := flag.Duration("request-timeout", mustDur(env("KV_REQUEST_TIMEOUT", "2s")), "per-request raft commit timeout")
	flag.Parse()

	peerMap, err := parsePeers(*peers)
	if err != nil {
		log.Fatal(err)
	}
	if _, ok := peerMap[*id]; !ok {
		log.Fatalf("node id %d is not in --peers", *id)
	}
	httpPeerMap := map[uint64]string{}
	if *httpPeers != "" {
		if httpPeerMap, err = parsePeers(*httpPeers); err != nil {
			log.Fatal(err)
		}
	} else if *httpListen != "" {
		_, port, err := net.SplitHostPort(*httpListen)
		if err != nil {
			log.Fatalf("bad --http-listen %q: %v", *httpListen, err)
		}
		for id, addr := range peerMap {
			host, _, err := net.SplitHostPort(addr)
			if err != nil {
				log.Fatalf("bad peer address %q: %v", addr, err)
			}
			httpPeerMap[id] = net.JoinHostPort(host, port)
		}
	}
	ranges := RangesFromSplits(*splits)
	var replicas map[uint64][]uint64
	if *layout != "" {
		ranges, replicas, err = multiraft.ParseLayout(*layout)
		if err != nil {
			log.Fatal(err)
		}
	}
	node, err := server.NewNode(server.Config{
		NodeID:                    *id,
		ListenAddr:                *listen,
		Peers:                     peerMap,
		Ranges:                    ranges,
		RangeReplicas:             replicas,
		RequestTimeout:            *timeout,
		DataDir:                   *dataDir,
		HTTPListenAddr:            *httpListen,
		HTTPPeers:                 httpPeerMap,
		MetadataURL:               *metadataURL,
		MetadataURLs:              strings.FieldsFunc(*metadataURLs, func(r rune) bool { return r == ',' }),
		EnableTransactions:        *transactions,
		AutoSplitKeys:             *autoSplit,
		AutoRebalance:             *autoRebalance,
		EnableTransactionRecovery: *recovery,
		EnableTopologyFencing:     *topology,
	})
	if err != nil {
		log.Fatal(err)
	}
	ctx, stop := signal.NotifyContext(context.Background(), syscall.SIGINT, syscall.SIGTERM)
	defer stop()
	if err := node.Serve(ctx); err != nil {
		log.Fatal(err)
	}
}

// RangesFromSplits turns split keys into contiguous half-open ranges with
// IDs 1..N+1 covering the whole keyspace.
func RangesFromSplits(splits string) []multiraft.RangeDescriptor {
	var keys []string
	for _, s := range strings.Split(splits, ",") {
		if s = strings.TrimSpace(s); s != "" {
			keys = append(keys, s)
		}
	}
	sort.Strings(keys)
	out := make([]multiraft.RangeDescriptor, 0, len(keys)+1)
	start := ""
	for i, k := range keys {
		out = append(out, multiraft.RangeDescriptor{ID: uint64(i + 1), StartKey: start, EndKey: k})
		start = k
	}
	return append(out, multiraft.RangeDescriptor{ID: uint64(len(keys) + 1), StartKey: start})
}

func parsePeers(s string) (map[uint64]string, error) {
	out := map[uint64]string{}
	for _, part := range strings.Split(s, ",") {
		kv := strings.SplitN(strings.TrimSpace(part), "=", 2)
		if len(kv) != 2 {
			return nil, fmt.Errorf("bad peer %q, want id=host:port", part)
		}
		id, err := strconv.ParseUint(kv[0], 10, 64)
		if err != nil || id == 0 {
			return nil, fmt.Errorf("bad peer id %q", kv[0])
		}
		out[id] = kv[1]
	}
	return out, nil
}

func mustUint(s string) uint64 {
	v, err := strconv.ParseUint(s, 10, 64)
	if err != nil {
		log.Fatalf("bad integer %q", s)
	}
	return v
}

func mustDur(s string) time.Duration {
	v, err := time.ParseDuration(s)
	if err != nil {
		log.Fatalf("bad duration %q", s)
	}
	return v
}

func atoi(s string) int {
	v, err := strconv.Atoi(s)
	if err != nil {
		log.Fatalf("expected an integer, got %q", s)
	}
	return v
}
