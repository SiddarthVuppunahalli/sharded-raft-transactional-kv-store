// kvvisualizer serves a local demonstration UI backed by the real public Txn API.
package main

import (
	"context"
	"embed"
	"flag"
	"io/fs"
	"log"
	"net/http"
	"strings"
	"time"

	"github.com/SiddarthVuppunahalli/sharded-raft-transactional-kv-store/client"
	"github.com/SiddarthVuppunahalli/sharded-raft-transactional-kv-store/observability"
	"github.com/SiddarthVuppunahalli/sharded-raft-transactional-kv-store/transactions"
)

//go:embed web/*
var assets embed.FS

func main() {
	listen := flag.String("listen", "127.0.0.1:8090", "HTTP listen address")
	addresses := flag.String("addrs", "localhost:7001,localhost:7002,localhost:7003", "gRPC peers ordered by node ID")
	metadata := flag.String("metadata-urls", "http://localhost:18080", "comma-separated replicas of the same metadata cluster")
	attemptTimeout := flag.Duration("attempt-timeout", client.DefaultAttemptTimeout, "timeout for each gRPC operation attempt")
	traceAddresses := flag.String("node-http-urls", "http://localhost:8081,http://localhost:8082,http://localhost:8083", "KV HTTP endpoints for demo transaction traces")
	flag.Parse()
	if *attemptTimeout <= 0 {
		log.Fatal("attempt-timeout must be positive")
	}
	addrs := strings.Split(*addresses, ",")
	for i := range addrs {
		addrs[i] = strings.TrimSpace(addrs[i])
		if addrs[i] == "" {
			log.Fatal("empty node address")
		}
	}
	kv, err := client.New(addrs)
	if err != nil {
		log.Fatal(err)
	}
	defer kv.Close()
	kv.AttemptTimeout = *attemptTimeout
	urls := strings.Split(*metadata, ",")
	for i := range urls {
		urls[i] = strings.TrimSpace(urls[i])
	}
	pool, err := transactions.NewMetadataEndpoints("", urls, nil)
	if err != nil {
		log.Fatal(err)
	}
	metadataAPI := &transactions.HTTPMetadata{Endpoints: pool}
	peers := map[uint64]string{}
	for i, addr := range addrs {
		peers[uint64(i+1)] = addr
	}
	reader := transactions.NewGRPCParticipant(peers)
	defer reader.Close()
	reader.AttemptTimeout = *attemptTimeout
	s := &demoServer{kv: kv, journal: &transactions.HTTPJournal{Endpoints: pool}, metadata: metadataAPI, clock: metadataAPI, reader: reader, addrs: addrs, metadataURLs: urls, probeClient: &http.Client{Timeout: 1500 * time.Millisecond}}
	s.traceURLs, err = parseTraceURLs(*traceAddresses)
	if err != nil {
		log.Fatal(err)
	}
	s.traceClient = &http.Client{Timeout: 900 * time.Millisecond}
	ctx, cancel := context.WithTimeout(context.Background(), 3*time.Second)
	if err := kv.Refresh(ctx); err != nil {
		log.Printf("cluster not ready yet: %v", err)
	}
	cancel()
	log.Printf("Distributed systems visualizer: http://%s (demo keys: %s, %s)", *listen, accountKeys[0], accountKeys[1])
	log.Printf("visualizer timeouts: grpc-attempt=%s request=22s", *attemptTimeout)
	server := &http.Server{Addr: *listen, Handler: s.handler(), ReadHeaderTimeout: 5 * time.Second, WriteTimeout: 30 * time.Second, IdleTimeout: 60 * time.Second}
	log.Fatal(server.ListenAndServe())
}

func (s *demoServer) handler() http.Handler {
	metrics := observability.New()
	mux := http.NewServeMux()
	mux.Handle("GET /metrics", metrics.Handler())
	mux.HandleFunc("GET /api/state", s.state)
	mux.HandleFunc("GET /api/cluster", s.cluster)
	mux.HandleFunc("GET /api/transaction", s.transaction)
	mux.HandleFunc("GET /api/trace", s.trace)
	mux.HandleFunc("GET /api/lookup", s.lookup)
	mux.HandleFunc("POST /api/snapshots", s.captureSnapshot)
	mux.HandleFunc("GET /api/snapshots/{id}", s.compareSnapshot)
	mux.HandleFunc("POST /api/reset", s.reset)
	mux.HandleFunc("POST /api/transfer", s.transfer)
	mux.HandleFunc("GET /api/", func(w http.ResponseWriter, r *http.Request) {
		respond(w, http.StatusNotFound, map[string]string{"error": "unknown API route"})
	})
	web, _ := fs.Sub(assets, "web")
	mux.Handle("GET /", http.FileServer(http.FS(web)))
	return metrics.HTTP(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		w.Header().Set("Cache-Control", "no-store")
		w.Header().Set("X-Content-Type-Options", "nosniff")
		w.Header().Set("Content-Security-Policy", "default-src 'self'; script-src 'self'; style-src 'self'; connect-src 'self'; base-uri 'none'; frame-ancestors 'none'")
		ctx, cancel := context.WithTimeout(r.Context(), 22*time.Second)
		defer cancel()
		mux.ServeHTTP(w, r.WithContext(ctx))
	}), "/api/state", "/api/cluster", "/api/transaction", "/api/trace", "/api/lookup", "/api/snapshots", "/api/snapshots/", "/api/reset", "/api/transfer")
}
