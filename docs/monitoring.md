# Grafana monitoring

The visualizer explains individual operations. Grafana records how the deployed
system behaves over time, including endpoint availability, request load and
per-range Raft progress during failure and recovery.

The path is: KV nodes and visualizer expose `GET /metrics`; Prometheus scrapes
them every five seconds; Grafana queries Prometheus. No browser CORS change is
needed. Scrapes read process and Raft state; they do not issue transactions,
allocate timestamps, or write keys.

## Included measurements

| Measurement | What it helps demonstrate | Interpretation |
| --- | --- | --- |
| Metrics endpoint reachability | A replica disappears and returns | Scrape success is not quorum or write availability |
| KV RPC rate, errors and p95 duration | Load and disruption during failover | Counts server attempts, including retries and snapshot reads |
| Public Txn response outcomes | Committed, aborted and uncertain responses | Includes read-only requests and retries; not unique transactions or durable decision counts |
| Visualizer API rate, statuses and p95 duration | Slow or failing user actions | Includes time waiting for downstream services |
| Observed leader ID and term per range/replica | Elections and leader convergence | Observations can temporarily disagree; a leader ID does not prove quorum |
| Commit index per range/replica | Replicas progressing and catching up | Compare replicas within the same range |
| Commit minus application applied index | Local apply backlog | This is not follower replication lag |
| Process CPU, memory and Go goroutines | Resource pressure | Process metrics, not total VM/container resource usage |

The implementation uses separate registries for each node/process, bounded route
labels, and no keys or transaction IDs in labels. Counters reset on process
restart; dashboard rate queries account for counter resets. The dashboard is
provisioned from versioned JSON with a preconfigured Prometheus data source.

Not included: metadata Raft internals, pending decision/intent counts, recovery
acknowledgment latency, VM-wide CPU/disk, logs, traces or notifications. Those
need additional instrumentation or exporters. A graph cannot prove atomicity;
continue using coherent snapshots, journal inspection and correctness tests.

## Rebuild the application first

Running Azure images built before this change do not expose these metrics.
Rebuild and redeploy the KV node and visualizer images using your existing Azure
workflow. Keep persistent data volumes. The KV HTTP listener must be enabled
(`KV_HTTP_LISTEN`, normally `:8080`). The visualizer exposes `/metrics` on its
existing HTTP listener.

Verify from the machine that will run Prometheus:

```sh
curl -fsS http://KV1_PRIVATE_IP:8080/metrics
curl -fsS http://VISUALIZER_PRIVATE_IP:8090/metrics
```

Use the actual **published HTTP ports**. A VM running the repository's base
Compose file publishes KV HTTP on 8081, 8082 and 8083; a per-VM deployment may
publish 8080 instead. Do not use the gRPC ports (7000/7001/etc.).

## Azure setup

Run this optional stack on one existing VM that can reach all application VMs
over the private network. It is a standalone Compose project and does not alter
the app's topology. This adds two containers; it does not provision an Azure
Managed Grafana or Azure Monitor resource.

1. In `deploy/monitoring/targets/kvnodes.json`, replace the example
   `host.docker.internal` addresses with each KV node's Azure private IP/DNS and
   published HTTP port. Retain a separate `node` label per endpoint. Add entries
   for additional replicas if needed.
2. In `deploy/monitoring/targets/visualizer.json`, set the reachable private
   visualizer address and published port. If it only binds to host loopback,
   publish it on the VM's private interface so the Prometheus container can reach
   it. Use an NSG rule restricted to the monitoring VM for these HTTP ports.
   Do not expose node APIs or metrics publicly.
3. Set an admin password and start monitoring from the repository root:

```sh
export GRAFANA_ADMIN_PASSWORD='REPLACE_WITH_A_STRONG_PASSWORD'
docker compose -p kvmonitor -f deploy/docker-compose.monitoring.yml config --quiet
docker compose -p kvmonitor -f deploy/docker-compose.monitoring.yml up -d
```

In PowerShell, set the variable with
`$env:GRAFANA_ADMIN_PASSWORD = 'REPLACE_WITH_A_STRONG_PASSWORD'`.

The credentials initialize a fresh Grafana data volume. Changing the environment
variable later does not reset an existing user's password.

4. From your laptop, forward the loopback-only dashboard and Prometheus ports:

```sh
ssh -N -L 3000:127.0.0.1:3000 -L 9090:127.0.0.1:9090 AZURE_USER@MONITORING_VM_PUBLIC_IP
```

Open [Grafana](http://localhost:3000), log in as `admin` with your chosen password,
and select **KV Store â†’ Sharded KV Store - Operations**. Its direct path is
`/d/kvstore-operations`. Check [Prometheus targets](http://localhost:9090/targets)
if panels have no data. No public inbound 3000/9090 rule is required.

Targets are reloaded from the mounted JSON files. There is seven-day metric
retention with a 2 GB retention limit, plus normal WAL/head overhead. Metrics and
Grafana settings use named volumes. `down` retains them; `down -v` deletes them.
The image versions are pinned for reproducibility; review updates before
long-term operation.

## Local Compose setup

Start the database and frontend using the [README quick start](../README.md#run-locally-fresh-deployment).
Choose the monitoring command that matches the application deployment.

### Fresh default deployment

The base monitoring file uses `monitoring/targets`, configured for Docker Desktop
host ports 8081..8083 and frontend port 8090. It does not require an application
network attachment:

```powershell
$env:GRAFANA_ADMIN_PASSWORD = 'replace-with-a-local-admin-password'
$monitorCompose = @('-p', 'kvmonitor', '-f', 'deploy/docker-compose.monitoring.yml')
docker compose @monitorCompose up -d
```

### Published migration target

The local overlay uses `monitoring/targets-local`: KV host ports 28081..28083
and the native frontend at port 8091. Start that frontend using the migrated
command in [maintenance migration](maintenance-migration.md) first. Replace
`RUN_ID` with the successful migration's evidence directory:

```powershell
$targetCompose = '.local-tests/migrations/RUN_ID/compose.json'
$targetConfig = Get-Content $targetCompose -Raw | ConvertFrom-Json
$env:KV_MONITOR_NETWORK = "$($targetConfig.name)_migration"
$env:GRAFANA_ADMIN_PASSWORD = 'replace-with-a-local-admin-password'
$monitorCompose = @('-p', 'kvmonitor', '-f', 'deploy/docker-compose.monitoring.yml', '-f', 'deploy/docker-compose.monitoring.local.yml')
docker compose @monitorCompose up -d
```

These endpoints use `host.docker.internal` and were verified reachable from
Prometheus on Docker Desktop. The overlay additionally attaches the generated
target network; setting `KV_MONITOR_NETWORK` avoids relying on an old source
network. Service DNS such as `kv1:8080` only works on the correct shared network.

Monitoring startup does not start/restart the application. Open
<http://localhost:3000/d/kvstore-operations>. The username is `admin`, with the
password configured above for a fresh volume. Existing Grafana volumes retain
their current password. Stop/resume monitoring with
`docker compose @monitorCompose stop` / `docker compose @monitorCompose start`.

Prometheus reloads these target files automatically within ten seconds and
scrapes every five seconds. Check <http://localhost:9090/targets>; all three KV
targets and the visualizer should be UP. After cutover, select the last five
minutes in Grafana; historical samples from the stopped source remain retained.

## Sampling and interpretation

Five-second sampling can miss a fast election or short backlog. Sparse traffic
makes p95 noisy; no requests yields no latency/error-ratio data, rather than a
healthy zero. Prometheus downtime creates a collection gap. Availability during
failover still depends on each affected range and metadata retaining a quorum.

## Validation

```sh
go test ./observability ./cmd/kvvisualizer
go test ./server -run 'TestMetricsExposeLocalRangeState|TestCrashInspectionAbsentFromOrdinaryBuild'
go test ./...
docker compose -p kvmonitor -f deploy/docker-compose.monitoring.yml config --quiet
docker compose -p kvmonitor -f deploy/docker-compose.monitoring.yml run --rm --entrypoint promtool prometheus check config /etc/prometheus/prometheus.yml
```

After startup, verify all expected targets are UP and perform a transfer to
populate duration/outcome panels. The full server suite requires local socket
communication; container checks require a working Docker engine.
