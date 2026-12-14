# Sharded, Strongly Consistent Distributed Key-Value Store

## Abstract

This project implements a distributed key-value database that partitions keys into fixed ranges and replicates each range with its own Raft consensus group (Multi-Raft). A replicated metadata service directs requests to range leaders and allocates monotonic timestamps. Raft provides leader election and durable log replication. Multi-Version Concurrency Control (MVCC) retains committed versions for snapshot reads, and a durable two-phase commit (2PC) coordinator records a single commit or abort decision for transactions spanning ranges.

The prototype supports replication, leader failover, range routing, concurrent transactions, and atomic cross-range writes. Transaction isolation targets **snapshot isolation**. The [maintenance migration tool](docs/maintenance-migration.md) exports latest values into fresh groups with split boundaries and different replica placements, retaining the old deployment and history. It starts a new snapshot/transaction epoch; the local three-node Docker migration and fault/restart gates passed for 961 values. Transaction history fences live structural edits; serializable cross-range transactions and online migration are not implemented. See [current status](docs/current-status.md) for implemented behavior, validation scope and limitations.

## Business Value

Applications such as inventory management, order processing, and account services need data that remains correct when servers fail. Partitioning key ranges lets the database distribute load and add capacity as data grows. Replication keeps a range available after a replica fails, provided its Raft group retains a majority. MVCC supports concurrent reads, while 2PC prevents a multi-range update from committing on only some ranges. Together, these capabilities reduce the need for application teams to build their own sharding, failover, and transaction recovery logic.

## Architecture

```mermaid
flowchart TB
    C[Client application] --> API[Key-value and transaction API]
    API --> R[Range router]
    R <--> M[Replicated metadata service<br/>range map and timestamp allocation]
    API --> TC[Durable 2PC coordinator]
    TC -->|persist transaction decision| M

    R --> L1[Range A leader]
    R --> L2[Range B leader]
    TC -->|prepare / commit / abort| L1
    TC -->|prepare / commit / abort| L2

    subgraph A[Range A: Raft group]
        L1 <--> A2[Replica 2]
        L1 <--> A3[Replica 3]
    end
    subgraph B[Range B: Raft group]
        L2 <--> B2[Replica 2]
        L2 <--> B3[Replica 3]
    end

    L1 --> S1[(Persistent log + MVCC versions)]
    L2 --> S2[(Persistent log + MVCC versions)]
```

The default deployment gives each range three replicas and commits through a Raft majority. The default nodes host every range; an explicit static layout can place ranges on different subsets for maintenance migration. The metadata service stores the key-range map and allocates transaction timestamps. For a cross-range transaction, the coordinator asks each participating leader to durably prepare, then records the decision in replicated metadata before delivering commit or abort. Recovery replays terminal decisions; metadata leases explicitly abort abandoned owned transactions. A range cannot accept new writes without a quorum.

## Technology used

| Component | Technology | Purpose |
| --- | --- | --- |
| KV services | Go | Concurrency, storage, and transaction services |
| Inter-node communication | gRPC and Protocol Buffers | Typed APIs for routing, Raft transport, and transaction messages |
| Range consensus | `go.etcd.io/raft/v3` | Separate Raft state machines for each key range |
| Metadata | Python, custom Raft, SQLite | Replicated routing, timestamp allocation, and transaction decisions |
| Local storage | Pebble | Persistent Raft state and versioned key-value records |
| Deployment | Docker Compose | Reproducible multi-node development and failure experiments |
| Evaluation | Go tests and fault-injection scripts | Check transaction correctness, throughput, latency, and recovery under crashes and partitions |

## Run locally: fresh deployment

The commands below use **PowerShell from the repository root**, in the same
terminal unless a second terminal is specified. The recommended path runs the
database and frontend in Docker; no host Go, Python, Node.js or npm installation
is needed for this fresh-start path.

**Already migrated this checkout?** Use [Resume an existing migrated deployment](#resume-an-existing-migrated-deployment)
instead. Starting the original source after cutover can expose stale data.

### 1. Prerequisites

- Docker Desktop running with Linux containers and Docker Compose v2 supporting
  the `!reset` tag used by the transaction overlay.
- Git and a local clone of this repository.
- Available ports: 7001–7003, 8081–8083, 18080 and 8090. Optional monitoring also
  uses ports 3000 and 9090.

Confirm Docker and Compose are available:

```powershell
docker version
docker compose version
```

### 2. Build and start the database

```powershell
$txnCompose = @('-f', 'docker-compose.yml', '-f', 'deploy/docker-compose.transactions.yml')
$demoCompose = $txnCompose + @('-f', 'deploy/docker-compose.visualizer.yml')

docker compose @txnCompose config --quiet
docker compose @txnCompose build kv1 metadata
docker compose @txnCompose up -d --wait --wait-timeout 120
docker compose @txnCompose ps
```

Expected: **three KV nodes and three metadata replicas**. This starts with two
shards, before `m` and `m` onward, both replicated on KV1, KV2 and KV3. The optional
maintenance workflow below produces three shards on the same three KV node IDs.
The transaction overlay is required; `docker compose up` alone leaves the public
transaction API disabled.

### 3. Register the ranges and check a read/write

```powershell
docker compose @txnCompose exec -T metadata python -m backend.cmd.ranges register --node-url http://kv1:8080 --range-ids 1,2 --metadata-url http://metadata:8080

docker compose @txnCompose run --rm -T tools kvctl put b-split-demo left
docker compose @txnCompose run --rm -T tools kvctl get b-split-demo
docker compose @txnCompose run --rm -T tools kvctl put h-split-demo right
```

Expected read result: **`left`**. The two seed keys also populate both children
of a later split. If registration reports a transient connection/election error,
wait a few seconds and repeat registration before continuing. Registration is
for this default two-range deployment, not a migrated target.

### 4. Start the frontend

```powershell
docker compose @demoCompose up -d --no-deps --build visualizer
Start-Process 'http://localhost:8090'
```

Expected: **3/3 KV nodes reachable**. If the demo accounts are not initialized,
click **Initialize / reset to 100 each**; it writes only the two demo account keys.
In **Move money**, transfer 10 from Alice to Bob and observe **COMMITTED**,
**2/2 acknowledgments**, and a conserved total of **200**. **Locate a key** and
**Read the past** expose routing and MVCC snapshot reads.

The frontend is embedded HTML/CSS/JavaScript: there is no separate npm build.
As an alternative to its Docker container, Go 1.24+ can run
`go run ./cmd/kvvisualizer` in another terminal against these default ports.
Use one frontend launch method at a time; both default to port 8090.

### 5. Optional: Grafana and Prometheus

For the fresh deployment above, use the **base monitoring file**, whose targets
are KV ports 8081–8083 and frontend port 8090:

```powershell
$env:GRAFANA_ADMIN_PASSWORD = 'replace-with-a-local-admin-password'
$monitorCompose = @('-p', 'kvmonitor', '-f', 'deploy/docker-compose.monitoring.yml')
docker compose @monitorCompose up -d
```

Open [Grafana](http://localhost:3000/d/kvstore-operations), username **admin**,
with the password set above. [Prometheus targets](http://localhost:9090/targets)
should show all three KV nodes and the frontend as **UP**. Dashboard panels
populate after several five-second scrapes and application requests. An existing
Grafana data volume retains its existing password; changing the environment
variable does not reset it.

The monitoring **local overlay** instead targets the migrated ports. Use the
[monitoring guide](docs/monitoring.md#local-compose-setup) when monitoring an
already migrated deployment.

### Stop and restart the fresh deployment

```powershell
docker compose @demoCompose stop
# If monitoring was started in this terminal:
docker compose @monitorCompose stop

# Resume the same database and frontend without deleting data:
docker compose @demoCompose start
```

`stop` retains containers and volumes. `down -v` deletes persistent data and is
not part of this workflow. A native `go run` frontend stops with Ctrl+C in its
own terminal. Monitoring can be resumed with `docker compose @monitorCompose start`.

## Optional: migrate to three shards

This step additionally requires **host Python 3.10+**. Keep the source database
running, but pause all clients, benchmarks and frontend polling first. For the
Docker frontend above:

```powershell
docker compose @demoCompose stop visualizer
python scripts/maintenance/migrate.py --target migration-demo
python scripts/maintenance/migrate.py --target migration-demo --run --publish --verify-bank
```

Use a fresh target name for each run. The driver prints an evidence directory
containing `compose.json` and `report.json`. PASS leaves the original source
stopped and retained, and a new three-shard deployment running. Every shard uses
KV nodes **1,2,3**. The bank gate initializes/changes the destination's ten benchmark
accounts after verifying imported values; source values remain retained.

The migrated frontend uses different ports. With **host Go 1.24+**, run in a
second terminal from the repository root:

```powershell
go run ./cmd/kvvisualizer --listen 127.0.0.1:8091 --addrs localhost:27001,localhost:27002,localhost:27003 --metadata-urls http://localhost:28080 --node-http-urls http://localhost:28081,http://localhost:28082,http://localhost:28083
```

Open <http://localhost:8091>. Expected: three shard groups (Ranges **3,4,2**),
each replicated across three reachable KV nodes. The frontend observes the
result; it does not execute migration. Complete behavior, failure handling and
custom-source commands are in [maintenance migration](docs/maintenance-migration.md).

## Resume an existing migrated deployment

Generated migration files are local artifacts, not included in a fresh clone.
Replace `RUN_ID` with the successful run directory printed by the migration:

```powershell
$targetCompose = '.local-tests/migrations/RUN_ID/compose.json'
docker compose -f $targetCompose start
docker compose -f $targetCompose ps
```

Start the migrated frontend using the port-8091 command above in a second
terminal. Do **not** re-register ranges 1,2 or restart the original source.
The generated file identifies the deployment that contains the latest writes.

To stop it, use Ctrl+C for the native frontend and:

```powershell
docker compose -f $targetCompose stop
```

| Endpoint | Fresh deployment | Published migration target |
|---|---|---|
| KV gRPC | 7001–7003 | 27001–27003 |
| KV HTTP / metrics | 8081–8083 | 28081–28083 |
| Metadata HTTP | 18080 | 28080 |
| Frontend | 8090 | 8091 |
| Grafana / Prometheus, optional | 3000 / 9090 | 3000 / 9090 |

The [visualizer guide](docs/transaction-visualizer.md) describes all controls,
retry behavior and tracing configuration. The UI does not simulate successful
migrations or individual Raft packets.

## Run and evaluate

The [transaction deployment guide](docs/transaction-deployment.md) provides
configuration details and bank smoke-test commands for the quick start above.

- [Evaluation and validation commands](docs/evaluation.md): performance workloads, failure tests, source identity, and result interpretation.
- [Recorded validation evidence](docs/validation-evidence.json): selected results from earlier local Docker runs, with source-summary hashes.
- [Visualizer walkthrough](docs/transaction-visualizer.md): routing, cross-range transfers, conflict detection, MVCC, and recovery scenes.
- [Grafana monitoring](docs/monitoring.md): optional historical metrics for local or Azure deployments, including latency, errors, transaction outcomes, and Raft progress.
