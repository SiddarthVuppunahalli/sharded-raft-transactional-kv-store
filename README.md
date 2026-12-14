# Sharded, Strongly Consistent Distributed Key-Value Store

## Project visualizer

With the registered transaction cluster running, `go run ./cmd/kvvisualizer`
serves the dashboard at <http://localhost:8090>. Explore live per-range Raft
replicas, routing lookups, cross-range transfers, durable decisions, MVCC snapshot
comparisons and balances across a restart. Import actual kvbench JSON for
throughput, latency and error charts. A guided walkthrough follows the project
concepts in presentation order.

See [the visualizer guide](docs/transaction-visualizer.md) for setup and the Docker
sidecar. Online splits/movement and packet tracing remain explicitly
unavailable; the UI does not simulate successful migrations or protocol events.

## Abstract

This project implements a distributed key-value database that partitions keys into fixed ranges and replicates each range with its own Raft consensus group (Multi-Raft). A replicated metadata service directs requests to range leaders and allocates monotonic timestamps. Raft provides leader election and durable log replication. Multi-Version Concurrency Control (MVCC) retains committed versions for snapshot reads, and a durable two-phase commit (2PC) coordinator records a single commit or abort decision for transactions spanning ranges.

The prototype supports replication, leader failover, range routing, concurrent transactions, and atomic cross-range writes. Transaction isolation targets **snapshot isolation**. The [maintenance migration tool](docs/maintenance-migration.md) exports latest values into fresh groups with split boundaries and different replica placements, retaining the old deployment and history. It starts a new snapshot/transaction epoch; the local three-node Docker migration and fault/restart gates passed for 961 values. Transaction history fences live structural edits; serializable cross-range transactions and online migration are not implemented. See [current status](docs/current-status.md) for implemented behavior, validation scope and limitations.

## Run and evaluate

Use the [transaction deployment guide](docs/transaction-deployment.md) to start and register the three-KV/three-metadata cluster. The base Compose file alone does not enable transactions.

- [Evaluation and validation commands](docs/evaluation.md): performance workloads, failure tests, source identity, and result interpretation.
- [Recorded validation evidence](docs/validation-evidence.json): selected results from earlier local Docker runs, with source-summary hashes.
- [Visualizer walkthrough](docs/transaction-visualizer.md): routing, cross-range transfers, conflict detection, MVCC, and recovery scenes.
- [Grafana monitoring](docs/monitoring.md): optional historical metrics for local or Azure deployments, including latency, errors, transaction outcomes, and Raft progress.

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
