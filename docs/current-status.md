# Implementation and validation status

## Implemented behavior

| Component | Behavior |
|---|---|
| Sharding and Multi-Raft | Independent replicated range groups with persistent logs and per-range leader election |
| Replicated metadata | Range routing, quorum reads, monotonic timestamps and immutable transaction decisions |
| Distributed transactions | Durable prepare, coordinated commit/abort, participant acknowledgments and decision redelivery |
| MVCC | Versioned values, snapshot reads, guarded writes and retained historical versions |
| Owned transaction recovery | Replicated logical leases fence abandoned coordinators with explicit abort decisions |
| Maintenance migration | Latest-value export/import into a fresh epoch; source containers and volumes are retained |
| Backup and restore | Consistent cold capture and restoration into an isolated deployment |
| Visualizer | Live topology, routing, transfers, snapshot comparison and recorded 2PC observations |
| Monitoring | Prometheus scrapes and provisioned Grafana dashboards for RPC, transaction, process and Raft metrics |

The default deployment has two ranges on KV nodes 1,2,3. The checked-in
maintenance layout produces three ranges, each replicated on those same nodes.
Setup commands are in [deployment](transaction-deployment.md),
[maintenance migration](maintenance-migration.md) and [monitoring](monitoring.md).

## Observed validation

The December 14 local Docker migration verified 961 imported values, all
node/range placements, a guarded cross-range transfer, reads with one KV process
hard-killed and reads after every destination KV process restarted. The bank
workload recorded 24 audits, zero invariant violations and zero request errors.
Its ten benchmark accounts were subsequently restored through a guarded
transaction, followed by verification of all 961 source values. Browser and
API checks confirmed three reachable KV nodes, three shard groups, preserved
demo balances and three available trace endpoints.

The structured [maintenance evidence](maintenance-validation.json) identifies
the run, images and source-report checksum. The incident analysis is in
[maintenance drain diagnosis](maintenance-drain-diagnosis.md).

[Earlier validation summaries](validation-evidence.json) and the
[December 6 source run](source-validation.md) are historical evidence with their
own source and coverage limitations. They are not measurements of every later
checkout. December 7 evaluation recorded successful 16-worker baseline mixes
with five-second RPC attempts after shorter attempts had stalled; this does not
establish stability at arbitrary concurrency.

## Source checks, December 14

The full Go test suite and vet passed, along with the tagged coordinator
crash-barrier tests and tagged server vet. Python checks passed 27 metadata,
19 maintenance, 23 validation-runner and 17 evaluation tests. All 13 frontend
JavaScript tests passed. The documentation check found no broken relative links
across 20 Markdown files or generated artifacts in the submission file set.

The race detector could not run because `CGO_ENABLED=0`; it reported that cgo is
required. These source checks did not restart Docker or repeat the historical
integration workloads. Run commands are documented in [evaluation](evaluation.md).

## Limits

- Isolation targets snapshot isolation, not cross-range serializability.
- Migration is maintenance-only, copies latest live values and starts a new
  transaction/snapshot epoch. Old history remains with the retained source.
- Owned abandonment recovery aborts; it does not transfer ownership to commit
  an unknown request. Legacy PENDING records require explicit quiesced recovery.
- MVCC and transaction-journal garbage collection are not implemented.
- Local Docker replicas share one host. Process-failure results do not establish
  machine, zone or cloud availability.
- Internal APIs have no authentication/TLS; they belong on private networks.
- The visualizer records service events and topology observations, not individual
  Raft packets. Its replica fan-out is explicitly labeled as an illustration.
- Published metadata HTTP has one host endpoint, even though KV nodes use three
  internal metadata replicas for failover.
- Exhaustive crash interleavings, final high-load performance, race-detector
  coverage and multi-machine cloud operation are not established by these results.
