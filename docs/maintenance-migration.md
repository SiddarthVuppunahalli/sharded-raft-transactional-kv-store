# Maintenance range migration

This is operator-initiated latest-value migration into a fresh deployment epoch.
Clients pause, outstanding transactions drain, and source processes stop before
export. Source containers, volumes, MVCC history and transaction records remain
retained. Destination imports use ordinary guarded transactions in fresh groups.
This is not online splitting or same-epoch Raft membership replacement.

## Default layout

| Interval | Original range | Destination range | Destination replicas |
|---|---|---|---|
| Before `g` | 1 | 3 | 1,2,3 |
| `g` through before `m` | 1 | 4 | 1,2,3 |
| `m` onward | 2 | 2, in the new epoch | 1,2,3 |

`deploy/maintenance-layout.json` creates three independent Raft groups on three
KV nodes. No fourth KV service is created. Custom layouts can change placement;
logical key/byte statistics describe that placement, not optimal load balancing.
Automatic split thresholds are not implemented.

## Run

The source requires transactions, owned recovery, topology fencing, one independent
persistent volume per service and restart policies disabled. The default source
is the three-KV/three-metadata transaction Compose deployment. The frontend,
benchmarks and other clients must be paused during maintenance.

Optional visible seed data for both split children:

```powershell
$txnCompose = @('-f', 'docker-compose.yml', '-f', 'deploy/docker-compose.transactions.yml')
docker compose @txnCompose run --rm tools kvctl put b-split-demo left
docker compose @txnCompose run --rm tools kvctl put h-split-demo right
```

Review the layout without contacting Docker, then run with a fresh target name:

```powershell
python scripts/maintenance/migrate.py --target migration-demo
python scripts/maintenance/migrate.py --target migration-demo --run --publish --verify-bank
```

An already migrated deployment can be the source, preserving its latest writes:

```powershell
python scripts/maintenance/migrate.py --source-compose .local-tests/migrations/SOURCE_RUN_ID/compose.json --target migration-next --run --publish --verify-bank
```

`--source-compose` can be repeated for overlays. Source KV IDs are contiguous
1..N, at most eight, with three metadata services. Discovery verifies all source
services and independent volumes; every source KV replica is stopped and exported,
including any node removed from destination placement.

Existing target resources and volume/network name collisions are rejected.
Builds finish before stopping the source; destination images are pinned by ID.
No source/destination volume is overwritten or deleted. On failure, positively
identified destination containers are stopped before source restart is requested.
The saved report contains resource identities and cleanup results.

## Legacy PENDING recovery

The drain gate requires an empty `/internal/transactions` result. That endpoint
includes PENDING records and terminal records with missing acknowledgments.
Legacy records without ownership/lease fields never expire automatically.

For the original transaction deployment, with all clients paused:

```powershell
python scripts/maintenance/recover_legacy.py --txn-id LEGACY_TXN_ID
python scripts/maintenance/recover_legacy.py --txn-id LEGACY_TXN_ID --run
```

Repeat `--txn-id` to select multiple records. The first command displays a plan.
The helper verifies all three source KV coordinators are stopped, quorum-reads
the selected records, and submits ABORTED decisions for legacy PENDING records
through the replicated metadata API. Existing commits are preserved. Restarted
KV workers durably finish participants and acknowledge them. No ownership,
acknowledgments or local timeout decisions are fabricated.

This operation assumes every coordinator is one of the stopped source KV
processes. Active external coordinators, concurrent administration and owned
transactions are outside its scope. Failed delivery remains outstanding; the
drain predicate is unchanged. Decisions and source data remain durable.

## Validation gate

1. Outstanding transactions and incomplete deliveries drain. The journal is
   checked again after stopping KV admission.
2. All source processes and other volume consumers are stopped. A network-isolated
   helper mounts source volumes read-only and copies one range replica at a time
   to private temporary storage. Pebble opens that copy read-only because even
   read-only mode acquires a writable lock. Scratch capacity must cover the
   largest range replica. Each copy is removed after inspection.
3. Export reconstructs committed Raft suffixes beyond participant checkpoints,
   selects the greatest committed prefix and rejects equal-index disagreement,
   prepared intents, legacy values, corruption and inconsistent range identity.
4. Imports use absent-key guards and stable batch IDs, followed by byte-for-byte
   readback. Every assigned node/range pair has the expected live key count;
   unassigned nodes return range-not-found. Split/moved ranges contain live data.
5. A guarded cross-range transfer changes 100/100 to 90/110 and deletes its
   temporary keys afterward.
6. One destination KV process is hard-killed. Value readback succeeds through
   surviving quorums, then succeeds again after all destination KV processes
   restart. Physical placement is checked again.
7. `--verify-bank` runs an audited 40-second bank workload. It initializes and
   changes the destination's ten benchmark accounts after the preservation
   checks. It does not alter the retained source. Correctness requires nonzero
   audits/activity and zero balance violations; UNKNOWN/SKIPPED is rejected.

## Evidence and client cutover

Each run writes `.local-tests/migrations/RUN_ID/report.json`, `snapshot.json`,
`compose.json`, command logs and optional `bank.json`. Snapshots contain real
values and remain excluded from Git. Reports include image IDs, source
fingerprints, snapshot checksums, placement observations and timings.
Maintenance time includes export/import, fault/restart and bank validation.

PASS leaves the source stopped and the destination running. Historical IDs,
timestamps and snapshots remain part of the source epoch. New clients connect
explicitly to the destination; old request IDs/snapshots are not portable across
epochs. After destination writes, restarting the source is not lossless rollback.

For the default published layout, gRPC uses loopback ports 27001..27003,
metadata HTTP uses 28080, and KV HTTP uses 28081..28083:

```powershell
go run ./cmd/kvvisualizer --listen 127.0.0.1:8091 --addrs localhost:27001,localhost:27002,localhost:27003 --metadata-urls http://localhost:28080 --node-http-urls http://localhost:28081,http://localhost:28082,http://localhost:28083
```

The frontend at <http://localhost:8091> observes routing and placement; it does not
execute migration. Reloading starts a fresh browser observation history.

Stop/resume or test one replica using the generated Compose file:

```powershell
$targetCompose = '.local-tests/migrations/RUN_ID/compose.json'
docker compose -f $targetCompose ps
docker compose -f $targetCompose kill --signal KILL kv3
docker compose -f $targetCompose start kv3
docker compose -f $targetCompose stop
```

Each range retains two voters while one KV process is down. More simultaneous
voter failures can remove quorum. `stop` retains containers and volumes.

## Recorded result

The December 14 three-node run passed import/readback for 961 values, placement,
cross-range transfer, replica crash, complete KV restart and banking checks.
Its bank accounts were subsequently restored through an explicit guarded
transaction and all 961 original values were verified again. That preservation
step was a separate operational check; `--verify-bank` itself changes benchmark
balances. [Structured evidence](maintenance-validation.json) records the scope.
