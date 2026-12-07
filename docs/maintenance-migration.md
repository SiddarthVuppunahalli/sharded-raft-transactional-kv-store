# Maintenance range splits and replica movement

This prototype performs **latest-value migration into a new deployment epoch**.
Clients pause, pending transactions drain, source processes stop, committed values
are exported read-only and imported through ordinary transactions into fresh Raft
groups. The old deployment, volumes, MVCC history and journal remain available for
inspection or rollback. No live topology pin is removed or bypassed.

This is operator-initiated maintenance resharding, not online splitting, Raft
membership replacement in an existing group, or transparent continuation of old
snapshots/retries. Timestamp spaces and transaction histories are independent
between source and destination. Reconnect clients explicitly and never replay an
old transaction ID or snapshot against the new deployment. That separation is an
operational cutover rule; the public API does not authenticate epoch provenance.

## Demonstration layout

The checked-in `deploy/maintenance-layout.json` changes the default two-range map:

| Interval | Source range / replicas | Destination range / replicas |
|---|---|---|
| Before `g` | Range 1: nodes 1,2,3 | Range 3: nodes 1,2,3 |
| `g` through before `m` | Range 1: nodes 1,2,3 | Range 4: nodes 2,3,4 |
| `m` onward | Range 2: nodes 1,2,3 | Range 2 in the new epoch: nodes 1,2,3 |

The original range 1 splits into independent groups 3 and 4. For the upper child,
node 4 replaces node 1 as a physical replica. The server creates storage/groups
only on assigned nodes. Each child still has three voters. The driver records
logical bytes/key counts per range and per node; a changed placement is not itself
proof of optimal load balancing. Choose boundaries using measured key/byte stats;
automatic threshold-triggered splitting is not implemented.

## Prepare and run

Use the registered transaction deployment, with owned recovery and topology
fencing enabled. Stop the visualizer's polling, all benchmarks and other clients
before running migration. Do not run concurrent administrative operations. The
source driver currently supports the three-KV/three-metadata Compose deployment.

Seed visible data on both sides of the proposed split if the existing dataset has
none between `g` and `m`. The demonstration gate requires nonempty split/moved
ranges so an empty replica cannot stand in for data movement:

```powershell
docker compose -f docker-compose.yml -f deploy/docker-compose.transactions.yml run --rm tools kvctl put b-split-demo left
docker compose -f docker-compose.yml -f deploy/docker-compose.transactions.yml run --rm tools kvctl put h-split-demo right
```

Review the plan without contacting Docker or modifying a deployment:

```powershell
python scripts/maintenance/migrate.py --target migration-demo
```

Then run the full demonstration gate:

```powershell
python scripts/maintenance/migrate.py --target migration-demo --run --publish --verify-bank
```

Use a fresh target name for every run. Existing project resources, unlabelled
destination volume/network name collisions, malformed layouts and non-independent
source volumes are rejected. Images are built before stopping source processes and
the destination uses pinned image IDs. Builds need Docker and the normal image/module
dependencies available. No paid infrastructure is required.

## What the gate verifies

1. All pending transactions and incomplete deliveries drain. After stopping KV
   admission, the journal must still be empty of outstanding work.
2. All source containers/volume consumers are stopped. A network-isolated helper
   mounts KV volumes read-only. It reconstructs each replica's committed MVCC
   prefix, including committed log entries not yet reflected in its checkpoint.
   It chooses the greatest committed prefix and rejects equal-index disagreement,
   prepared intents, legacy values, corrupt snapshots and inconsistent identity.
3. Fresh groups start with the requested placement. Latest live values are
   imported with absent-key guards and stable batch IDs, then all values are read
   back byte-for-byte. Tombstones, old versions and outcomes stay on the source.
4. Every node/range pair is inspected. Assigned replicas must contain the expected
   live key count; unassigned nodes must return range-not-found.
5. A guarded 100/100 to 90/110 transfer commits across two destination ranges.
   Temporary probe values are deleted afterward.
6. A destination replica is hard-killed. Verification must succeed through the
   survivors, then pass again after every destination KV process restarts.
7. With `--verify-bank`, a 40-second bank workload must contain audited transfer
   activity and report zero invariant violations. This workload intentionally
   resets/mutates the destination's ten benchmark accounts after preservation
   checks; it leaves the source unchanged.

Source/destination volumes are never overwritten or deleted. Failures stop only
positively identified owned destination/helper containers before requesting source
restart. If Docker or abrupt process termination prevents cleanup, inspect the
saved IDs and state before continuing. Do not remove a lock until its run is idle.

## Evidence, cutover and rollback

Each run saves `.local-tests/migrations/<id>/report.json`, the checksummed
`snapshot.json`, generated `compose.json`, command logs and optional bank JSON.
The snapshot contains actual database values and remains ignored. `report.json`
includes image IDs, source commit indexes via the snapshot, placement observations,
key/byte counts and export/import timing. `maintenance_seconds` measures source
stop through verification, including fault/restart gates; it is not pure copy time
or the full operator-controlled client pause interval.

On PASS, the source remains stopped and the destination stays running. With
`--publish`, destination gRPC ports are `27001..27004`, metadata HTTP is `28080`
and KV HTTP ports are `28081..28084`, all bound to loopback. Start a fresh visualizer:

```powershell
go run ./cmd/kvvisualizer --listen 127.0.0.1:8091 --addrs localhost:27001,localhost:27002,localhost:27003,localhost:27004 --metadata-urls http://localhost:28080
```

Open <http://localhost:8091>. Trace `b-split-demo`, `h-split-demo` and `x-viz-bob` to show the three ranges.
Use a fresh browser session; adapter-held snapshots belong to its configured
deployment. The visualizer observes placement and routes; it does not execute migration.

Before any new application writes, rollback consists of stopping the destination
with the generated Compose file and starting the retained source containers whose
IDs are in the report. After destination writes, the source is stale: rollback is
not lossless without a new explicit reverse migration. Keep only one epoch serving
clients at a time. The driver does not switch endpoints or delete either epoch.

## Validation boundary

Local tests cover layout validation, committed suffix replay, binary values,
corruption/intent rejection, retryable imports, cross-node coordination and safe
orchestration ordering. A real Docker PASS from this driver is still required to
claim a demonstrated physical split/move. Unit tests and an offline plan are not
that evidence.
