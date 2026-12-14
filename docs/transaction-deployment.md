# Transaction deployment

## Fresh local cluster

The [README quick start](../README.md#run-locally-fresh-deployment) is the complete
fresh-start sequence, including prerequisites, smoke checks and frontend launch.
The commands here run from the repository root with Docker Desktop available:

```powershell
$txnCompose = @('-f', 'docker-compose.yml', '-f', 'deploy/docker-compose.transactions.yml')
docker compose @txnCompose config --quiet
docker compose @txnCompose build kv1 metadata
docker compose @txnCompose up -d --wait --wait-timeout 120
```

The overlay creates three KV services and three metadata replicas, each with an
independent persistent volume. Only `kv1` and `metadata` build the shared images.
The base Compose file alone does not enable transactions.

After leader election, register the default two-range map:

```powershell
docker compose @txnCompose exec metadata python -m backend.cmd.ranges register --node-url http://kv1:8080 --range-ids 1,2 --metadata-url http://metadata:8080
```

Registration returns the two descriptors. A transient startup connection or
election error can be retried after a few seconds. This registration command is
for the default deployment only; a migrated target retains its own registered map.

The default ranges are before `m` and `m` onward, both replicated on nodes 1,2,3.
Custom splits require matching range IDs. Transaction mode rejects legacy
unversioned values; its six `*-txn-data` volumes are separate from legacy data.
Named volumes survive container replacement. `down -v` deletes those volumes.

## Configuration

| Setting | Transaction overlay |
|---|---|
| `KV_TRANSACTIONS` | `true`; enables MVCC and public transaction RPCs |
| `KV_TXN_RECOVERY` | `true`; owned Begin, renewable leases and expiry-abort recovery |
| `KV_TXN_TOPOLOGY_FENCING` | `true`; binds transaction participants to range identities |
| `KV_METADATA_URLS` | All three internal metadata HTTP replicas |
| `KV_DATA_DIR` | `/data` on each independent named volume |

Metadata replicas implement the [API contract](metadata-api.md). All configured
metadata URLs belong to the same Raft cluster. Reverse-proxy base paths such as
`/be` are preserved. Metadata HTTP does not proxy participant gRPC traffic;
`KV_PEERS` contains addresses reachable by the KV services.

Metadata timestamps and decisions are quorum-backed. Transport errors and HTTP
502/503/504 can fail over to another configured replica within the request
deadline. Application errors and malformed success responses are returned to
the caller. Retry identity and immutable decisions are preserved. An unavailable
endpoint never implies that a transaction aborted.

Lease expiry applies only to owned transactions. Legacy PENDING records are not
automatically upgraded or expired. Topology fencing prevents incompatible
same-epoch structural edits; maintenance migration creates a separate epoch.

## Bank smoke test

```powershell
docker compose @txnCompose run --rm tools kvbench --workload bank --duration 20s --concurrency 4 --accounts 10 --op-timeout 10s --out /results/transactions-bank.json
```

This workload initializes and changes the ten benchmark accounts. A complete
result contains `correctness: "OK"`, nonzero audits, transfer activity and zero
balance violations. SKIPPED/UNKNOWN results are incomplete, even if the process
exits zero. Completed attempts include aborts and possible no-ops.

## Frontend and monitoring

The [visualizer guide](transaction-visualizer.md) provides the container and
direct-Go launch commands. [Monitoring](monitoring.md) provides the independent
Prometheus/Grafana stack. Neither the visualizer nor monitoring starts database
services automatically.

## Stop and resume

```powershell
docker compose @txnCompose stop
docker compose @txnCompose start
```

After a successful migration, the generated destination Compose file identifies
the current deployment. Start that deployment rather than the stale original:

```powershell
$targetCompose = '.local-tests/migrations/RUN_ID/compose.json'
docker compose -f $targetCompose start
```

`RUN_ID` is the evidence directory printed by the migration command. Source and
destination must not serve clients concurrently after cutover. The source no
longer includes later destination writes.

## Maintenance and backup

[Maintenance migration](maintenance-migration.md) exports latest values into fresh
groups, including a three-shard layout on the original three KV node IDs.
[Cold backup/restore](transaction-backup.md) preserves the complete source state
in an isolated clone. Restore does not overwrite existing volumes or switch
client endpoints. Metadata and KV volumes represent one consistent checkpoint.
