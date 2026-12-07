# Consistent cold backup and isolated restore

`cmd/kvbackup` is a host-side Docker CLI tool for the six-container transaction
deployment. It captures all three KV volumes and all three metadata volumes
while every source process is stopped. This introduces downtime; it is not an
online backup or a rolling replica snapshot.

## Consistency boundary

Creation discovers the six running Compose containers, validates their actual
configuration and pins their container IDs. Each must have a separate named
`/data` volume, no other mounts, and automatic restart disabled. Other running
volume consumers are rejected. Stop other workloads and administrative actions
for the operation; do not concurrently start, recreate or modify these resources.

The tool stops all six processes before copying any data, then checks that they
are stopped and their volumes have no running consumers. It copies each entire
`/data` directory, including Pebble files/logs, MVCC checkpoints/intents, range
identities and metadata SQLite files/WAL. Metadata contains the replicated
journal, decisions/acknowledgments, timestamp counter, lease clock and topology.
The replicas may have different applied/log positions; ordinary Raft recovery
reconciles them after the full cluster is restored. No single replica file is
treated as an independently consistent cross-range backup.

Each archive is normalized without extraction on the host. Links, special files,
traversal, duplicate names and missing database markers are rejected. A manifest
records all six archive sizes/SHA-256 hashes, immutable Docker image IDs,
environment/commands, original resource IDs and stop-boundary time. Only after
all six archives validate is `manifest.json` published. Partial output without
that manifest is incomplete and cannot be restored.

The source containers are restarted after capture, including on copy failures
or normal cancellation. Stop/start phases use independent bounded contexts so
canceling the client does not immediately race daemon-side stop against restart.
Restart failures are returned even when the backup completed. Abrupt process
termination or an unavailable Docker daemon can prevent restart; inspect the
original containers and start them before resuming service in that case.

## Commands

Run in the repository root with Go and Docker available. Use a new directory
for every capture; existing output directories are refused.

```powershell
go run ./cmd/kvbackup create --out .local-backups/snapshot-001
go run ./cmd/kvbackup verify --dir .local-backups/snapshot-001
go run ./cmd/kvbackup restore --dir .local-backups/snapshot-001 --target kvrestore-001 --start
```

`create` uses `docker-compose.yml` plus
`deploy/docker-compose.transactions.yml`. `--workdir` selects a different
repository root; `--project` overrides its source Compose project. Relative
backup paths use the CLI's current directory. Docker operations have an overall
`--timeout` (default `15m`), with bounded stop/restart cleanup in addition.

Restore first verifies every archive and requires each exact source image ID to
exist in the local Docker engine. It does not pull a mutable image tag. Retain
those images separately if the backup must survive loss of this Docker host.
This format does not include images, application source or external services.

Restore creates these resources using a fresh prefix:

| Resource | Naming |
|---|---|
| Private bridge network | `TARGET-kvnet` |
| Six containers | `TARGET-kv1` through `TARGET-kv3`, `TARGET-metadata`, `TARGET-metadata2`, `TARGET-metadata3` |
| Six fresh volumes | `TARGET-SERVICE-data` |

Any existing target resource name is refused. Volumes are checked for the
restore's random ownership label before copying. All archives are copied before
any clone starts. Omitting `--start` leaves the complete clone stopped; a failed
restore retains partial resources for inspection. Failed starts attempt to stop
only the new clone IDs. JSON output, including on restore failure, identifies
the target, owner label, containers and volumes.

The clone uses the original node IDs and private service aliases on its new
network. It publishes no host ports and never mounts original volumes. Inspect
it using its returned container IDs, for example:

```powershell
docker exec kvrestore-001-kv1 kvctl --addrs kv1:7000,kv2:7000,kv3:7000 get b-acct-000
docker exec kvrestore-001-metadata python -c "import urllib.request; print(urllib.request.urlopen('http://localhost:8080/api/metadata/ranges').read().decode())"
```

This supports the supplied static three-node KV/three-node metadata recipe,
internal peer aliases and root-user images. Custom commands, external peer
addresses, other mounts or non-root images require an explicit deployment
adapter. Physical splits/migrations and restoring over existing volumes are
not supported. No API changes are required from the metadata teammate.

## Operating the restored fork

The restored cluster is an independent database fork. Its timestamp counter
continues above the captured value; it does not include allocations made on the
source after backup. Never configure source and clone as interchangeable
metadata endpoints or replicas. A production cutover would need a separate
plan to fence the old deployment and move client endpoints; this tool leaves
the source in place.

Prepared intents and unfinished decisions are retained. Existing recovery
replays explicit terminal decisions. Owned PENDING transactions can expire to
an explicit metadata ABORTED decision under the restored lease clock; legacy
unowned PENDING records keep their existing manual-recovery limitation. Backup
verification checks file integrity/layout, not completion of every transaction.

Keep backup files unchanged during verify/restore. Hashes detect corruption,
not a maliciously rewritten manifest. Archives contain database contents and
the manifest contains runtime configuration; use trusted backups and appropriate
access/storage controls. `.local-backups/` is excluded from Git and Docker build
contexts, as are the local test runner, binaries and raw evidence. Nothing
deletes the originals or prunes old backups/clone volumes automatically.

## Validation

`go test ./backup ./cmd/kvbackup` covers capture ordering, full payload retention,
archive/manifest rejection, cancellation, restart failures, fresh-volume
ownership and failure cleanup without a Docker daemon. `go vet ./...` passes.

The ignored runner provides the real-engine gate:

```powershell
python scripts/validation/run_docker_tests.py --check-go --tests backup-restore
```

Run with the existing registered transaction cluster and no competing workload.
The scenario records all ten balances, a fully acknowledged committed record and
a timestamp, creates/verifies a cold backup, then changes a unique sentinel on
the source. It restores into six new volumes on a private network, checks the
exact balances/record and increasing timestamp, requires the old sentinel from
the backup, then commits a new clone-only value. It checks the source remains
unchanged by clone activity. Clone containers are stopped afterward; backups,
clone resources and local evidence remain available for inspection.

The real Docker gate passed on 2026-11-30 (local evidence run
`20261130-154848-ed2649`). All ten balances and the committed record matched;
timestamp continuity, the pre-backup sentinel, a new clone-only commit and
source isolation passed. Source service checks passed and the six clone
containers were stopped after verification. Full Go tests and vet also passed.
This gate does not exercise every prepared-intent/crash window, host-loss recovery,
missing-image import, production cutover or a live/online snapshot.

Docker copy semantics reference:
https://github.com/docker/cli/blob/master/docs/reference/commandline/container_cp.md
