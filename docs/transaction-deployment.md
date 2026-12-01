# Deployment recommendation

## Now: local Docker Compose

No cloud account or budget has been chosen. Complete correctness gates locally before provisioning paid infrastructure.

The opt-in overlay builds metadata from the current checkout, starts three independent metadata replicas, and mounts a separate named volume for every metadata and KV replica:

Only `kv1` and `metadata` build the two shared image tags. Other replicas reuse
those local images, avoiding concurrent exports to the same image name.

```sh
docker compose -f docker-compose.yml -f deploy/docker-compose.transactions.yml config --quiet
docker compose -f docker-compose.yml -f deploy/docker-compose.transactions.yml up -d --build
```

Use this instead of `deploy/router.sh up`; do not combine both overlays. After KV leader election, register the default two-range map:

```sh
docker compose -f docker-compose.yml -f deploy/docker-compose.transactions.yml exec metadata python -m backend.cmd.ranges register --node-url http://kv1:8080 --range-ids 1,2 --metadata-url http://metadata:8080
```

Custom splits need matching range IDs. Named volumes survive container replacement, not host/disk loss. `down -v` intentionally deletes them.

Metadata transaction logic runs in the metadata image. Coordinators, participant RPCs and periodic terminal-decision recovery now run inside each Go kvnode when `KV_TRANSACTIONS=true`. The overlay enables this flag and uses separate `*-txn-data` volumes for all six replicas. Older volumes are retained; no data is migrated. Transaction mode refuses legacy unversioned KV records. Keep the mode enabled when reopening transaction volumes, and restore metadata/KV volumes consistently.

The API contract for the teammate's hosted service is in `metadata-handoff.md`. `KV_METADATA_URL` includes `/be` for that deployment, whereas Compose uses the private metadata service URL. `KV_PEERS` must contain participant gRPC addresses reachable by the nodes; the public HTTPS metadata URL does not proxy those RPCs.

After registration, run a bank smoke test:

```sh
docker compose -f docker-compose.yml -f deploy/docker-compose.transactions.yml run --rm tools kvbench --workload bank --duration 20s --concurrency 4 --accounts 10 --op-timeout 10s --out /results/transactions-bank.json
```

Inspect `results/transactions-bank.json`: require `correctness: "OK"`, nonzero audits, and actual transfer activity. SKIPPED/UNKNOWN and an idle workload are incomplete, even if the CLI exits zero. Use a new logical transaction ID for each audit, preserving IDs only for retries of the same operation; the Go client handles ID-less templates accordingly.

KV nodes now share metadata endpoint failover across timestamp allocation,
range lookups, journal/recovery operations and leadership reports. Keep
`KV_METADATA_URL` / `--metadata-url` as the preferred base URL and optionally add
comma-separated replicas using `KV_METADATA_URLS` / `--metadata-urls`. The list
can also be used without a preferred URL. All URLs must serve the same metadata
Raft cluster and preserve its quorum-read and immutable-decision guarantees.
Each base can include a reverse-proxy path such as `/be`.

The overlay also enables `KV_TXN_RECOVERY=true` / `--transaction-recovery` for
new owned transactions. Upgrade/rebuild all metadata replicas to support
`transaction-recovery.md` before enabling this flag against another deployment.
Metadata journals lease-expiry aborts through Raft; the Go worker delivers and
acknowledges them. Legacy PENDING records are not migrated or auto-aborted.
The flag defaults to false outside the overlay for baseline API compatibility.

The overlay also enables `KV_TXN_TOPOLOGY_FENCING=true` /
`--txn-topology-fencing`; upgrade metadata first when enabling it elsewhere.
Transactions bind range boundaries/voter IDs, and metadata history pins reject
incompatible structural edits. The current KV server still has fixed ranges;
physical splits/moves must remain disabled. This is a static safety fence, not
an online migration implementation. See `transaction-topology.md`.

The rebuilt overlay passed its read-only topology audit and the bound owner
recovery, front metadata failure and restart persistence scenarios. Both ranges
reported matching physical/metadata descriptors and retained-history pins. The
bank workload recorded 38 audits, zero violations and zero request errors.

The overlay supplies all three metadata URLs. The client remembers a successful
endpoint and tries each replica once on transport failures or HTTP 502/503/504,
with a two-second attempt limit and a share of the caller's remaining deadline.
Other HTTP errors and invalid successful responses are returned to the caller.
Journal retries retain the same ID/payload; lost timestamp replies may leave
unused counter values. No outage implies an aborted transaction.

Rebuild/recreate the KV and metadata containers to activate these changes. The
metadata Raft implementation collects a fresh majority without waiting for a
blocked minority. In-memory API tests cover endpoint loss and uncertain decisions;
the user-run Docker front-endpoint crash case also passed: 69 newly begun,
fully acknowledged commits were observed before healing, and the concurrent
bank run reported 62 audits, zero violations and zero request errors. These
commits include read-only transactions. KV/metadata restart persistence also
passed after the fault. The host HTTP
router at port 18080 still goes down with its container; KV-side failover keeps
gRPC transactions and participant recovery independent of that one endpoint.

## Backup and restore

`go run ./cmd/kvbackup create --out .local-backups/snapshot-001` briefly stops
all six containers, captures all six volumes and attempts to restart the source.
`verify` checks its manifest/archives; `restore --dir ... --target NEW_NAME --start`
creates a fresh isolated clone without published host ports. It never overwrites
existing volumes. Retain the exact source Docker image IDs separately for recovery
on another engine. See `transaction-backup.md` for complete commands, supported
configuration, failure handling and the passing real-Docker restore gate.

## Cloud progression

| Stage | Placement | Failure boundary |
|---|---|---|
| Development/demo | Local Compose with per-replica volumes | Process/container faults; one host remains a failure domain. |
| Optional hosted demo | One EC2 VM, Compose, retained EBS-backed data | Remote access, same single-host limitation. |
| Distributed host demonstration | Three EC2 VMs, independent volumes, stable private peers, spread replicas across hosts | Host loss with surviving quorum. Cross-zone placement adds zone-failure testing and network cost/latency. |
| Later managed orchestration | EKS StatefulSets, per-replica PVCs, stable discovery, placement constraints | Stateful identities with storage-aware scheduling and quorum-safe rollouts. |

Recommendation: EC2 before EKS for this course project if hosting is needed. It reduces orchestration work while validating the database. Choose VM sizes only after measuring the completed workload and agreeing a spending limit. Keep Raft, metadata and participant endpoints private. Expose only an authenticated API through TLS. Run privileged fault scripts only in an isolated experiment environment.

A generic ECS service is not a drop-in home for a Raft replica. AWS documents that task-managed EBS volumes attached to service tasks are deleted at task termination and that this mechanism cannot attach an existing EBS volume. EKS requires pods and EBS persistent volumes in the same availability zone.

Sources:
- https://docs.aws.amazon.com/AmazonECS/latest/developerguide/ebs-volumes.html
- https://docs.aws.amazon.com/eks/latest/best-practices/data-plane.html

## Before deployment

Extend the passing cross-range bank, crash, partition and restart smoke cases
with exhaustive crash windows. The cold backup restoration gate passed. Keep
physical online splits/moves disabled until a migration protocol is implemented.
Owned abandonment recovery passed its Docker owner-process-loss gate for
0/1/2 prepared ranges, explicit aborts/acks, late-operation fencing and new
cross-range writes. Confirm private access,
backups and budget.

The user successfully built and started this overlay. The first Docker bank run
reported `correctness: OK`, 15 audits, zero violations and zero request errors
(4 workers, 10 accounts, roughly 21 seconds). Results are in
`results/transactions-bank.json`. Docker engine access remains blocked in the
assistant session; the user runs container commands. A subsequent automated
smoke run passed KV network isolation, a metadata-peer crash and KV/metadata
restart persistence. The metadata-peer crash produced four transient request
errors while audits found zero balance violations. These are bounded smoke
results. A later run passed front-endpoint failover and both restart persistence
checks after fixing metadata Raft's wait for a dead minority. Exhaustive crash
windows and race checks remain outstanding. Cold backup restoration passed its
separate Docker gate. Static topology
fencing passed its separate regression/audit gate; physical migration is not implemented.
See `transactions-plan.md`
for the detailed results; local runners and raw logs are Git-ignored.
