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

The Go journal client and existing leader reporter currently target one metadata endpoint. Add endpoint failover or a redundant internal load balancer before claiming metadata availability when that endpoint dies.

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

Pass cross-range Docker bank tests with active transactions, crash-window tests, partitions and consistent volume restoration. Complete abandoned-coordinator takeover, topology fencing and metadata endpoint failover before claiming those availability cases. Confirm private access, backups and budget.

The user successfully built and started this overlay. The first Docker bank run
reported `correctness: OK`, 15 audits, zero violations and zero request errors
(4 workers, 10 accounts, roughly 21 seconds). Results are in
`results/transactions-bank.json`. Docker engine access remains blocked in the
assistant session; the user runs container commands. A subsequent automated
smoke run passed KV network isolation, a metadata-peer crash and KV/metadata
restart persistence. The metadata-peer crash produced four transient request
errors while audits found zero balance violations. These are bounded smoke
results; exhaustive crash windows, backup restoration, front-endpoint failover
and abandoned-owner takeover remain outstanding. See `transactions-plan.md`
for the detailed results; local runners and raw logs are Git-ignored.
