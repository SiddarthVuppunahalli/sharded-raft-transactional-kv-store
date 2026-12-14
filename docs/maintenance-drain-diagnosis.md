# Maintenance drain failure analysis

## Root cause

Four persisted legacy transactions blocked the source drain. Their original
metadata Raft Begin entries omitted `ownerToken` and `leaseExpiresAtTick`.
Recovery was enabled on every KV node and the deployed metadata code matched the
checkout, but logical lease expiry intentionally applies only to owned records.
Restarting replicas therefore did not resolve these legacy PENDING records.
The precise workload that created them was not established.

The drain gate correctly selected PENDING transactions or terminal decisions
with missing participant acknowledgments. It was not weakened. Quiesced recovery
stopped every supported coordinator, quorum-read the selected records and used
the ordinary replicated Decide API to record aborts. After restart, participant
recovery durably aborted all involved ranges and supplied every acknowledgment.
The outstanding list became empty; no records or volumes were deleted.

## Export and workload fixes

Pebble's read-only open still acquires a writable directory lock. Export failed
on a read-only Docker mount with `LOCK: read-only file system`. The exporter now
copies one stopped range replica to private scratch storage and opens the copy
read-only, retaining read-only source mounts. Regression coverage verifies export
with an unavailable/read-only source lock and unchanged source-file hashes.

The generated tools service also lacked `KV_ADDRS`, causing kvbench to use
loopback addresses inside its own container. The bank gate rejected the empty
UNKNOWN result. Generated tools now receive all destination peer addresses.
Regression coverage checks both three-node and custom four-node configurations.

The current layout places every shard on nodes 1,2,3. An explicit source Compose
option permits migration from a retained deployment with a different node count,
preserving its latest values and independently checking every source volume.

## Observed result

The three-node migration passed import/readback of 961 values, all physical
placements, a guarded cross-range transfer, reads with KV3 hard-killed and reads
after all three KV processes restarted. Banking recorded 24 audits, zero
violations and zero request errors. A subsequent guarded transaction restored
the benchmark accounts and verification confirmed every original source value.
Frontend checks showed three reachable nodes, three ranges and preserved demo
balances. All original, previous and failed-target volumes remained retained.

[Structured evidence](maintenance-validation.json) includes run identity,
source-report checksums and coverage limits. [Migration commands](maintenance-migration.md)
describe the supported operational workflow. The results apply to local Docker
process failures, not online migration, exhaustive interleavings or host loss.
