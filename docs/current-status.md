# Current implementation and submission status

This maps the saved project scope checklist to the current checkout. Historical
checkpoints in `transactions-plan.md` describe progress at their stated dates;
later passing results supersede earlier pending gates.

| Scope item | Implementation | Evidence / remaining work |
|---|---|---|
| Independent range Raft groups | Implemented | `multiraft/`, storage and quorum tests |
| Pebble log/state persistence and restart | Implemented | KV restart and cold restore Docker gates passed historically |
| Replicated metadata, routing and timestamps | Implemented locally | Three metadata replicas; endpoint failure and restart gates passed historically; separate teammate deployment integration remains unverified |
| Physical range splits and replica movement | Maintenance implementation; Docker gate pending | Latest values move into a fresh deployment with new boundaries/placements; old history remains on source. No online or same-epoch migration |
| MVCC and cross-range durable 2PC | Implemented | Snapshot, conflict, retries, participant persistence and decision recovery tests |
| Coordinator crash recovery | Implemented | Four instrumented SIGKILL boundaries passed historically; not exhaustive interleavings |
| APIs, Compose, crash/partition/delay tooling | Implemented | Transaction overlay is required; base deployment has no public transaction handler |
| Throughput, latency, failover and correctness evaluation | Tooling available; final measurements pending | Runner now selects the transaction overlay and rejects incomplete evidence; rerun on the final build and write conclusions |
| Whole-project visualizer | Implemented; uncommitted | Adapter/JS checks exist; actual Docker startup, browser rehearsal and final integrated validation remain pending |
| Reproducible recovery validation | Historical packaged runner passed; updated metadata pending | All 11 source scenarios passed in run `20261206-225933-ebc3d7`; December 7 metadata performance changes require fresh validation |

## Submission gates

1. Run the maintenance split/movement gate. Scope is an operator-initiated
   migration into a new epoch, with clients paused and source history retained.
2. Full Go tests/vet and metadata tests passed in the user-terminal source run.
   Complete a race-detector pass separately; code edits require fresh validation.
3. Packaged Docker source validation passed. Run the final performance evaluation. Keep
   nonzero audits/activity and reject `SKIPPED`/`UNKNOWN` as completed evidence.
4. Rehearse the visualizer against the final build and record the selected scenes.
5. Commit reviewed changes in logical groups. Assemble
   the report with `eval/final_report.py` from complete, matching-code evidence.

## Boundaries

- Snapshot isolation is the target; serializable cross-range isolation is absent.
- Abandoned owned transactions recover through explicit abort, not owner transfer
  to a new coordinator that commits an unknown payload.
- Legacy PENDING migration, MVCC/journal garbage collection and online migration
  are absent. Retained history grows and pins range topology.
- All Compose replicas share one host. Container failure tests do not prove
  host/zone fault tolerance. The published HTTP metadata entry point is singular.
- Cold restore makes an isolated clone; it does not automatically cut over clients.
- Bank completed attempts include aborts and no-ops. Completion gaps are distinct
  from measured election time.

See [evaluation instructions](evaluation.md) and the historical
[evidence extract](validation-evidence.json).

The maintenance implementation and epoch/cutover boundary are described in
[maintenance migration](maintenance-migration.md).

## Current local checks

The new maintenance, committed-log replay, disjoint-placement coordinator and
client-routing tests pass. Broader public/participant/embedded transaction/client
regressions pass, as do the MVCC, multi-Raft, backup, visualizer and metadata-client
packages that do not require denied sockets. Python validation/evaluation tests,
visualizer JavaScript checks and Go vet pass. The full Go suite does not pass in
the assistant environment: existing HTTP/network-cluster tests hit denied socket
connections or timeout. The race detector cannot start with CGO disabled. Bash
execution is also blocked here by MSYS permissions. Real Docker gates, Bash execution
and browser rehearsal remain outstanding; no final report or submission-ready pass
is claimed from local checks alone.

The subsequent user-terminal source run passed full Go tests/vet, all 23 metadata
tests and all 11 packaged Docker scenarios. December 7 metadata performance changes
now differ from that validated build and require a fresh source run. See
[source validation](source-validation.md) for the historical audited results and
availability limits. This supersedes the earlier environment-limited Go run as
source validation evidence; the remaining performance/migration/browser/race gates
are unchanged.

## December 7 baseline stall

Run `results/20261207-084538` saved valid JSON but stalled with 16 KV workers:
539/5/0 successful operations across read95/mixed50/write95, with timeouts and no
intentional injected fault. The later read-only diagnostic snapshot shows all six
containers running, no OOM/restarts, metadata commit/applied/log index 36379 on
all replicas, 3377 retained transaction records (4 pending), and metadata2 at
88.11% CPU. Basic metadata reads responded at capture time. This is consistent
with a transient request-path bottleneck, not proof of a particular root cause.

Two bounded-work fixes are implemented: a derived partial SQLite index keeps
recovery and lease scans off completed history; read barriers check the committed
tip's term rather than scanning prior entries. Decisions and retained history are
preserved. Regression tests exercise existing-database index creation, recovery
membership, acknowledgments, lease expiry and current-term/quorum fencing. Live
load validation remains pending. Evaluation captures diagnostics automatically
if a transaction benchmark fails evidence validation.

Follow-up run `results/20261207-091809` still stalls at high concurrency:
scaling c1/c4 completed 178/395 operations with zero errors, while c16/c64
completed 4/5 reads and zero writes with 48/192 errors. Fault workloads were
already stalled before their scheduled failures. This confirms the earlier
performance changes have not resolved the load-sensitive failure. The client
still bounds each attempt at one second inside a ten-second operation budget;
cancellation/retry amplification is a hypothesis requiring a controlled test.
`kvbench --attempt-timeout` and evaluation `KV_ATTEMPT_TIMEOUT` now allow that
comparison without changing service code; the default remains one second and
the configured value is logged/recorded in evaluation provenance. Evidence
validation now rejects mixed/write-heavy baselines and scaling runs with no
completed writes, even when a handful of reads succeeded. Live Docker logs
cannot be fetched from the assistant environment (Docker pipe access denied).
