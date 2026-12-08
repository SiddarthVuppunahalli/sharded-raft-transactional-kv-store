# Current implementation and submission status

This maps the saved project scope checklist to the current checkout. Historical
checkpoints in `transactions-plan.md` describe progress at their stated dates;
later passing results supersede earlier pending gates.

## Four-workstream handoff

All evidence here is from the local deployment unless explicitly stated otherwise.
No multi-machine Azure run has been verified in this checkout.

| Workstream | Verified progress | Next deliverable / completion boundary |
|---|---|---|
| 1. Metadata stall and performance | The sustained stall stopped occurring in the tested 16-worker baselines after five-second attempts were used. All three baseline mixes completed writes without deadline errors. Bank clean/chaos observed 33 audits and zero balance violations; chaos had transient timeouts. Recovery/history-scan optimizations and consistent timeout defaults are implemented. | Treat the original demo blocker as mitigated locally. Verify the final build and repeat baseline/bank checks on Azure. Higher-load stability, including 64 workers with the new configuration, is not established. |
| 2. Visualizer and demo workflow | A four-presenter walkthrough opens with a transfer, follows its request, tests a failure, and verifies historical/current reads. Original feature tabs remain in exploration mode. Shared topology, range colors, observed-event timeline and expandable diagnostics are implemented. Live browser checks verified routing, committed transfer with 2/2 acknowledgments and historical/current reads; the reverse transfer restored original balances. Correlated 2PC animation is implemented with bounded backend events, SSE and pause/step/replay. A separate three-KV, single-metadata browser rehearsal verified actual prepare/finish events across KV1/KV3, commit and abort, 2/2 acknowledgments and a conserved total. | Rebuild KV and UI images using [request animation](request-animation.md), rehearse every scene on Azure and verify the presentation while a VM is down. Individual Raft packet tracing is absent; final source validation is required after instrumentation changes. |
| 3. Azure infrastructure and deployment | Local Compose runs three KV processes plus three replicated metadata processes with independent persistent volumes. | Provision three VMs, preferably one KV and one metadata process on each. Configure private peer addresses, storage and restricted access; deploy identical image versions, register ranges and verify a cross-range transfer. Azure readiness is pending, not inferred from local Compose success. |
| 4. Failure testing and integration validation | Local clean/chaos bank, active leader/follower crash workloads and five crash plus five isolation timing trials completed. Mean first-write recovery was 5.7s after crash and 15.4s after isolation; isolation reached 17.6s. Historical source validation passed 11 scenarios before subsequent changes. | Adapt fault tools to the three machines. Test complete VM loss (KV and metadata together), quorum recovery, replica catch-up, restart persistence and bank invariants; preserve logs/evidence. Revalidate the final build. The maintenance split/movement Docker gate also remains pending. |

Workstreams 2-4 remain open against their Azure acceptance criteria. The next
integration checkpoint is all six database processes communicating across the
three VMs, followed by one successful cross-range transfer. Deployment/remote
test preparation can proceed alongside visualizer work. Request animation is now implemented locally; the deployed-demo checkpoint
remains the priority integration gate.

Current timeout policy: public gRPC client attempts now default to five seconds
through the Go client, kvbench, kvctl, visualizer and evaluation runner. CLI
operations default to ten seconds, readiness/probe writes use ten-second budgets,
and the visualizer retains its 22-second API budget. Explicit overrides and
shorter caller deadlines still apply. The visualizer Compose overlay passes
`KV_ATTEMPT_TIMEOUT` (default `5s`). Existing binaries/containers need rebuilding.
Historical runs below tested explicit settings before these became defaults.
Client regressions for slow writes, caller cancellation and retry identity pass;
selected visualizer adapter tests, CLI builds, targeted Go vet and all 17
evaluation-tool tests pass. Full source/cloud/demo validation on the final
build remains outstanding.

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
| Whole-project visualizer | Four-scene presentation and correlated 2PC playback implemented and locally checked | Shared topology, range highlighting, observed events, transfers and real MVCC reads checked in browser; cloud walkthrough and fault rehearsal remain pending |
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

## Team handoff: local readiness and cloud demo

The user rebuilt the visualizer and confirmed that the local verification flow
works after the timeout changes. The earlier sustained 16-worker stall stopped
occurring in the tested baseline/bank/failover configurations with five-second
attempts. This is measured progress, not proof of stability at arbitrary load.
Bank clean/chaos runs observed 33 total audits with zero balance violations;
the subsequent failover run saved all five crash and five isolation trials.
Isolation first-write recovery reached 17.6 seconds, so allow recovery time in
the walkthrough and show pending/unknown outcomes honestly.

The next integration target is a multi-machine Azure demo using student credits.
Deployment work should place replicas on separate machines with private peer
addresses, independent persistent data, and restricted access; this has not yet
been deployed or validated here. Visualizer work should rehearse real routing,
transfers, leader failure/recovery and persisted balances against that deployment.
Final source recovery checks and the maintenance split/movement Docker gate are
still required. Maintenance changes pause clients and migrate latest values into
a new deployment; do not describe them as online reconfiguration.

Raw runs under `results/` remain local/ignored. The dated observations in this
document summarize them for teammates; final report generation still requires
the raw matching-build evidence directories.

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

Run `results/20261207-103206` used five-second RPC attempts inside ten-second
operation deadlines and sustained all three 16-worker baseline mixes for 60s.
Read95/mixed50/write95 completed 1395/604/330 operations, including 77/292/316
writes, with 1/2/5 Aborted responses and no DeadlineExceeded errors. Maximum
completion gaps were 306/556/2258 ms. All three JSON files pass evidence
validation. This supports premature cancellation/retry amplification as a major
contributor to the earlier stall; it does not establish unlimited-load stability
or transaction correctness. The five-second setting is an explicit benchmark
configuration, not a changed default for all clients. Conflict aborts are an
available server path, but these aggregate results do not identify each abort's
specific reason. Next gates: bank correctness and failover at the same timeout,
then source recovery validation and the cloud/demo rehearsal.

Run `results/20261207-104203` passed the bank-clean, bank-chaos and two active
KV crash workload evidence checks with five-second benchmark attempts. Bank
audits observed 23/10 checks with zero balance violations; clean/chaos request
errors were 0/24. Leader/follower crash workloads completed 279/300 writes.
The repeated failover series is INCOMPLETE: three CSV rows were saved, then
execution exited during trial 2 isolation. Cleanup logged healing all three
nodes; no final report was produced. The original probe discarded stderr, so
its exact failure is unavailable. Inspection found that kvctl retained a
one-second attempt default AND a hard-coded one-second write deadline, separate
from kvbench's setting. The evaluation probe now explicitly uses the configured
attempt limit with a ten-second verification-write budget, keeps per-trial
stdout/stderr, and captures diagnostics on failure. The overall probe remains
bounded at 30 seconds. Fresh repeated-failover validation is pending; the four
completed workload results are retained as partial evidence.

Run `results/20261207-105535` completed both active crash workloads and all ten
repeated failover trials (five crash, five isolation). All CSV trial identities,
ten per-trial JSON files, and both workload evidence checks were verified. Mean
fault-to-new-leader / fault-to-first-write times were 4298/5700 ms for crashes
and 6643/15403 ms for isolation. Isolation first-write times ranged 9033-17614 ms;
these are recovery/latency limits, not subsecond availability. Several probe logs
show a timed-out verification attempt before a later successful write. Workload
leader/follower-crash writes completed 259/294 times with 8/1 request errors.

The script exited only during Markdown summary generation because its arrow
character could not be printed through Windows cp1252 stdout. Reporting now uses
an idempotent UTF-8 file writer (`eval/failover_summary.py`) with ASCII headers;
the saved summary and HTML report were regenerated without running faults again.
All 17 evaluation-tool tests pass, including cp1252 subprocess coverage. Cleanup
logged healing all three nodes. This completes the selected failover scenario,
not the full performance/migration/source-validation suite or cloud rehearsal.
