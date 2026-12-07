# Public coordinator crash-window validation

This gate exercises the real public `KV.Txn` handler and range-Raft participants
at four instrumented boundaries. It complements the existing owner-process probe,
which begins/prepares transactions directly without killing a public coordinator.

## Isolation and commands

Run from the repository root with the existing registered six-container
transaction deployment and no competing workloads:

```powershell
python scripts/validation/run_docker_tests.py --check-go --tests coordinator-crash-windows
```

The runner and probes are checked in under `scripts/validation/`; raw run evidence remains Git-ignored. The runner builds Linux binaries
for the source image's amd64/arm64 architecture. A fresh cold backup briefly stops
and resumes the source. Restore creates six new volumes and an isolated network
without host ports. Only positively identified, stopped clone containers receive
the instrumented binaries. Source volumes are never mounted by the clone and no
source container is hard-killed. Recovery and topology fencing must be enabled in
the source recipe, as in the supplied transaction overlay.

All fault controls and raw inspection endpoints require `-tags txncrashtest`.
Ordinary builds compile the hooks to no-ops, never read the control file and
expose no inspection endpoint. Do not use tagged binaries for normal deployment.
No protobuf, metadata contract or database format changes are required.

Local barrier tests can run without Docker:

```powershell
go test -tags txncrashtest ./server -run TestPublicCoordinatorCrashBarriers -count=1 -timeout=90s
```

These tests use public in-memory gRPC with actual Raft/Pebble participants and a
metadata HTTP fixture. They validate instrumentation ordering and explicit
decision recovery; they are not evidence of a real process hard kill.

## Evidence required at each boundary

Each case seeds two unique keys with balances 100/100. A single public request,
with stable ID, pre-write GETs and comparisons against 100/100, attempts 90/110.
The client targets the chosen coordinator directly and does not retry elsewhere.

| Boundary | Required state before SIGKILL | Required terminal outcome |
|---|---|---|
| After first prepare | PENDING; first range has a durable intent, second still has 100 | Metadata lease expiry records ABORTED; both ranges acknowledge; values stay 100/100 |
| After all prepares | PENDING; both ranges have durable intents | Explicit expiry ABORTED; both acknowledge; values stay 100/100 |
| After durable decision | COMMITTED; both ranges still have intents; no acknowledgments | Both ranges commit 90/110 with the original commit timestamp |
| After first commit delivery | COMMITTED; first range has 90, second still has an intent; no acknowledgments | Both ranges commit 90/110 with the original commit timestamp |

For the first-prepare case, the test build gates other prepares before sending
them. Other cases retain concurrent preparation. A marker is published after the
relevant successful durable operation. A test-only HTTP endpoint performs an
ordered raw participant snapshot without resolving intents, so inspection itself
cannot finish the transaction. Public reads resolve decisions and cannot prove
the physical pre-kill window.

Arming the control file on all clone KV nodes suppresses background delivery only
for the selected ID. Other transaction work remains active. The runner confirms
the physical state and that the RPC is still outstanding, sends SIGKILL and checks
exit code 137. A transport error or timeout alone never counts as a passed gate.

For the partial-delivery case, a public snapshot through a survivor must return 90/110
while the coordinator remains down and background delivery remains suppressed.
This exercises read-driven resolution. For the durable-decision case, the runner
removes controls without reading first, requiring background delivery to finish
both prepared ranges. Removing survivor controls permits automatic delivery and
acknowledgment. Pending cases must reach an explicit metadata
expiry abort; local timeout is never interpreted as abort. Both acknowledgments
are required before restarting the killed coordinator.

Each case checks immutable journal fields, decision timestamps, repeated identical
public retries, rejection of changed payloads under the same ID, original GET
snapshots on committed retries, no remaining prepared intents, retry through the
restarted coordinator and successful new writes/readbacks on both keys. Original
bank balances in the source and clone must remain unchanged.

## Results and limitations

Raw evidence, markers, pre-kill participant state, killed-container state,
terminal records and clone resource IDs are captured under `.local-tests/runs/`.
The clone is stopped in cleanup, including on failure; backup and clone resources
are retained for inspection. Cleanup does not delete volumes. Abrupt runner
termination or Docker failure can interrupt cleanup; use the saved resource IDs
to inspect the clone before resuming a run.

Real Docker validation passed on 2026-11-30 in local run
`20261130-173958-0b0c30`, including full Go tests/vet and tagged barrier tests/vet.
All four SIGKILL windows reached their expected terminal outcomes with both
acknowledgments. Same-ID retries, changed-payload rejection, intent cleanup,
coordinator restart and new writes passed. Source/unrelated clone balances were
preserved and clone containers were stopped. The gate covers these four
boundaries for an owned, topology-bound, two-range public transaction.
It does not establish every instruction-level interleaving, behavior under
simultaneous quorum loss, production cutover, online migration or a race-detector
pass. Existing ordinary-build correctness and recovery tests remain required.
