# Siddarth: distributed transactions

Base: `aeee2b2`. Target branch: `siddarth/distributed-transactions`.

## Invariants

- Snapshot isolation, not serializability. Writes conflict with versions newer than their start timestamp.
- Prepare is a durable range-Raft operation. A YES vote means intents survive participant restart.
- Persist the participant set before sending any prepare. Persist exactly one terminal decision in metadata Raft before sending commit or abort.
- Recovery must never infer abort from a timeout or a missing decision. An explicit metadata abort fences a late coordinator commit.
- Timestamp allocation and terminal decisions share the metadata log. Commit timestamps are allocated when the commit decision is applied, not before prepare, preventing delayed commits from entering an already-issued snapshot.
- Snapshot reads resolve older prepared intents through the decision service. Unknown outcomes block/retry rather than expose partial cross-range commits.
- Single-key writes must use the same conflict and timestamp rules as transactions before snapshot isolation can be claimed.

## Small implementation steps

1. [x] Replicated transaction journal: begin, immutable decision, query, outstanding delivery list, acknowledgments; restart, fencing and real metadata leader-failure tests.
2. [x] Deterministic MVCC state machine: versions, tombstones, intents, first-committer-wins validation, idempotent terminal transitions; deterministic tests.
3. [x] Pebble atomic batches and internal Raft participant integration; snapshot read barriers; tests with restart.
   - Durable participant dispatch, checkpoint restart floors and deterministic rejection results are implemented. Ordered snapshot commands capture MVCC values/blocking intents at apply. Embedded Node participant methods, public participant RPCs and a metadata decision resolver are tested.
4. [x] Coordinator: timestamp and routing clients, prepare fan-out, durable decisions, stable retry IDs and terminal recovery; register gRPC APIs.
   - Opt-in runtime, typed metadata clients, public Txn/participant RPCs, per-range leader hints and periodic terminal delivery are implemented. Owned PENDING expiry-abort recovery, static topology fencing and four instrumented public-coordinator crash windows passed their Docker gates. Physical migration remains unsupported. Ownership transfer to commit is not implemented.
5. [x] Route single-key writes through transaction semantics; resolve intents on snapshot reads.
   - HTTP and gRPC paths use MVCC in transaction mode; read-only participants and partial cross-range commit resolution are tested. Legacy volume migration is not implemented; transaction mode rejects unversioned records.
6. [x] Docker services and persistent volumes; three metadata replicas; observed startup/readiness and restart recovery.
   - Six-container deployment, metadata endpoint failover, owned abandonment recovery and KV/metadata persistence checks passed.
7. [x] Bounded cross-range bank/conflict, four instrumented coordinator crash windows, observed KV/metadata failures, partition, restart and backup/restore gates. Exhaustive interleavings and race-detector validation remain separate gaps.
8. [ ] Reproducible demo instructions and final evaluation/report. Local Compose/cloud deployment recommendations are documented; hosted deployment is conditional on the demo requirements.

## Validation gates

Run metadata unit and real multi-replica tests. Run Go state-machine tests, then `go test -race ./...`. Run Docker bank and chaos suites only after transactions are registered. A skipped bank test is incomplete, not a pass. Existing bank keys alternate `b-` and `x-`, crossing the default split at `m`.

## Checkpoint

Public APIs and versioned single-key operations are implemented against the chosen metadata contract (`metadata-handoff.md`). Local and user-run Docker checks now cover terminal recovery, owned-PENDING expiry aborts, metadata endpoint failover, static topology bindings and restart persistence. Metadata quorum decisions fence abandoned owners; local timeouts never imply abort. The topology audit is read-only, and physical online splits/moves remain unsupported. Cold backup restoration passed its separate Docker gate. Four instrumented public-coordinator crash windows passed their isolated Docker gate. Live teammate integration, exhaustive crash interleavings and race checks remain open. Detailed historical checkpoints and their validation boundaries follow below.

Subsequent user-run Docker validation passed the baseline, observed leader crash,
KV network isolation, metadata-peer crash and KV/metadata restart cases described
below. These runs validate the local prototype deployment, not the teammate's
live endpoint or every decision window.

## Environment

The branch is `siddarth/distributed-transactions`. Git metadata and the Docker engine pipe remain inaccessible to the assistant; commits and Docker validation use the user's terminal. Session policy disables elevated sandbox approval. The user's dependency downloads made cached Go dependencies available to the assistant, so offline Go checks now run. HTTP/socket tests remain restricted in the assistant session; the user's successful metadata run supersedes the earlier sandbox-only failures.

The initial five logical commits were created by the user. Further integration changes require their own commit after validation. Temporary commit helpers have been removed from the current tree and ignored; use direct Git commands for future checkpoints. New tests cover participant prepare/commit restarts, conflict rejection without stopping Raft, abort fencing, range validation and three-replica durable replication. Docker bank/chaos validation is still outstanding.

Validation of the new Raft integration: `go test ./transactions ./multiraft -timeout=90s` passed in the assistant session, including existing crash recovery and all new participant tests. `git diff --check` passed. The server tests compiled but failed to elect leaders under socket restrictions; the broader network-dependent run was stopped. `go test -race ./transactions ./multiraft` could not start because CGO is disabled. Run the full Go suite from the user's terminal before committing this integration; race and Docker gates remain outstanding.

Snapshot-read checkpoint (after `942f5b2`): `go test ./transactions ./multiraft -timeout=90s` and `go test ./server -run TestEmbedded -count=1 -timeout=60s` passed in the assistant session. Coverage includes reads captured before later applies, metadata outages/pending outcomes, decision mismatch rejection, commits before/after the snapshot, abort resolution, cancellation preserving intents, and embedded Node reads after restart. Request correlation now uses a process nonce so old replayed reads cannot match new requests. Run the full Go suite locally before committing this checkpoint; public transaction APIs, ordinary-write semantics, race checks and Docker fault validation remain open.

## Public API checkpoint after `e250080`

The implementation now targets the selected metadata contract in
`metadata-handoff.md`. Timestamp/routing/journal clients preserve reverse-proxy
base paths and reject malformed records. Stable transaction IDs survive RPC
retries, while ID-less audit templates start new transactions per call. Public
participant RPCs validate metadata before preparing/finalizing; the coordinator
fans out prepares and periodically recovers terminal delivery. Public one-shot
GET results are fetched at the original snapshot after completing 2PC, allowing
identical retries to resume their own PENDING prepares without deadlocking.
HTTP/gRPC single-key writes use the same MVCC rules when transaction mode is on.

Validation in the assistant session:

- `go test ./transactions ./multiraft -count=1 -timeout=90s`: passed.
- `go test ./server ./client -run 'TestPublic|TestParticipantRPC|TestTransactionMode|TestTxnClient|TestEmbedded' -count=1 -timeout=90s`: passed using in-memory gRPC, real range Raft/Pebble and a metadata HTTP fixture.
- `go vet ./...`, `git diff --check`, updated Compose configuration and checkpoint script syntax: passed.
- Cross-range transfers, lost decision responses, incomplete acknowledgments and recovery, immutable retry payloads, read-only transactions, pending-request resumption, interrupted phase-two delivery with read resolution, versioned single-key/HTTP writes, tombstones, snapshot retention, and legacy-data preservation are covered.

No live metadata writes or Docker cluster run was performed. The user subsequently
reported passing full local tests and committed the public checkpoint as
`f2df246`, `b97c08a`, and `2540747`. Race testing needs a CGO toolchain.
Docker bank/crash/partition/restore validation, endpoint failover, abandoned owner
takeover, and split/move fencing remain outstanding. Run `go test ./... -timeout=120s`
and `go vet ./...` for future code checkpoints, then stage reviewed files and
commit directly. Commit-helper scripts are not project deliverables.

## Docker baseline

The user built and started the three KV / three metadata transaction cluster.
All metadata containers reported healthy, and both default ranges were registered
with three replicas. `results/transactions-bank.json` records the first real
Docker bank run: 4 workers, 10 accounts, 21.4 seconds, 37 completed transfer
attempts, 0 request errors, 15 audits, 0 violations, 15 aborted transfers, and
`correctness: OK`. Transfer-attempt p50/p99 latency was 2129/4264 ms. Aborted
attempts are included in the completed count; these are not 37 confirmed commits.
The baseline validates the audited balance invariant under this workload, not
crash/partition availability or performance targets.

The next Docker run hard-killed the current range-1 leader `kv3`, held it down
for roughly ten seconds, then restarted it with its existing volume. The user
reported new leaders `{1:1, 2:2}`. `results/transactions-bank-leader-crash.json`
records 4 workers over 63.1 seconds: 78 completed attempts (including 32 aborts),
zero request errors, 31 audits, zero violations, `correctness: OK`, and
transfer-attempt p50/p99 latency of 2999/6250 ms. This validates the observed
crash/restart workload; it does not cover every coordinator decision window.
The reported 3290 ms completion gap is not a direct measurement of election time.
The user then stopped all workloads, captured all ten account values, restarted
`kv1`, `kv2` and `kv3` with their existing volumes, and compared every value.
All ten matched: 105, 107, 116, 82, 108, 80, 76, 124, 111 and 91 (total 1000).
This validates the observed KV-node restart persistence case; metadata remained
running. The user subsequently allocated timestamp 534, restarted all three
metadata replicas with their existing volumes, and allocated timestamp 535.
This validates the observed counter restart case. The user then verified an
existing COMMITTED record (`d621a39d1f3a8d27fdae11349ed02c7d`, start 1, commit 2,
participants/acknowledgments [1,2]) was identical after another restart of all
three metadata replicas. Partitions, endpoint failure and restoration
from backups remain untested. Abandoned-PENDING takeover is still incomplete.

## Automated Docker smoke suite

The local-only runner v3 completed all four scenarios successfully on November
30. The run summary and raw outputs remain ignored under `.local-tests/`.
Unlike the first two runner attempts (which never injected a fault), this run
recorded successful fault application and restoration within the live workloads.

| Scenario | Observed result |
|---|---|
| KV network isolation | `kv1` disconnected from the Compose network for roughly 11 seconds; 46 audits, 0 violations, 105 completed attempts including 45 aborts, 0 request errors; balances totaled 1000 after healing. |
| Metadata-peer crash | `metadata2` killed and restarted with its volume; 34 audits, 0 violations, 79 completed attempts including 35 aborts. Four request errors occurred (3 Unavailable, 1 DeadlineExceeded); audited correctness held and service recovered. The configured front metadata endpoint stayed up. |
| All KV nodes restarted | All ten before/after balances matched; total remained 1000. |
| All metadata replicas restarted | The selected committed record, hash, participant set and acknowledgments matched exactly; timestamp increased from 2446 to 2459; balances were preserved. |

PASS means the smoke suite's audited correctness/recovery checks passed. It does
not imply uninterrupted request availability, precise election-time measurement,
full crash-window coverage, restoration from a backup, or automatic takeover of
abandoned PENDING transactions. No scripts or raw run results are tracked by Git.

## Metadata endpoint failover checkpoint

`KV_METADATA_URLS` / `--metadata-urls` now supplies replicas of the same metadata
cluster, retaining the existing preferred URL option. A shared client remembers
the last successful endpoint for timestamp/range lookups, journal operations,
participant decision checks, terminal recovery and leadership reporting. Each
call tries each endpoint once on transport errors or HTTP 502/503/504, bounded
by attempt limits and the caller's remaining deadline. Other HTTP errors and
invalid successful responses fail closed. Identical journal IDs/payloads survive
replay; lost timestamp allocations may leave harmless gaps. PENDING recovery
semantics are unchanged.

Validation in the assistant session:

- `go test ./transactions ./multiraft -count=1 -timeout=90s`: passed.
- `go test ./server ./client -run 'TestPublic|TestParticipantRPC|TestTransactionMode|TestTxnClient|TestEmbedded|TestMetadata' -count=1 -timeout=90s`: passed.
- `go vet ./...`, Compose configuration, `git diff --check`, and twelve local
  runner regression checks: passed.
- Coverage includes a silent primary with a short deadline, cancellation,
  endpoint rotation/concurrent use, lost Begin/Decide/Ack replies, timestamp
  gaps, malformed/application errors, cross-range commits and MVCC reads while
  the front endpoint is down, and leadership reporting/version conflicts.

The overlay configures all three metadata replicas. The ignored runner adds
`metadata-front-crash`: kill the front service, allocate a timestamp through a
survivor, and require newly begun transactions above that barrier to be committed
and fully acknowledged before healing, alongside bank invariant checks. Full Go
tests/vet and rebuilding can be requested in the same invocation. This Docker
case passed after the metadata quorum fix described below; scripts/results remain
ignored. The port-18080 HTTP router
itself still needs a redundant entry point for host-side HTTP availability.
Abandoned-PENDING takeover, topology fencing, backup restoration and race checks
remain separate unfinished gates. Git writes and Docker engine access are still
denied to the assistant; create the logical commit after user-terminal validation.

The first user-terminal failover attempt passed full `go test ./...` and vet and
rebuilt the cluster. It killed the front metadata container, then stopped on the
first survivor timestamp probe's HTTP 504 roughly seven seconds later. Cleanup
restarted the front service. The bank run was interrupted before producing a
final report; the two persistence cases did not run. This is not a failover pass
or an observed balance violation. Local runner v5 now retries transient probe
failures through both survivors within an 18-second budget, retains the demand
for new fully acknowledged commits before healing, and lets the workload settle
after restoration even on a probe failure. No production code was changed for
this runner correction; a fresh Docker run is still required.

The next attempt exhausted the 18-second survivor probe budget with HTTP 503.
Its completed bank report had 35 completed attempts (17 aborted), 8 deadline
errors, 17 audits and zero violations; completions paused during the front outage
and resumed after restoration. Both persistence cases were skipped. Endpoint
failover was a failed Docker gate at that checkpoint, despite audited correctness.

Investigation found that Python metadata elections and replication waited for
every peer's RPC, including slow DNS/connect calls to a dead minority. A new
deterministic regression reproduces this against the original implementation.
Metadata Raft now returns after a fresh majority, with a bounded round deadline
and at most one in-flight RPC per peer. Busy/late replies cannot satisfy later
read barriers or votes, and late higher terms still fence the old leader.
Commit notifications propagate on the next heartbeat/round. All 11 metadata
tests pass, including three new quorum regressions and the existing real HTTP
journal/leader-failure tests. No storage format or journal API changed.

## Validated failover and persistence checkpoint

The subsequent user-terminal run on November 30 rebuilt the cluster, passed all
11 metadata transaction/Raft tests, and passed all three selected Docker cases:

| Scenario | Observed result |
|---|---|
| Front metadata endpoint killed | The configured `metadata` container stayed down for roughly 13 seconds. Through a survivor, the runner allocated timestamp barrier 2903 after the kill, then observed 69 newly begun COMMITTED transactions with full participant acknowledgments before healing. These include read-only transactions, not 69 bank transfers. |
| Bank during the fault | Four workers, ten accounts, 61.8 seconds; 149 completed transfer attempts including 61 aborts, 0 request errors, 62 audits, 0 violations, `correctness: OK`. All balances totaled 1000 after healing. |
| All KV nodes restarted | All ten before/after balances matched exactly; total remained 1000. |
| All metadata replicas restarted | The selected committed record, hash, participant set and acknowledgments matched exactly; timestamp increased from 3423 to 3436; balances were preserved. |

This validates observed transaction progress without the configured front
metadata endpoint and subsequent restart persistence. It does not establish
uninterrupted availability for all fault windows, HTTP-router redundancy,
abandoned-PENDING takeover, topology fencing, backup restoration, or the race
gate. No live teammate endpoint was validated. Raw results and local runners
remain ignored. The tested changes are ready for separate metadata-quorum and
Go-client/deployment commits; Git writes remain blocked in the assistant session.

## Owned PENDING recovery checkpoint

After `fcce998`, an opt-in extension adds process-incarnation owner tokens,
renewals and deterministic lease-expiry aborts. Metadata persists a lease clock
separate from MVCC timestamps, granting 30 committed ticks on Begin/Renew. While
owned PENDING records exist, its leader attempts one tick per second; applying
expiry atomically records ABORTED through Raft. The old coordinator cannot commit
after this decision. Go renews while preparing/deciding and cancels new work on
renewal uncertainty. Existing recovery delivers explicit aborts and acks them.
This is abort recovery, not transfer of ownership to commit unknown requests.

`KV_TXN_RECOVERY` / `--transaction-recovery` defaults to false for compatibility
with the teammate's baseline API; the local overlay enables it. Legacy PENDING
records are not upgraded/expired, and completed legacy IDs remain retryable.
The metadata extension and rollout rules are in `transaction-recovery.md` and
`metadata-handoff.md`. No protobuf fields changed.

Local validation covers metadata restart and leader change, renewal/expiry
ordering, uncommitted ticks, late commit/prepare fencing, renewal cancellation,
cross-range intent cleanup, new work on recovered keys and rejection of missing
lease support. The ignored Docker runner adds `pending-owner-recovery`, which
abandons independent helper processes after 0/1/2 durable prepares, waits for
explicit aborts and acks, verifies invisible aborted writes and successful new
writes, and preserves unrelated bank balances. This Docker case has now passed
as recorded below. Scripts, binaries and raw results remain ignored. The full Go
suite passed in the user's terminal. Race checks, precisely
instrumented coordinator crash windows, backup restoration, topology fencing and
live teammate integration retain their separate validation requirements.

Checks completed for this checkpoint: 16 Python metadata transaction/Raft tests;
`go test ./transactions ./multiraft -count=1 -timeout=90s`; the selected public,
participant, embedded, client and metadata server tests; `go vet ./...`; Compose
configuration; `git diff --check`; 13 ignored runner regressions; and compilation
of the ignored owner-process probe. All passed in the assistant session. The
full user-terminal Go suite and new Docker gate are requested together through
the local runner; no new real Docker result or race-detector pass is claimed.

The first user-terminal owned-recovery run passed all metadata tests, full Go
tests/vet and image rebuild. The 0/1/2-prepare requests reached explicit ABORTED
with both acknowledgments, and verification rejected late commits/prepares.
However, its new-write readback failed. Investigation found `client.Get` treated
transaction-mode routing-error envelopes as successful missing-key responses.
A regression reproduced false absence against NOT_LEADER, NO_QUORUM and
RANGE_NOT_FOUND before the fix. Get now retries configured peers, remembers known
leader hints for cached ranges, and returns absence only from a successful KV
response. A stale-hint regression and genuine-not-found check cover the boundary.
The local runner also saves recovered records before verification so a later
failure retains that evidence. This was not yet a passing Docker recovery gate;
the remaining scenarios in that run were not executed.

## Validated owned-abandonment checkpoint

The subsequent November 30 run rebuilt the cluster and passed full
`go test ./... -timeout=120s`, `go vet ./...`, and all four Docker cases:

| Scenario | Observed result |
|---|---|
| Owner exits after 0/1/2 prepares | All three requests became ABORTED with commit timestamp 0, original owner/start/participant fields preserved and acknowledgments [1,2]. Late commit/prepare attempts were rejected. Aborted values stayed invisible, new cross-range writes/readbacks succeeded, and probe keys were deleted. Unrelated bank balances were unchanged. |
| Front metadata container killed | 60 new fully acknowledged COMMITTED transactions with starts above post-fault barrier 3728 were observed before healing. These include read-only transactions. |
| Bank during front failure | 163 completed transfer attempts including 71 aborts, 67 audits, 0 violations and 0 request errors. Final account total was 1000. |
| All KV nodes restarted | All ten before/after balances matched exactly; total remained 1000. |
| All metadata replicas restarted | The selected committed record/hash/participant set/acknowledgments were unchanged, balances were preserved, and timestamps increased from 4293 to 4306. |

The unchanged metadata code had passed all 16 Python transaction/Raft tests in
the preceding run. Client routing regressions, 13 ignored runner checks, Compose
validation and `git diff --check` also passed. These are bounded prototype
results: no exact public-coordinator hard-kill window, ownership transfer to
commit, legacy PENDING migration, topology fencing, backup restoration, live
teammate integration or race-detector pass is claimed. Scripts/binaries/raw
results remain ignored; only production source, unit tests and documentation
belong in the commits.

## Static topology fencing checkpoint

After `90b6019`, the next change binds participant descriptors in Begin and
checks them atomically against the metadata map before timestamp allocation.
Metadata rejects structural edits to ranges referenced by any retained journal
record, including completed/legacy records. Leader changes and replica-order
normalization remain allowed. A quorum-backed read-only topology endpoint reports
the pins. Go checks metadata/local boundaries and actual stable voters, validates
journal bindings at participants, and persists a range identity after validated
use so changed startup configuration cannot reinterpret bound directories.

`KV_TXN_TOPOLOGY_FENCING` / `--txn-topology-fencing` is opt-in, defaults to false
for external compatibility, and is enabled in the local overlay. Existing
directories are adopted only after metadata/local validation. This is a static,
fail-closed safety boundary: there are no physical split/move APIs in this
checkout. Pins cannot be dropped on ack while snapshots/retries are retained.
Full online migration requires storage-side fencing/state transfer and a
topology reservation protocol, coordinated with the shard-management component.
See `transaction-topology.md` and the updated teammate handoff.

Local checks cover actual committed metadata split/replica rejection, stale
Begin, completed-history/legacy pins, leaders changing, malformed/missing binding
support, participant/local mismatch, cross-range bound transactions/retries,
snapshot route checks and persistent identity restart rejection. The ignored
owner-process probe now creates bound records. The new `topology-fencing` Docker
scenario is read-only: it compares pins and live metadata/physical descriptors.
It never attempts structural edits or physical migrations on the user's volumes.
The new Docker regression/audit gate has now passed as recorded below; no real
online split/move is claimed.

Validation in the assistant session: all 23 Python metadata transaction/Raft
tests, `go test ./transactions ./multiraft -count=1 -timeout=90s`, selected public/
participant/embedded/client/topology server tests, `go vet ./...`, 14 ignored
runner regressions, Compose validation, probe compilation and `git diff --check`
passed. The subsequent user-terminal Go checks and five-case Docker regression/
audit run also passed. No scripts, probe binaries or raw outputs are tracked.

## Validated static-topology checkpoint

The November 30 user-terminal run passed all 23 Python metadata transaction/Raft
tests, full Go tests/vet, image rebuild, and all five selected Docker scenarios:

| Scenario | Observed result |
|---|---|
| Bound owner abandonment | Requests abandoned after 0/1/2 prepares became ABORTED with acknowledgments [1,2]. Participant bindings, owner and start timestamps survived expiry/recovery. Late operations were fenced, new cross-range writes/readbacks succeeded, and unrelated bank balances were preserved. |
| Read-only topology audit | Both range IDs were pinned under retained-history policy with onlineChangesSupported false. Metadata/physical boundaries and replica IDs [1,2,3] matched. No structural map edit or physical migration was attempted. |
| Front metadata failure | 33 new fully acknowledged COMMITTED transactions above post-fault timestamp barrier 4511 were observed before healing; these include read-only transactions. Bank output: 101 completed attempts including 43 aborts, 38 audits, 0 violations and 0 request errors. |
| All KV nodes restarted | All ten balances matched exactly; total remained 1000. |
| All metadata replicas restarted | The selected committed record/acknowledgments were identical, balances were preserved, and timestamps increased from 4868 to 4881. |

Actual structural-change rejection and stale-Begin ordering are covered in
metadata state-machine tests. This Docker run validates bound transaction paths,
read-only topology consistency and existing recovery/persistence behavior. It
does not demonstrate physical online splits/moves, state transfer, backup
restoration, exact coordinator hard-kill windows, or race-detector success.

## Cold backup/restore implementation checkpoint

`cmd/kvbackup` captures the entire six-volume deployment while all six source
containers are stopped, verifies full archives and publishes a checksummed
manifest only after capture completes. It attempts to resume the pinned source
containers on success, cancellation and capture failure. Restore verifies all
archives before creating resources and uses fresh labeled volumes, exact image
IDs and an isolated network with no published ports. Original volumes are never
overwritten. See `transaction-backup.md` for commands and the supported static
deployment recipe. No teammate metadata API extension is required.

Local Go tests cover stop/copy/start ordering, archive payload retention,
corruption/unsafe layouts, cancellation, restart failure, target collisions and
partial clone cleanup; `go vet ./...` passes. The ignored runner's
`backup-restore` scenario checks all balances, a completed journal record,
timestamp continuity, pre-backup state versus a later source change, and a new
clone-only commit. Backups, runners and raw results remain Git/Docker-ignored.

The real Docker backup-restore gate passed on 2026-11-30 (local evidence run
`20261130-154848-ed2649`). All ten restored balances and the fully acknowledged
committed record matched; the next restored timestamp was 4920 versus 4908
before capture. The clone returned the pre-backup sentinel, accepted a new
clone-only write and left the source unchanged. All six clone containers were
stopped after verification. Full Go tests and vet passed in the same run.
Host/disk-loss recovery also
requires retaining the exact Docker images separately. This cold clone tool does
not implement online backup, source cutover, physical migration, exhaustive
prepared-intent/public-coordinator crash windows or race-detector validation.

## Public coordinator crash-window implementation checkpoint

A test-only `txncrashtest` build adds barriers after one prepare, all prepares,
the durable decision and the first participant Finish (before acknowledgment).
Ordinary builds contain no file-based fault control or raw inspection endpoint.
The ignored runner's `coordinator-crash-windows` scenario captures a fresh cold
backup, resumes the source, instruments only stopped isolated clone containers
and sends real public RPCs followed by SIGKILL at verified durable boundaries.
See `transaction-crash-validation.md` for the commands and evidence requirements.

The gate checks explicit expiry aborts before a decision, durable commits after a
decision, snapshot atomicity while the coordinator is down, full acknowledgments,
immutable retry IDs/payloads, original GET snapshots, no remaining intents,
coordinator restart and subsequent writes. Source and unrelated clone balances
must remain unchanged. No metadata API extension or storage-format change is
needed. Real Docker validation remains pending; local barrier tests do not
substitute for hard-kill evidence. Race checks remain a separate gate.

Local validation passed all four tagged public-coordinator barrier cases, the
focused public/participant/embedded/client/metadata regressions, transaction and
multi-Raft tests, 21 ignored runner checks, Linux test-binary builds and
`git diff --check`. The attempted full Go suite did not pass in the assistant
session: the HTTP client test timed out and server tests failed. The full suite
must pass in the user's terminal before treating this checkpoint as validated.

The first user-terminal crash-window run (`20261130-173153-642630`) passed full
Go tests/vet and tagged barrier tests/vet. It reached the first durable prepare,
hard-killed the public coordinator and observed explicit ABORTED with both
acknowledgments. The runner then falsely rejected participant bindings because
the Go probe emitted empty strings for unbounded edges and metadata emitted
null. The local comparison now normalizes only those equivalent boundary values;
real boundary/ID/replica changes still fail. A regression covers this mismatch.
This was a failed Docker gate, not completion of the four-window suite; retry,
readback and later windows still require a fresh passing run.

## Validated public-coordinator crash windows

The November 30 user-terminal run `20261130-173958-0b0c30` passed full Go tests,
ordinary vet, tagged public barrier tests/vet and the complete four-window Docker
gate on an isolated restored cluster. Each killed public coordinator exited 137
with a disconnected RPC; ordered participant inspections confirmed each window.

| Crash point | Verified outcome |
|---|---|
| After one prepare | Explicit metadata expiry ABORTED; acknowledgments [1,2] |
| After all prepares, before decision | Explicit metadata expiry ABORTED; acknowledgments [1,2] |
| After durable COMMITTED, before delivery | Background delivery completed both ranges; original commit timestamp 5020 preserved; acknowledgments [1,2] |
| After first participant commit, before acknowledgment | Public snapshot resolved the partial delivery while the coordinator was down; commit timestamp 5032 preserved; acknowledgments [1,2] |

All four cases passed two identical retries, changed-payload rejection, intent
cleanup, retry through the restarted coordinator and new writes/readbacks. The
source and unrelated clone bank balances remained unchanged. All six clone
containers were stopped afterward; evidence and resources remain local/ignored.
These are four verified protocol boundaries, not exhaustive instruction-level
interleavings or a race-detector pass. See `transaction-crash-validation.md`.
