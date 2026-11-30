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
   - Opt-in runtime, typed metadata clients, public Txn/participant RPCs, per-range leader hints and periodic terminal delivery are implemented. Automatic abandoned-PENDING takeover and topology fencing remain separate gaps.
5. [x] Route single-key writes through transaction semantics; resolve intents on snapshot reads.
   - HTTP and gRPC paths use MVCC in transaction mode; read-only participants and partial cross-range commit resolution are tested. Legacy volume migration is not implemented; transaction mode rejects unversioned records.
6. [x] Docker services and persistent volumes; three metadata replicas; observed startup/readiness and restart recovery.
   - Six-container deployment and KV/metadata persistence checks passed. Endpoint failover and abandoned-PENDING takeover remain incomplete.
7. [ ] Cross-range bank test, concurrent conflict test, coordinator crash windows, participant crashes, partitions, and restored volumes.
8. [ ] Cloud deployment recommendation and reproducible demo instructions.

## Validation gates

Run metadata unit and real multi-replica tests. Run Go state-machine tests, then `go test -race ./...`. Run Docker bank and chaos suites only after transactions are registered. A skipped bank test is incomplete, not a pass. Existing bank keys alternate `b-` and `x-`, crossing the default split at `m`.

## Checkpoint

The user validated metadata and the initial storage foundation, then the full Go suite for both `942f5b2` and snapshot checkpoint `e250080`. Public APIs and versioned single-key operations are now implemented against the chosen metadata contract (`metadata-handoff.md`). New end-to-end tests use in-memory gRPC, real Raft/Pebble and a metadata HTTP fixture; they do not validate the teammate's live endpoint or a Docker cluster. Pending coordinator takeover still requires a metadata-enforced ownership/lease design; no automatic timeout abort is claimed.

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
