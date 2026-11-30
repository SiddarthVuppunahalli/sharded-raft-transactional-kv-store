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
   - Durable participant dispatch, checkpoint restart floors and deterministic rejection results are implemented. Ordered snapshot commands capture MVCC values/blocking intents at apply. Embedded Node participant methods and a metadata decision resolver are tested. Public participant RPC registration belongs to the next API integration step.
4. [ ] Coordinator: timestamp and routing clients, prepare fan-out, durable decisions, retries and recovery; register gRPC APIs.
5. [ ] Route single-key writes through transaction semantics; resolve intents on snapshot reads.
   - Internal snapshot resolution is implemented; ordinary writes and public read integration remain open.
6. [ ] Docker services and persistent volumes; three metadata replicas; health/readiness and recovery lifecycle.
7. [ ] Cross-range bank test, concurrent conflict test, coordinator crash windows, participant crashes, partitions, and restored volumes.
8. [ ] Cloud deployment recommendation and reproducible demo instructions.

## Validation gates

Run metadata unit and real multi-replica tests. Run Go state-machine tests, then `go test -race ./...`. Run Docker bank and chaos suites only after transactions are registered. A skipped bank test is incomplete, not a pass. Existing bank keys alternate `b-` and `x-`, crossing the default split at `m`.

## Checkpoint

The user validated checkpoint `c6d263f` locally: `go test ./transactions ./multiraft` passed, and all eight metadata tests passed, including the real three-replica leader-failure test. The full Go suite then passed locally for the Raft participant integration committed as `942f5b2`. Compose configuration validates. Low-level coordinator, terminal replay and HTTP journal adapter are implemented. Internal durable range participants and ordered snapshot reads are connected to Raft; public APIs remain open. Pending coordinator recovery requires a metadata-enforced ownership/lease design; no automatic timeout abort is claimed.

## Environment

The branch is `siddarth/distributed-transactions`. Git metadata and the Docker engine pipe remain inaccessible to the assistant; commits and Docker validation use the user's terminal. Session policy disables elevated sandbox approval. The user's dependency downloads made cached Go dependencies available to the assistant, so offline Go checks now run. HTTP/socket tests remain restricted in the assistant session; the user's successful metadata run supersedes the earlier sandbox-only failures.

The initial five logical commits were created by the user through `scripts/commit-transaction-checkpoint.ps1`. Further integration changes require their own commit after validation; do not rerun that initial checkpoint script for later work. New tests cover participant prepare/commit restarts, conflict rejection without stopping Raft, abort fencing, range validation and three-replica durable replication. Docker bank/chaos validation is still outstanding.

Validation of the new Raft integration: `go test ./transactions ./multiraft -timeout=90s` passed in the assistant session, including existing crash recovery and all new participant tests. `git diff --check` passed. The server tests compiled but failed to elect leaders under socket restrictions; the broader network-dependent run was stopped. `go test -race ./transactions ./multiraft` could not start because CGO is disabled. Run the full Go suite from the user's terminal before committing this integration; race and Docker gates remain outstanding.

Snapshot-read checkpoint (after `942f5b2`): `go test ./transactions ./multiraft -timeout=90s` and `go test ./server -run TestEmbedded -count=1 -timeout=60s` passed in the assistant session. Coverage includes reads captured before later applies, metadata outages/pending outcomes, decision mismatch rejection, commits before/after the snapshot, abort resolution, cancellation preserving intents, and embedded Node reads after restart. Request correlation now uses a process nonce so old replayed reads cannot match new requests. Run the full Go suite locally before committing this checkpoint; public transaction APIs, ordinary-write semantics, race checks and Docker fault validation remain open.
