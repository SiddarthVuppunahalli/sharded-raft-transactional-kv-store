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
2. [x] Deterministic MVCC state machine: versions, tombstones, intents, first-committer-wins validation, idempotent terminal transitions; deterministic tests. Not yet persisted through Pebble/Raft.
3. [ ] Pebble atomic batches and Raft participant integration; snapshot read barriers; tests with restart.
   - Storage foundation added: `PebbleStorage.ApplyTransaction` syncs MVCC state and its participant applied index in one checkpoint, including rejected commands. Restart, abort fencing and corruption tests are written but blocked by unavailable Pebble/Raft dependencies. Raft dispatch and read barriers remain open.
4. [ ] Coordinator: timestamp and routing clients, prepare fan-out, durable decisions, retries and recovery; register gRPC APIs.
5. [ ] Route single-key writes through transaction semantics; resolve intents on snapshot reads.
6. [ ] Docker services and persistent volumes; three metadata replicas; health/readiness and recovery lifecycle.
7. [ ] Cross-range bank test, concurrent conflict test, coordinator crash windows, participant crashes, partitions, and restored volumes.
8. [ ] Cloud deployment recommendation and reproducible demo instructions.

## Validation gates

Run metadata unit and real multi-replica tests. Run Go state-machine tests, then `go test -race ./...`. Run Docker bank and chaos suites only after transactions are registered. A skipped bank test is incomplete, not a pass. Existing bank keys alternate `b-` and `x-`, crossing the default split at `m`.

## Checkpoint

Metadata journal tests and the real three-replica leader-failure test pass. Go MVCC/protocol tests pass. Compose configuration validates. Low-level coordinator, terminal replay and HTTP journal adapter are implemented. Integration with public APIs and durable range participants remains open. Pending coordinator recovery requires a metadata-enforced ownership/lease design; no automatic timeout abort is claimed.

## Environment

Latest access check: the current branch is `siddarth/distributed-transactions`, but a temporary write probe inside `.git` returned access denied. Docker CLI is installed; `docker version` returned access denied opening the Docker Desktop Linux engine pipe. Session policy disables elevated sandbox approval, so these checks cannot be retried with elevated permissions here. Go transaction tests pass; Pebble/Raft dependencies are not cached and downloads are restricted. Do not report participant or cluster validation until these blockers are resolved.

Latest metadata rerun: six journal unit tests passed. The HTTP contract test failed with socket access denied (`WinError 10013`); the three-replica test failed to elect a leader in this restricted session. Earlier successful cluster results above describe the previous checkpoint, not this rerun. New storage files are formatted and `git diff --check` passes, but the storage tests remain unexecuted. The checkpoint commit script includes a separate storage commit for use once Git writes are available; no commits were made in this session.
