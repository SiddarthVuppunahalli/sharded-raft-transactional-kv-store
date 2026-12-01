# Transaction implementation contract

## Current checkpoint

Metadata journals transactions through its existing Raft log and synchronous SQLite state machine. Go supplies durable MVCC participants, ordered snapshot reads, public gRPC transactions, and terminal-decision recovery. Enable the new API with `KV_TRANSACTIONS=true` / `--transactions`, persistent data and metadata URLs. Both HTTP and gRPC single-key operations use MVCC in this mode. End-to-end tests exercise the API through in-memory gRPC with real Raft/Pebble and a metadata HTTP contract fixture. Docker bank, leader-crash, partition, metadata endpoint failover and restart persistence smoke cases have passed. Optional owned-PENDING expiry-abort recovery also passed the Docker owner-process-loss probe; exhaustive public-coordinator crash windows and backup restoration remain unfinished. The chosen external metadata contract is in `metadata-handoff.md`.

## Internal metadata API

Followers forward requests to the metadata leader. Reads use a quorum barrier. Writes return after Raft commitment.

Metadata election/replication rounds collect a fresh majority without waiting
for a slow minority. Each peer has at most one in-flight RPC; a busy peer's older
reply is never counted for a later read barrier or vote. Late higher terms still
force step-down. Followers learn newly advanced commit indexes on the next
heartbeat/round. Loss of quorum still rejects reads/writes with an unknown write
outcome; cached match indexes alone do not authorize a read.

| Method | Path | Contract |
|---|---|---|
| POST | `/internal/transactions/begin` | `{txnId, participants:[rangeId,...], requestHash}`. Returns record with allocated `startTimestamp`. |
| POST | `/internal/transactions/decide` | `{txnId, status:"COMMITTED" or "ABORTED"}`. Commit timestamp is allocated atomically with the decision. |
| POST | `/internal/transactions/ack` | `{txnId, rangeId}`. Acknowledges durable participant completion. |
| GET | `/internal/transactions/status?txnId=...` | Durable record, or 404 for unknown ID. |
| GET | `/internal/transactions` | `{transactions:[...]}` containing pending or not-fully-acknowledged records. |

IDs are 1..128 characters. `requestHash` is lowercase SHA-256 of the normalized request. Participant IDs are positive, unique and immutable. Begin retries must match the hash and participant set. Decisions cannot change. Matching decisions and acknowledgments are idempotent. Completed records remain queryable. Internal endpoints require private networking; authentication and TLS are not implemented yet.

## Ordering and recovery

1. Journal the complete participant set before preparing any range.
2. Replicate prepare and durably persist intents before returning YES.
3. Journal COMMITTED only after all YES votes. Otherwise journal ABORTED, including uncertain prepare replies.
4. Query metadata after an uncertain decision write. A timeout or missing record never implies abort.
5. Deliver the actual persisted decision to all participants. Acknowledge after durable completion.
6. Replay terminal decisions to unacknowledged ranges after coordinator restart.

Legacy PENDING records are not automatically aborted. With `KV_TXN_RECOVERY=true`,
new transactions carry a process owner token and a renewable lease measured by
separate replicated metadata ticks. A committed expiry tick atomically journals
ABORTED, fencing the original coordinator; recovery then delivers that explicit
decision. Local timeouts never imply abort. See `transaction-recovery.md` for the
API extension, compatibility boundary and test coverage. The MVCC timestamp
counter does not measure lease time, and recovery does not transfer ownership
to another coordinator that might commit.

## Remaining integration

`transactions.State` implements committed versions, tombstones, intents, conflict checks, immutable outcomes and serialization. Its caller must serialize commands through Raft and atomically persist the changed state and applied index in Pebble. Serialization alone does not provide durability. A rejected prepare is a transaction result, not a fatal Raft-loop failure.

`PebbleStorage.ApplyTransaction` provides a synced checkpoint containing both the MVCC state and participant applied index. It returns transaction rejection separately from persistence/order errors, and checkpoints rejected commands too. It refuses non-increasing indexes; it does not replay a cached vote. `LoadTransactionState` returns an independent copy for recovery. `Group` dispatches internal `txn` commands to this store before emitting `Applied`, carrying the deterministic rejection in `Applied.Err`. It validates every write/compare key against the participant range and refuses participant proposals backed only by memory storage.

On restart, Raft's `Applied` floor is the last durable participant checkpoint. All earlier ordinary commands were already persisted sequentially by the same loop. Later ordinary commands may replay using their existing idempotent put/delete semantics; participant commands below the checkpoint never replay. This is a participant checkpoint floor, not a durable applied index for every ordinary entry. A future unified state machine must preserve these ordering guarantees. Raft entries are synced before HardState, then outbound messages and application. Peer transport failures report unreachable peers rather than terminate the range loop.

In transaction mode, ordinary HTTP/gRPC writes run one-key transactions. Legacy mode retains its existing behavior and cannot supply transaction snapshots. Full-state checkpoints are a correctness starting point, not an incremental storage or performance design. Public participant Prepare checks the durable journal's start timestamp and participant membership. Commit/Abort independently verify the immutable journal decision before replicated completion. Internal Node methods trust their caller; authentication of service identities is not implemented.

## Snapshot read contract

`snapshot` commands carry a key and nonzero metadata-issued timestamp. They go through the range Raft log, providing a quorum barrier. The apply loop reads MVCC state and captures the result in `Applied.Snapshot` before applying any later command. This is deliberately separate from ordinary `get`. Calling `PebbleStorage.ReadSnapshot` directly is only a local read and supplies no barrier. Snapshot values are cloned, and unresolved reads contain only blocking intent IDs/start timestamps; they expose no value. Intents starting after the snapshot do not block it.

`Node.Prepare`, `Node.Finish` and `Node.ReadSnapshot` implement embedded participant operations, waiting for actual local application. The new gRPC participant adapter routes those operations by range ID and checks the metadata journal. `KV.Get` with a read timestamp resolves intents on its serving node; the remote participant client uses that RPC for snapshot reads. NOT_LEADER hints select configured peer addresses; recovery can try all peers using only the journal's range IDs. Node proposal correlation IDs use a random process prefix plus a counter so replayed log entries cannot complete new requests after restart.

`transactions.SnapshotReader` queries metadata for blocking intents. It validates the intent ID, start timestamp, participant membership, status and commit timestamp, then replicates the explicit COMMITTED/ABORTED decision through `Finish` before issuing a fresh ordered read. A commit timestamp later than the requested snapshot still yields the older visible version. Pending/missing/unavailable metadata causes retries until caller cancellation, preserving prepared intents. A mismatched decision fails the read; a Finish error returns an unresolved error for the caller to retry. Metadata calls run outside the Raft apply loop. Resolution does not acknowledge journal delivery; coordinator recovery can idempotently redeliver and acknowledge later.

Latest single-key reads allocate a metadata timestamp and pass through an ordered MVCC read. Explicit snapshots must originate from metadata; the API cannot authenticate arbitrary caller-provided timestamp provenance. In transaction mode single-key writes use the same conflict/timestamp rules as multi-key transactions. Their legacy `raftIndex` response field is zero; Txn responses expose the commit timestamp instead. Range statistics count latest committed nondeleted MVCC values. Legacy/unversioned data is rejected when enabling transactions; use separate volumes until a migration protocol exists.

## Public one-shot requests and retries

`TxnRequest.txn_id` is required. The Go client clones ID-less request templates and generates one ID per call, retaining it across internal retries; callers retrying across separate calls must explicitly retain the ID. PUT/delete requests also carry stable IDs for internal retries. Begin binds the deterministic protobuf request hash and all touched range IDs before preparation. Range descriptors are cached for the duration of that request; freeze topology during active transactions until split/move fencing exists.

Writes are predefined, with the last operation winning for duplicate write keys; all GETs refer to the original pre-write snapshot. Prepare runs concurrently across ranges. Read-only ranges durably prepare empty intents; compare-only ranges lock/validate guards normally. Public Txn completes its 2PC decision/delivery before fetching GET results at the original start timestamp. This permits a retry to resume its own prepared writes without waiting on its PENDING decision. MVCC versions are retained so committed retries reproduce read results. ABORTED responses contain no GET results. A response lost during decision/delivery/result fetching has an unknown outcome until the same ID is retried or status queried.

The node periodically replays terminal decisions to unacknowledged ranges.
Multiple workers may do this safely using idempotent participant completion/acks.
This includes expiry aborts journaled by metadata for owned transactions. Legacy
PENDING records remain pending, and an owned request can only be resumed by the
same process incarnation while its lease is live. Terminal retries can be served
by any node. Automatic transfer of ownership to commit is not implemented.

`KV_METADATA_URLS` configures alternate HTTP replicas of the same metadata Raft
cluster. Timestamp/routing/journal requests and leadership reports share the last
successful endpoint. Transport errors and HTTP 502/503/504 can replay the same
operation through another replica; each endpoint is attempted at most once per
call within bounded attempt/caller deadlines. Application errors and malformed
successful responses do not trigger fallback. Begin/Decide/Ack must remain
idempotent on every replica; version-guarded leader reports can return 409 after
a lost successful reply and reconcile on their next tick. Retrying a timestamp
allocation may consume an unused value, preserving monotonicity. Exhaustion is
an unknown outcome; existing status resolution and intent preservation still
apply. Independently writable clusters are not valid fallback endpoints.

MVCC version and terminal-decision garbage collection are deferred until snapshot and retry horizons are defined. Track their growth during evaluation.

## Static topology fence

`KV_TXN_TOPOLOGY_FENCING=true` binds the complete participant descriptors at Begin
and validates metadata/local boundaries and actual stable voter IDs before work.
Participants validate the journaled bindings, and range identity is persisted
after metadata-validated use. Metadata rejects structural changes for ranges
referenced by retained history, including completed records; leader hints remain
mutable. The read-only topology endpoint exposes these pins. This guards fixed
topology; online splits, moves and membership transitions are still unsupported.
See `transaction-topology.md` for the extension and migration boundary.

## Cold restoration boundary

`transaction-backup.md` describes an all-six-volume cold backup and restoration
into a separate isolated cluster. The same capture retains participant logs,
MVCC/intents, identities, metadata journal/acknowledgments, timestamps and lease
clock. Recovery uses existing explicit-decision and owned-lease rules. A restored
fork is not an interchangeable metadata fallback for the source: its counter
continues from the backup and excludes later source history. Docker restoration
validation passed the bounded six-container restore gate; no online snapshot
or production cutover is claimed.
