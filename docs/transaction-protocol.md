# Transaction implementation contract

## Current checkpoint

Metadata journals transactions through its existing Raft log and synchronous SQLite state machine. Go code supplies a deterministic per-range MVCC state machine, low-level coordinator protocol, recovery of terminal decisions and HTTP journal adapter. Internal participant commands are dispatched through range Raft to synced Pebble checkpoints. Ordered snapshot reads and metadata-based intent resolution now have an embedded Node adapter. Public gRPC transaction handling and ordinary-write integration remain open. This is not yet a working distributed transaction service.

## Internal metadata API

Followers forward requests to the metadata leader. Reads use a quorum barrier. Writes return after Raft commitment.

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

PENDING records are deliberately not automatically aborted: recovery may race an active coordinator. An ownership/lease protocol enforced in metadata Raft is still required for abandoned pending transactions. The logical timestamp counter is not a wall-clock lease. Until this exists, a crash before a terminal decision can leave prepared transactions blocked.

## Remaining integration

`transactions.State` implements committed versions, tombstones, intents, conflict checks, immutable outcomes and serialization. Its caller must serialize commands through Raft and atomically persist the changed state and applied index in Pebble. Serialization alone does not provide durability. A rejected prepare is a transaction result, not a fatal Raft-loop failure.

`PebbleStorage.ApplyTransaction` provides a synced checkpoint containing both the MVCC state and participant applied index. It returns transaction rejection separately from persistence/order errors, and checkpoints rejected commands too. It refuses non-increasing indexes; it does not replay a cached vote. `LoadTransactionState` returns an independent copy for recovery. `Group` dispatches internal `txn` commands to this store before emitting `Applied`, carrying the deterministic rejection in `Applied.Err`. It validates every write/compare key against the participant range and refuses participant proposals backed only by memory storage.

On restart, Raft's `Applied` floor is the last durable participant checkpoint. All earlier ordinary commands were already persisted sequentially by the same loop. Later ordinary commands may replay using their existing idempotent put/delete semantics; participant commands below the checkpoint never replay. This is a participant checkpoint floor, not a durable applied index for every ordinary entry. A future unified state machine must preserve these ordering guarantees. Raft entries are synced before HardState, then outbound messages and application. Peer transport failures report unreachable peers rather than terminate the range loop.

Existing ordinary writes still bypass MVCC. Full-state checkpoints are a correctness starting point, not an incremental storage or performance design. Participant completion decisions must come from the metadata journal; this internal command layer does not authenticate them. Public RPC routing and metadata validation at the participant RPC boundary remain required before exposing transactions.

## Snapshot read contract

`snapshot` commands carry a key and nonzero metadata-issued timestamp. They go through the range Raft log, providing a quorum barrier. The apply loop reads MVCC state and captures the result in `Applied.Snapshot` before applying any later command. This is deliberately separate from ordinary `get`. Calling `PebbleStorage.ReadSnapshot` directly is only a local read and supplies no barrier. Snapshot values are cloned, and unresolved reads contain only blocking intent IDs/start timestamps; they expose no value. Intents starting after the snapshot do not block it.

`Node.Prepare`, `Node.Finish` and `Node.ReadSnapshot` implement embedded participant operations, waiting for actual local application. Callers must address a hosted range. These methods do not register new network RPCs. Node proposal correlation IDs use a random process prefix plus a counter so replayed log entries cannot complete new requests after restart. This correlation ID is distinct from the stable client transaction ID still needed in the public protobuf.

`transactions.SnapshotReader` queries metadata for blocking intents. It validates the intent ID, start timestamp, participant membership, status and commit timestamp, then replicates the explicit COMMITTED/ABORTED decision through `Finish` before issuing a fresh ordered read. A commit timestamp later than the requested snapshot still yields the older visible version. Pending/missing/unavailable metadata causes retries until caller cancellation, preserving prepared intents. A mismatched decision fails the read; a Finish error returns an unresolved error for the caller to retry. Metadata calls run outside the Raft apply loop. Resolution does not acknowledge journal delivery; coordinator recovery can idempotently redeliver and acknowledge later.

Single-key writes must still use the same conflict/timestamp rules. Otherwise ordinary PUTs can violate transaction snapshots. Both HTTP and gRPC paths need this integration. Never supply invented snapshot timestamps: the future public handler must obtain them from metadata's ordered timestamp service.

Before wiring public `Txn`, add a stable client-generated transaction ID to the protobuf and preserve it across retries. The existing request has no idempotency key: losing a commit response must not cause the client to execute the transaction again with a different ID.

MVCC version and terminal-decision garbage collection are deferred until snapshot and retry horizons are defined. Track their growth during evaluation.
