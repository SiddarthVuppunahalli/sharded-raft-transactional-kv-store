# Recovery of abandoned owned transactions

## Scope and activation

Enable `--transaction-recovery` / `KV_TXN_RECOVERY=true` on Go nodes after all
metadata replicas support this extension. It requires transaction mode and is
enabled by the local transaction Compose overlay. The flag defaults to false
for compatibility with the baseline teammate API. It changes no protobuf RPCs.

Recovery aborts abandoned transactions; it does not transfer ownership to a new
coordinator that might commit unknown request contents. The request ID, hash,
participants and start timestamp remain immutable. A new transaction needs a
new ID after an abort.

## API extension

All paths are relative to the metadata base URL, including `/be` when used.

| Request | Extension |
|---|---|
| POST `/internal/transactions/begin` | Optional `ownerToken`, a nonempty string of at most 128 characters, in addition to txnId/participants/requestHash. New owned records receive the token and a lease. |
| POST `/internal/transactions/decide` | Include `ownerToken` for a PENDING owned record. Reject a missing/wrong token with 400/409. Matching terminal retries remain idempotent. |
| POST `/internal/transactions/renew` | `{txnId, ownerToken}`. Return the full record. Only the matching owner can renew a PENDING record; wrong/missing ownership is 400/409. |
| Full record | Owned records add `ownerToken` and integer `leaseExpiresAtTick`. Legacy records omit both. |

Begin retries return the existing record without stealing ownership or extending
the lease. A different owner observing PENDING must wait/query; the Go node
returns a retryable error. Completed records can be redelivered by any node.
Renew on a terminal record returns that record without changing the lease or
status. No retry can resurrect a terminal transaction. An owned Begin response
that omits the lease is rejected before any prepare; there is no silent fallback.

Legacy PENDING records are not automatically upgraded or expired. Drain/finish
existing legacy requests before enabling the extension; completed legacy IDs
remain retryable. Owner tokens are fencing identifiers on a trusted internal
network, not authentication credentials.

## Replicated lease clock

Metadata persists a separate logical lease tick in SQLite. This is NOT the MVCC
timestamp counter and is not derived from host wall clocks. On owned Begin or
Renew, apply sets `leaseExpiresAtTick = currentLeaseTick + 30`. Renew changes only
the lease; start/commit timestamps, payload and participant membership do not
change. A duplicate renewal may extend the lease at a later committed tick.

While owned PENDING records exist, the metadata leader attempts one
`txn_lease_tick` Raft command per second. Applying a committed tick atomically
increments the clock and changes every owned PENDING record with expiry <= tick
to ABORTED, preserving commitTimestamp 0 and its participant/ownership fields.
This is the authoritative terminal decision. The tick and its aborts are one
SQLite transaction at the metadata applied index. Followers apply the identical
operation; there is no client-visible tick/expire endpoint.

Thirty ticks is a logical lease, not a promise of recovery in thirty seconds.
Leader election, full cluster downtime and unavailable quorum can delay ticks.
No quorum means no committed expiry; missing metadata never implies abort.
The clock and leases survive restart. Advancing MVCC timestamps cannot expire a
lease. Commit-before-expiry stays COMMITTED; expiry-before-commit fences the late
commit through the immutable ABORTED decision.

## Coordinator and participant behavior

Each Go process uses a unique incarnation token. It journals owned Begin and
refreshes ownership before preparing. A heartbeat renews every five seconds,
with a two-second request deadline, while prepare/decision work is in flight.
Renewal failure cancels new coordinator work; it queries the actual decision
instead of inventing an abort. Heartbeats stop at decision/cancellation. An
uncertain outcome remains PENDING until explicit resolution or committed expiry.

The existing periodic recovery workers deliver metadata's expiry ABORTED record
to every unacknowledged range, including ranges that never prepared. Durable
participant aborts remove intents and record a terminal outcome, fencing delayed
prepares. Public participants also reject prepare/commit against an ABORTED
journal record. Ack follows durable participant completion. Multiple recovery
workers can safely redeliver the same decision.

## Validation boundary

Tests cover restart, renewal/expiry ordering, commit/expiry races, uncommitted
ticks, owner mismatch, cancellation, lack of lease API support, late prepares,
cross-range intent release, and a metadata leader change. The local-only Docker
runner adds `pending-owner-recovery`: a separate helper process creates three
owned transactions and exits after 0, 1 or 2 durable range prepares. It requires
explicit ABORTED records and all acknowledgments, rejects late commit/prepare,
verifies aborted writes stayed invisible, and performs new writes on those keys.
This is an owner-process-loss probe, not a hard kill of the public KV coordinator
at a precisely instrumented execution window. The user-run Docker case passed
on November 30 after fixing the Go client's handling of Get routing responses.
All three abandoned requests became ABORTED with acknowledgments [1,2]; late
operations were fenced, subsequent cross-range writes/readbacks succeeded,
probe keys were deleted, and unrelated bank balances were preserved. The same
run passed metadata front-endpoint failure and KV/metadata restart persistence.
Exact public-coordinator crash windows, ownership transfer to commit, legacy
PENDING migration, backup restoration and the race gate remain outside this
observed result.
