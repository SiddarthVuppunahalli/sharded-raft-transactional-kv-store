# Metadata requirements for the transaction coordinator

This is the chosen implementation contract. Coordinator/client work proceeds
against it without waiting for another API design round. The local metadata
prototype already implements the journal; the teammate's deployment must expose
the same behavior. The live service has not been validated against these shapes.

## Base URL and existing endpoints

Configure `KV_METADATA_URL=https://crimmer.lol/be` for the hosted service, or
`http://metadata:8080` for the Compose network. Paths below are appended to this
base; `/be` is preserved. Internal Docker gRPC peer addresses are configured
separately through `KV_PEERS`; metadata leader IDs identify those peers.

| Method | Path | Request | Successful response |
|---|---|---|---|
| POST | `/internal/timestamps/next` | `{}` | `{"timestamp":42}` |
| GET | `/api/metadata/lookup?key=<URL-encoded-key>` | None | `{"version":1,"range":{"id":1,"startKey":null,"endKey":"m","replicaIds":[1,2,3],"leaderId":2}}` |

Ranges are half-open. Null/empty boundaries mean unbounded. A leader of zero
means unavailable, not node zero. Every nonzero leader must belong to the replica
set. IDs/timestamps are positive integer JSON numbers, decoded without floats.

## Journal endpoints to implement/expose

All successful responses are HTTP 200. `Record` means the full JSON object shown
below, including `requestHash`, `participants`, and `acknowledged`.

| Method | Path | Request | Response |
|---|---|---|---|
| POST | `/internal/transactions/begin` | `{"txnId":"transfer-123","participants":[1,2],"requestHash":"<64 lowercase hex characters>"}` | Record with allocated `startTimestamp`; PENDING for a new ID, original record for a matching retry |
| POST | `/internal/transactions/decide` | `{"txnId":"transfer-123","status":"COMMITTED"}` or ABORTED | Record with the immutable terminal decision |
| GET | `/internal/transactions/status?txnId=<URL-encoded-ID>` | None | Record, or HTTP 404 when unknown |
| GET | `/internal/transactions` | None | `{"transactions":[Record,...]}`; use an empty array when none |
| POST | `/internal/transactions/ack` | `{"txnId":"transfer-123","rangeId":1}` | Record with that participant acknowledged |

Example committed record:

```json
{
  "txnId": "transfer-123",
  "requestHash": "aaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaa",
  "participants": [1, 2],
  "acknowledged": [1],
  "startTimestamp": 41,
  "commitTimestamp": 42,
  "status": "COMMITTED"
}
```

The sample hash is illustrative; the coordinator supplies the real SHA-256.
Metadata stores/compares it as an opaque identity binding. Public transactions
hash the deterministic protobuf encoding of the complete request. Existing
low-level coordinator requests use their normalized JSON encoding instead;
metadata does not need to understand either payload format.

## Required semantics

1. Begin is durable before returning. IDs are stable across retries (1..128
   bytes on the Go API). Bind the hash and complete participant set immutably.
   The set includes read-only and guard-only ranges; sort it and reject duplicate
   or zero range IDs. A matching retry returns the original record/timestamps,
   even after completion. A changed request/hash/set is an error.
2. Allocate Begin's start timestamp, standalone timestamps, and commit timestamps
   from **one persisted counter ordered through the same metadata Raft log**.
   Allocate a commit timestamp atomically while applying the COMMITTED decision,
   after prepare has succeeded. Do not require a separate `/timestamps/next`
   call followed by storing that preallocated timestamp as the decision.
3. Only PENDING -> COMMITTED or PENDING -> ABORTED is allowed. Matching decision
   retries return the same timestamp; opposing decisions fail. COMMITTED has
   `commitTimestamp > startTimestamp`. PENDING/ABORTED use commit timestamp zero.
4. Journal writes return after Raft commitment and durable application. Status
   and outstanding queries need a quorum read barrier, including on failover;
   stale follower reads are insufficient. Forward to the leader or return 503.
5. Outstanding includes PENDING records and terminal records with missing
   acknowledgments. Completed records disappear from this list but remain
   queryable by ID for retry deduplication. No transaction-record GC yet.
6. Ack is accepted only for a terminal transaction and a registered participant;
   repeated acknowledgments are idempotent. The coordinator sends ack only after
   the participant durably finishes. Preserve records/acks/counter on restart.
7. Return JSON errors with 400/409 for invalid/conflicting requests, 404 for
   unknown IDs, and 503/504 for unavailable quorum/timeouts. A timeout or 404 is
   an unknown outcome, **never an implied abort**. Never return an empty success
   object for an unknown transaction.

## Coordinator behavior already built against this contract

The coordinator journals Begin, fans out prepares, journals a decision, and
delivers that exact decision to all participants. Public one-shot requests have
predefined writes and guards: GET results are fetched after successful delivery,
at the ORIGINAL pre-write snapshot. This lets identical retries resume their own
PENDING prepared writes before trying to read those keys. Retained MVCC versions
reproduce results after a lost response. Lost decision replies trigger status
queries. Startup and
periodic recovery redeliver terminal decisions to unacknowledged participants.
Participants independently check the metadata decision before accepting public
commit/abort RPCs. Read-only participants durably prepare empty intents so the
same acknowledgment/recovery protocol applies to every range.

Legacy PENDING recovery does not invent an abort: the original coordinator or an
identical request retry may still be active. The opt-in ownership/lease extension
below adds metadata-journaled expiry aborts for new owned requests. Keep range
topology fixed during active transactions; split/move fencing is not implemented.

## Router and deployment notes

The existing `/_range/execute` JSON accepts an optional `requestId`. Preserve one
ID across internal retries of a single PUT/delete; return it to callers or accept
an idempotency key if retrying across public HTTP requests is needed. The Go client
already preserves IDs within its retries. Explicit retries across separate Txn
calls must supply the same `txn_id`; reusing an ID-less request template starts a
new transaction each time.

Transaction mode uses versioned reads/writes on both HTTP and gRPC surfaces.
The legacy `raftIndex` response field is zero on these transactional operations;
use Txn's commit timestamp for the transaction outcome. Range statistics count
latest committed, nondeleted MVCC values.

Use `--transactions` / `KV_TRANSACTIONS=true` with persistent storage. Volumes
containing unversioned KV records are rejected rather than silently reinterpreted.
No automatic data migration exists. The transaction Compose overlay uses a
separate, consistent set of six `*-txn-data` volumes and retains older volumes.
Keep the transaction-mode setting when restarting those volumes. Restore metadata
and KV volumes from a consistent cluster checkpoint, not independently reset data.

KV nodes now accept `KV_METADATA_URLS` (comma-separated replica base URLs) alongside
the existing preferred `KV_METADATA_URL`. These replicas MUST belong to the same
metadata Raft cluster, forward to its leader and use quorum reads; a stale local
read or independent timestamp counter is not sufficient. No new journal fields
are required for endpoint failover. Identical Begin/Decide/Ack retries may arrive
through different replicas after a lost reply. Return HTTP 502/503/504 for
temporary forwarding/quorum unavailability; 400/409 remain application errors,
and 404 means an unknown transaction, never evidence of an abort. Each replica's
base URL must expose the same API paths, including any `/be` reverse-proxy prefix.

## Optional coordinator recovery extension

The baseline API above remains usable with `KV_TXN_RECOVERY=false` (default).
To enable automatic abandonment recovery, implement the protocol in
`transaction-recovery.md` and then enable `KV_TXN_RECOVERY=true` on KV nodes:

- Begin optionally accepts `ownerToken`; new owned records return `ownerToken`
  and `leaseExpiresAtTick`. Retried Begin cannot steal ownership or renew it.
- Decide requires the matching owner for a PENDING owned transaction.
- Add POST `/internal/transactions/renew` with `{txnId, ownerToken}`, returning
  the full record. Terminal records are returned unchanged; they never revive.
- Persist a separate logical lease clock. Begin/Renew grant 30 ticks. The leader
  attempts one Raft tick per second while owned PENDING requests exist. Applying
  a tick atomically journals ABORTED for expired owned records. This is separate
  from the MVCC timestamp counter and pauses without committed ticks/quorum.
- Existing recovery then delivers those explicit aborts and records acks. Late
  commits must fail. Legacy PENDING records are not automatically expired.

The local prototype implements this extension; the Docker owner-process-loss
probe passed for 0/1/2 prepares, late-operation fencing and successful new writes. It
requires a follow-up to the earlier baseline teammate message. No ownership
transfer to a replacement committing coordinator is part of this extension.

## Optional static topology fencing extension

The local overlay enables `KV_TXN_TOPOLOGY_FENCING=true`; its full contract and
limitations are in `transaction-topology.md`. Begin accepts and returns
`participantRanges: [{id,startKey,endKey,replicaIds}, ...]`, covering the complete
participant set without leader IDs. Check them against the current map in the
same committed operation as Begin, before allocating its timestamp. Preserve
the bindings on all record responses; mismatches are rejected, never ignored.

Retained transaction history, including completed/legacy records, pins each
referenced range's boundaries and replica set. The metadata command API must
reject incompatible replace_ranges/set_replicas with HTTP 409, while allowing
leader changes and the same members in a different order. Do not release the
pin just because all participants acknowledged: snapshots and retries remain.

GET `/internal/transactions/topology` reports the pinned IDs and
`onlineChangesSupported:false` for control-plane visibility. It is not a
migration reservation. Keep physical splits/moves disabled for transaction
ranges until storage-side migration/fencing is integrated. The local prototype
does not yet implement those physical APIs.
