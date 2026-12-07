# Static topology fencing for transactions

## Supported boundary

This checkout hosts fixed ranges and fixed Raft voter sets configured at startup.
It has no physical split, replica-movement or state-transfer API. The fence
protects that deployment against inconsistent metadata edits and stale routing;
it does NOT implement online split/move transactions.

The [maintenance migration tool](maintenance-migration.md) preserves this fence:
it exports latest values into a fresh deployment with a new layout/epoch and keeps
old topology/history on the retained source. It does not edit pinned live ranges.

Metadata now rejects structural changes to any range referenced by retained
transaction history, including fully acknowledged COMMITTED and ABORTED records.
Changing a leader hint or reordering the same replica IDs remains allowed.
Changing boundaries, removing/reusing a referenced ID or changing its replica
set is rejected at metadata Raft apply with HTTP 409. An identical range-map
registration remains allowed. History and old MVCC snapshots are retained, so
acks do not release these pins. There is no administrative force/unpin endpoint.

The guard also covers legacy records without descriptor bindings. All structural
metadata changes must pass through the metadata Raft command API. Physical
split/move operations must remain disabled for transaction ranges until a storage
migration and topology-reservation protocol exists; never change physical groups
first and hope that a later metadata update succeeds.

## Optional binding extension

Upgrade all metadata replicas, then enable `KV_TXN_TOPOLOGY_FENCING=true` /
`--txn-topology-fencing` on transaction nodes. The flag defaults to false outside
the local transaction overlay, which enables it. It is independent of owner
leases and requires persistent transaction mode. No protobuf change is needed.

Begin optionally includes a complete `participantRanges` array. Each item is:

```json
{"id":1,"startKey":null,"endKey":"m","replicaIds":[1,2,3]}
```

Empty/null boundaries are unbounded. Every participant ID must occur exactly
once, with positive unique replica IDs. Leader IDs are excluded. Metadata
canonicalizes ordering and checks every descriptor against its current map when
applying Begin, BEFORE allocating a timestamp or creating the record. A stale
binding is HTTP 409. This check and structural-map changes share the same log:
if Begin wins the race, history pins the topology; if the map change wins,
the stale Begin fails. Global map-version changes caused only by leader reporting
do not invalidate physical identity.

New bound records return `participantRanges` on every record response and retain
it through renewals, decisions and acknowledgments. Matching retries return the
original record. Different bindings on an already bound ID are rejected. New
Go clients reject a PENDING Begin response that ignores/drops these fields.
Completed legacy records remain retryable; legacy PENDING records are not
silently upgraded and cannot prepare with fencing enabled. Drain them first,
or let owned records receive their explicit lease-expiry abort and recovery.

## Physical validation

Before routed Begin the coordinator checks metadata boundaries and replica IDs
against its complete configured deployment layout. Default nodes host every range;
explicit static placement can host only a subset. For hosted ranges it also checks
actual stable Raft voters; remote serving participants independently check theirs.
Joint membership and learner transitions are rejected.
Participants independently check the journaled binding before public prepare or
completion. New prepares require bound records when the flag is enabled. Latest
and explicit snapshot reads validate their physical route too.

After the first metadata-validated use, the node synchronously stores the local
range identity in Pebble. Reopening a bound directory with changed range ID,
boundaries or configured replica IDs is rejected. Older directories are not
blindly bound at startup: they are adopted only after metadata/local validation.
Follower replicas that have not served a validated operation may not yet have
this identity marker; their serving path still validates metadata before use.
The initial existing map/data must already be consistent. This is not a repair
or migration mechanism for historical inconsistent topology.

## Read-only control-plane audit

GET `/internal/transactions/topology` uses a quorum barrier and returns:

```json
{"pinnedRangeIds":[1,2],"policy":"retained-history","onlineChangesSupported":false}
```

This is advisory visibility, NOT a reservation or permission to migrate an
unpinned range. Begin may race a later operation. A real online protocol still
needs storage-side fencing, consistent MVCC/intent/outcome transfer, safe ID and
membership transitions, and retry/snapshot history preservation.

## Validation

Metadata tests exercise actual committed map-change rejection, stale Begin,
leader changes, replica-order normalization, completed/legacy pins and restart.
Go tests cover malformed/missing binding responses, participant/local mismatch,
cross-range bound transactions, retries and persistent identity checks.

The ignored Docker suite adds `topology-fencing`, a read-only audit of metadata
pins and live physical descriptors. The owned-abandonment probe now uses bound
records too. The suite never attempts a structural map edit or physical migration
on the user's data. Real online split/move operation is not validated or enabled.

The November 30 Docker run passed the read-only audit (pins [1,2], matching
metadata/physical boundaries and replicas), bound owner-abandonment recovery,
metadata front-endpoint failure and both restart persistence checks. The bank
run had 38 audits, zero violations and zero request errors. Full Go tests/vet and
all 23 Python metadata tests passed. Structural-change rejection remains covered
by state-machine tests, not by mutating the user's live topology.
