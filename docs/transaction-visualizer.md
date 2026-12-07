# Project visualizer

A scene-based local demo for the distributed KV project. Plain HTML/CSS/JavaScript is
embedded in `cmd/kvvisualizer`; a Go HTTP adapter calls existing gRPC and metadata
APIs. No frontend build or npm install is required. Request animation adds
bounded in-memory observations to the coordinator and participant paths. Snapshot handles are a bounded in-memory convenience, not stored data.

| View | Data and interaction |
|---|---|
| Locate a key | Live lookup highlights a range's replicas and metadata leader hint on the adjacent topology |
| Move money | Two-account transfers, conserved total, durable decisions and participant acknowledgments; optional stale-write conflict and identical-request retry |
| Lose a leader | External terminal fault recipes next to live node roles; optional restart/balance verification |
| Read the past | Hold a timestamp, make a transfer, and reread both historical and current values from the database |
| Shared topology | Client, configured metadata endpoints and KV range replicas; consistent range colors and self-reported leader roles |
| Request playback | Real correlated 2PC events, moving indicators, pause/step/replay and source availability; see [request animation](request-animation.md) |
| Observed events | Latest eight browser observations: reachability/leader changes, balances, requests, decisions and acknowledgments |
| Reference & results | Architecture explanation and browser-local import of recorded benchmark JSON |
| Expandable diagnostics | Terms, committed/applied indexes, endpoint URLs, raw metadata and transaction records |

The topology stays beside the active experiment on desktop, and stacks above it
on smaller screens. Links describe logical placement/coordination, not captured
network messages. Metadata boxes represent configured endpoints and their lookup
checks; they do not assert metadata Raft leader roles or infer unconfigured peers.
The browser observation strip uses observation times. Five-second polling can miss brief
intermediate states; the timeline is not a complete protocol trace. Events are
browser-local and are cleared on reload; restored request history is not replayed
as new protocol events. A reported commit is shown separately from acknowledgment
completion, and unknown outcomes remain unknown until resolved.

The external [maintenance workflow](maintenance-migration.md) creates a new deployment
with split boundaries and different physical placements. This UI can observe that
deployment after reconnecting. Online physical splits/moves and individual Raft
packet capture are not implemented. The separate request playback uses instrumented
2PC events; its arrows represent logical operations, not packet capture. Unavailable capabilities, explanatory diagrams, live observations and
recorded measurements are labeled separately.

## Start alongside the existing cluster

Use the registered transaction cluster from `transaction-deployment.md`. Start
only the visualizer service if KV images already contain the tracing changes.
For first-time animation activation, use the [KV and UI rebuild steps](request-animation.md).
Otherwise, without recreating the six database containers:

```powershell
docker compose -f docker-compose.yml -f deploy/docker-compose.transactions.yml -f deploy/docker-compose.visualizer.yml up -d --no-deps --build visualizer
```

Open <http://localhost:8090>. The visualizer container can reach all three
metadata replicas on the private network and is published only on host loopback.
It does not mount database volumes or the Docker socket. No node is stopped by
the UI. The service runs as an unprivileged user.

To stop only the visualizer:

```powershell
docker compose -f docker-compose.yml -f deploy/docker-compose.transactions.yml -f deploy/docker-compose.visualizer.yml stop visualizer
```

If starting the database from scratch, first follow the deployment guide to build,
start and register the two ranges. Starting the UI does not register ranges.

## Run directly with Go

With the existing cluster ports available on the same host:

```powershell
go run ./cmd/kvvisualizer
```

Defaults: `127.0.0.1:8090`, gRPC peers `localhost:7001,localhost:7002,localhost:7003`,
metadata `http://localhost:18080`. Flags: `--listen`, `--addrs`, `--metadata-urls`,
`--node-http-urls` (KV management endpoints for tracing),
`--attempt-timeout` (default `5s`, shared by public gRPC calls and snapshot reads).
Compose passes `${KV_ATTEMPT_TIMEOUT:-5s}` to the visualizer. API requests retain
a 22-second overall budget; browser requests wait up to 25 seconds. Short cluster
status probes remain separate so dashboard polling does not wait behind writes.
Node addresses must be ordered by node ID. The metadata URL list must refer to
replicas of the same cluster. In direct mode, losing the only published metadata
endpoint prevents journal/topology inspection even if gRPC operations still work;
use the container mode to demonstrate metadata endpoint failover.

## Presentation and exploration

The default entry point is a four-presenter walkthrough: **Make a transfer**,
**Follow the request**, **Survive a failure**, **Verify the outcome**. The shared
topology stays mounted. Next/Previous and numbered step buttons preserve the
selected request, trace playback and held snapshot without performing operations.
The evidence strip reports actual balances, selected decision/acknowledgments,
held timestamp and KV endpoint reachability; it does not certify a fault or recovery.

See the complete [four-person script and rehearsal checklist](live-demo-script.md).

1. Transfer 10 from initialized 100/100 balances. Show 90/110 and the durable outcome.
2. Replay the same request and look up both keys to explain placement and 2PC.
3. Capture a before-snapshot, stop one rehearsed VM externally, then manually
   transfer 5 through survivors. Restore the VM externally. Local Docker recipes
   are expandable and explicitly distinguished from Azure machine controls.
4. Re-read the held timestamp and current values. With no other writers, expect
   historical 90/110 versus current 85/115, total 200. Inspect the latest decision.

**Explore features** reveals the original tabs for conflicts, routing, restart
checks, maintenance boundaries and recorded evaluation. Technical diagnostics are expandable; speaker cues remain in the separate script. Returning to the presentation does not reset data.
Keep the public UI on a surviving host and rehearse against the actual cloud layout.

Optional supporting evidence: open **Reference & results** for architecture notes
and recorded evaluation. Import actual benchmark JSON and compare equivalent
configurations. These measurements are recorded experiments, not live counters
or freshly run audits. Expand **Inspect raw replica state & metadata endpoints**
when explaining Raft terms and indexes. The main presentation can stay focused
on operation, placement, decision and result.

The partition/delay recipes use the existing `faults/` scripts, Bash and the
checked-in three-node Compose network layout. They are displayed, never executed
by the visualizer. Keep a majority available, run faults only on your demo cluster
and heal/restore every affected node afterward. A generic node kill does not
establish a precise coordinator crash window. The validated four-window suite and
cold backup/restore gate remain separate supporting evidence.

Live refresh polls every five seconds while the page is visible. It reads both
balances and checks cluster reachability and incomplete journal records. Disable
it to pause polling. Every snapshot uses the real public transaction API and
therefore creates a retained read-only journal record; close the page after the
demo. This is a presentation tool rather than a long-running monitoring system.

## Interpreting the display

- A fast transaction can appear immediately COMMITTED while its independently
  slowed request playback still shows prepares. The animation uses observed
  events and does not invent missing votes or packet traffic.
- COMMITTED means the journal decision exists; acknowledgments separately show
  durable participant completion. ABORTED is displayed only after an explicit
  transaction response or journal observation.
- An RPC/HTTP timeout is UNKNOWN. New mutations are disabled while a displayed
  request is unresolved. **Retry identical request** preserves the original ID,
  expected balances, amount and direction, including across a browser reload in
  the same tab. The adapter never recalculates a retry from newer balances.
- A failed journal refresh leaves its previous decision visible with a stale
  observation message. Failed snapshot refresh leaves old balances labeled stale
  and disables transfers. Unavailability is never shown as a zero balance.
- Node reachability is measured from the adapter; it is not a Docker health check.
  Account leader hints come from metadata and may lag an election. The node cards
  separately show locally reported leadership.
- Recent history contains the last 12 mutations initiated by this browser tab,
  not all cluster transactions. Session history is for display/retry convenience;
  the replicated journal remains authoritative.

The transaction demo maintains integer balances totaling 200 on two fixed account
keys (`b-viz-alice`, `x-viz-bob`). Resets write only those keys. Routing lookups may
inspect other keys without modifying them. Snapshot capture/comparison reads
only the two demo keys and allocates timestamps through metadata.

Held snapshots use opaque server-side handles, expire after 15 minutes, and are
limited to the latest 16 captures. Adapter restart invalidates handles. Reads
revalidate physical range identities, permit leader changes, and fail if topology
changed. They demonstrate version retention, not backup creation or serializability.

Benchmark files are read locally in the browser (up to 12 files, 2 MiB each). No
server filesystem path is accepted and no uploaded content is sent to the cluster.
No benchmark is launched by the UI. Missing measurements are not shown as zero.
Bank completed-attempt counts may include aborts/no-ops and are not committed
transfer counts. Correctness labels are reported source values, not a new audit.

## Submission boundary

Rehearse every chosen scene against the actual cluster in a browser before
recording. Passing adapter/JavaScript tests does not establish browser rendering,
Docker image startup or a final integrated end-to-end pass. The visualizer adds
observability and explanations; it does not finish missing physical migration,
metadata consensus instrumentation or final performance evaluation requirements.

## Checks

```powershell
go test ./cmd/kvvisualizer -count=1 -timeout=60s
go vet ./cmd/kvvisualizer
node --check cmd/kvvisualizer/web/app.js
node --check cmd/kvvisualizer/web/project.js
node --check cmd/kvvisualizer/web/presentation.js
node --check cmd/kvvisualizer/web/trace.js
node --test cmd/kvvisualizer/benchmark_test.cjs cmd/kvvisualizer/frontend_test.cjs cmd/kvvisualizer/trace_test.cjs
```

Adapter tests cover one-snapshot account reads, missing keys versus outages,
unchanged retry payloads after lost replies, balance guards, malformed writes,
reset scope, unavailable journal/node observations and embedded assets. These
tests also cover held timestamp rereads, topology mismatch/expiration, exact Raft
indexes and metadata probe failures. Dependency-free JavaScript checks cover
benchmark parsing and frontend interactions with a DOM fixture; they do not
render CSS or substitute for a real-cluster browser rehearsal.

December 7 local browser check: routing, a held snapshot, a one-unit transfer,
COMMITTED plus 2/2 acknowledgments, and actual old/current reads were verified
against the running cluster. Held balances were 70/130 while the latest read was
69/131; a reverse transfer restored the original 70/130, total 200. The recovery
scene's controls were inspected without injecting another fault. Seven JavaScript
tests and selected Go adapter/MVCC/embedded-asset tests passed. Cloud layout,
metadata endpoint failover and fault-scene rendering still require rehearsal on
the deployed topology.

The subsequent [request animation rehearsal](request-animation.md) checked real
cross-node commit and abort playback on an isolated three-KV cluster. This adds
protocol observations beyond the five-second browser observation strip.
