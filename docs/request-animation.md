# Request animation

The Move money scene captures events emitted by the real coordinator and range
participants for the selected `viz-...` request. Moving dots and highlights replay
those observations slowly enough to explain a transaction. Playback controls do
not delay, pause or resubmit the database operation.

## Activate on the existing local cluster

Build the KV and visualizer images, then recreate the three KV containers
and UI. This briefly interrupts KV service; persistent
volumes and the running metadata services are retained. Run from the repository:

```powershell
$demoCompose = @('-f', 'docker-compose.yml', '-f', 'deploy/docker-compose.transactions.yml', '-f', 'deploy/docker-compose.visualizer.yml')
docker compose @demoCompose build kv1 visualizer
docker compose @demoCompose up -d --no-deps --force-recreate kv1 kv2 kv3 visualizer
```

The three KV services share the image built by `kv1`. For a fresh deployment,
follow [transaction deployment](transaction-deployment.md) first, including range
registration. Open <http://localhost:8090> and reload the browser after rebuilding.

1. Select **Move money**. Initialize the two demo accounts if necessary.
2. Transfer 10. Capture starts before submission; the operation can finish while
   playback is still showing prepare events. Check **3/3 configured trace endpoints
   available**, COMMITTED, 2/2 acknowledgments and a conserved total of 200.
3. Use **Pause**, **Step**, **Replay** and the speed selector to inspect the recorded request.
   Replay submits no new transaction. **Watch selected request** loads retained
   events for an older request selected in this tab's history.
4. Expand **Try a stale-write conflict**, then **Show stale-write conflict**.
   The first guarded transfer commits; the stale second request aborts. Playback
   follows the selected abort, including cleanup and journal acknowledgments.
5. Expand **Captured event log & scope** for the emitting node, local sequence and
   source timestamp of each played event.

## What each observation establishes

| Event | Meaning |
|---|---|
| Coordinator received | A KV process accepted the validated public transaction request |
| Begin confirmed | The metadata journal returned the transaction record |
| Prepare requested / received | The coordinator called a participant; the recorded KV process received that call |
| Durable prepare confirmed | The participant's Raft proposal returned after local committed application |
| Prepare confirmed | The coordinator received a successful participant response |
| Decision requested | The coordinator requested COMMITTED or ABORTED; this alone is not a durable decision |
| Durable decision confirmed | An authoritative terminal journal record is available to the coordinator |
| Finish requested / received / applied | The decision is delivered to a participant and its finish proposal successfully applies |
| Acknowledgment confirmed | The journal accepted acknowledgment of that participant's successful finish |
| Unconfirmed | The corresponding call failed or timed out; no success is inferred |
| Recovery redelivering | A recovery worker is delivering an existing durable terminal decision |

Arrows depict the logical operation associated with the event, not individual
captured network packets. A prepare/finish request first points to its logical
range; the receive event identifies the actual receiving KV process. Metadata is
shown as a logical group: these events do not identify its Raft leader. Followers'
AppendEntries, vote messages and snapshot catch-up packets are not instrumented.
At durable prepare and finish events, the UI illustrates fan-out from the recorded
participant to the range's currently displayed replicas. The successful proposal
confirms a majority commit, but the paths and individual follower acknowledgments
are not recorded. The live topology can differ from the topology at event time.
Cross-node ordering uses source timestamps as a best effort, with local sequences
preserved; clocks are not assumed synchronized. Late events are sorted among the
unplayed events without rewinding playback.

The topology is live while the event log is recorded. Leader changes after capture
can therefore change the diagram under a replay. Pause playback to inspect an event,
and use the event's recorded node/range identifiers when explaining it.

## Configuration and bounds

The adapter's `--node-http-urls` defaults to
`http://localhost:8081,http://localhost:8082,http://localhost:8083`. Compose uses
private `kv1:8080`, `kv2:8080`, `kv3:8080` addresses. For Azure, configure reachable
private KV HTTP bases on the visualizer host; do not expose the management ports
publicly. Source URLs are server configuration, never browser-supplied query inputs.

The private KV endpoint `GET /_debug/transactions/events?id=viz-...` exposes only
bounded demo observations. It does not include keys, values, payloads or coordinator
owner tokens. Only IDs matching `viz-[a-zA-Z0-9-]{1,110}` are retained. Existing
non-demo workloads do not accumulate trace events.

Each KV process retains 2,048 volatile events; restart clears its buffer and changes
its identity. The browser retains at most 256 events per selected request. The
adapter polls every 400 ms with bounded source timeouts and permits 16 simultaneous
streams. SSE connections roll over after 20 seconds and reconnect automatically;
boot identity plus sequence deduplicates replay. A capture stops after two minutes,
but its buffered playback remains available. Reload loses browser playback;
**Watch selected request** can recover only events still retained on reachable nodes.

Unavailable endpoints, a source restart, buffer rotation or capture limits are
labeled as potentially partial evidence. The UI does not replace missing events
with a simulated successful protocol. An empty capture with unavailable sources
usually means old KV images or incorrect HTTP addresses.

## Verification scope

December 7: an isolated persistent three-KV cluster with one metadata process was
used for browser rehearsal. Range 1's leader was KV1 and Range 2's leader KV3.
Initialization and a transfer produced real prepare/finish events on both leaders,
COMMITTED and 2/2 acknowledgments. A stale-write request produced ABORTED and 2/2
cleanup acknowledgments; the preceding guarded transfer left balances 80/120,
total 200. Pause, step and replay were exercised without resubmitting mutations.
That check covered local instrumentation with one metadata process. It did not
test three-replica metadata failover, cloud operation or exhaustive recovery.

Checks include the real two-range public transaction fixture, trace buffer and
journal error/recovery cases, SSE source handling, and JavaScript playback controls.

That run passed tests in `./transactions`, `./server` and
`./cmd/kvvisualizer`, plus the dependency-free JavaScript checks. The rebuilt
UI was checked for clean replay reset, one-event stepping and a healthy SSE
reconnect. Captured commit/abort events were saved with the isolated local run.
