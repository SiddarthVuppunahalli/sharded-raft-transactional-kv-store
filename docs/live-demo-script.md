# Four-person live presentation

Target: 12 minutes, leaving room inside the 10-15 minute slot. Open the public
URL, with no slide deck required. The visualizer defaults to Presentation mode.
The four numbered steps match the speakers below. Keep this script separately for speaker cues and handoffs. Use **Explore features** during questions.

## Before taking the stage

- Verify the public URL from a second device. Localhost is not an acceptable deployment.
- Confirm the UI is connected to the intended cloud cluster. Do not describe local
  evidence as Azure evidence. Check all configured metadata and KV endpoints.
- Keep the visualizer on a surviving host, configured to use surviving metadata
  endpoints. Prepare an external terminal or Azure Cloud Shell with the team's
  rehearsed stop/start commands for one VM. Identify its current range leader roles.
- Initialize the two demo accounts to 100 each before presenting. Initialization
  writes only those account keys. Ensure no benchmarks or other demo writers run.
- Have the failure operator and the screen operator agreed in advance. VM stop is
  machine unavailability through an orderly stop; Docker kill is a process crash.
  Name the fault actually performed. The UI cannot infer its cause.
- The sample balance sequence assumes no other writers: 100/100 -> 90/110 ->
  capture -> transfer 5 during the outage -> 85/115 -> compare. Use actual displayed
  values if the sequence changes. Never reset after capturing the before-view.
- Keep an honestly labeled recording/evidence fallback ready. A timed-out request
  is not an abort; use identical-request retry or journal inspection to resolve it.

## Presenter 1 | 0:00-3:00 | Make a transfer

Screen: step 1, **Make a transfer**. Point to the public URL and accounts.

"A transfer should never take money from Alice without giving it to Bob. That
becomes harder when their account records belong to different shards and a
machine can fail halfway through.

We built a sharded, replicated key-value store with cross-range transactions.
This banking view makes those guarantees visible. This is our public deployment
at [URL], connected to [verified deployment description].

Alice starts with 100, Bob with 100, and the total is 200. Let's transfer 10."

Action: confirm Alice-to-Bob and amount 10; click **Transfer funds**. Wait for the
real result. Point to 90/110, total 200, COMMITTED and 2/2 acknowledgments.

"The durable decision and participant completion are separate observations. The
journal says COMMITTED, and both participating ranges acknowledged completion."

"My contribution was [actual implementation contribution]."

Handoff: "We've seen the outcome. [Name] will follow this same request through
the system." Click **Next: follow the request**.

## Presenter 2 | 3:00-6:00 | Follow the request

Screen: step 2, **Follow the request**. The selected transaction and its recorded
playback are preserved. If needed, click **Watch selected request** to load events
still in the node buffers. Pause/replay/step; do not submit a second transfer.

"The transaction is already complete. We're slowing down recorded service events
so you can follow the work. These are real coordinator and participant observations,
not individual captured Raft packets."

Action: highlight prepare, durable decision and acknowledgment events. Use
**Trace routing** first for `b-viz-alice`, then `x-viz-bob`.

"Metadata maps Alice and Bob to different ranges. Each range has an independent
Raft group: sharding divides data ownership, while replication keeps multiple
copies. A leader needs a majority to commit a range's changes.

Raft alone does not make an operation across two independent ranges atomic.
Two-phase commit coordinates those participants, and replicated metadata stores
the durable transaction decision. Recovery consults that decision and completes
delivery. A request to commit is not itself proof of a durable commit."

Use the **One transfer, two coordination levels** explanation beside the topology.
For Azure, describe one KV and one metadata process per VM only after deployment
verification. Do not claim metadata leader identity from an endpoint's Serving label.

"My contribution was [actual implementation contribution]."

Handoff: "[Name] will remove a machine and test the surviving deployment."
Click **Next: survive a failure**.

## Presenter 3 | 6:00-9:00 | Survive a failure

Screen: step 3. The snapshot controls appear first, followed by fault guidance
and the existing transfer controls. Snapshot capture is explicit, not automatic.

"First I'm holding a read timestamp while the balances are 90 and 110. We'll
return to this earlier view after another transfer."

Action: click **Capture snapshot** and verify a held timestamp is displayed.
Identify a VM hosting a current range leader. Run the prepared VM stop externally.
Keep the visualizer running on a different host. The expandable local Docker
recipes are only for local rehearsal, not Azure VM commands.

"We're making one VM unavailable, removing the processes hosted there. The UI
reports endpoint reachability and self-reported range leadership; it doesn't
execute the fault or prove what caused an endpoint to disappear.

With three replicas per group, two surviving replicas can still form a majority.
An election or a timed-out call can take time. A timeout means we don't yet know
the request's result; it does not mean the system has safely aborted it."

Action: observe the unavailable node and surviving leadership. Manually set the
transfer amount to **5**, then click **Transfer funds**. Show its actual outcome.
If unresolved, inspect/retry the identical request; do not issue a new transfer.

"The surviving deployment completed the transfer. The balances are 85 and 115,
with total 200. The decision and acknowledgments are recorded separately."

Action: start restoring the VM externally. Allow 30-45 seconds in the rehearsal
budget for failure/recovery; cloud behavior must be measured separately.

"Starting the VM does not prove replica catch-up. Reachability, leadership,
replication progress and successful operations are different checks."

"My contribution was [actual implementation contribution]."

Handoff: "[Name] will now compare our earlier consistent view with the current data."
Click **Next: verify the outcome**.

## Presenter 4 | 9:00-12:00 | Verify the outcome

Screen: step 4. The held snapshot and latest transaction inspector are retained.
Click **Re-read old + latest**.

"We captured a timestamp before the failure demonstration. We're now reading
both accounts again from the database at that timestamp, alongside a current read.

The old view returns 90 and 110; the latest returns 85 and 115. These historical
values come from retained MVCC versions, not from replaying a browser screenshot.
That lets readers obtain a consistent earlier view while later writes change data."

Point to the current total and latest transaction decision/acknowledgments.
Explain what was actually observed. If the VM is still booting, do not claim it
has caught up or that persistence was proven by the historical reread.

"Our earlier local bank clean and chaos runs recorded 33 audits with zero balance
violations. The chaos run also had transient timeouts, so correctness and
availability are reported separately. Those measurements are local evidence,
not a substitute for validating this cloud deployment.

Our target is snapshot isolation, not cross-range serializability. Coordination
adds latency, retained history needs a cleanup policy, and range migration uses
maintenance mode with clients paused."

Security: describe only verified controls, such as private peer networking,
restricted administrative access, or HTTPS. Do not claim public-demo hardening
just because the local Compose UI is bound to loopback.

"My contribution was [actual implementation contribution]."

Close: "We demonstrated a cross-shard transfer, operation through a surviving
majority, and a consistent historical read. Applications get a durable decision
and a defined recovery path when part of the system becomes unavailable."

## Questions and fallback

Use **Finish / explore** for feature tabs and raw diagnostics. Each teammate
answers questions about their own contribution first. Be ready to explain why
Raft alone is insufficient across shards, where decisions are stored, and why
COMMITTED does not imply all acknowledgments have arrived.

If the fault demonstration stalls, show the actual UNKNOWN/unavailable state,
restore the VM and identify the missing observation. Switch to clearly labeled
recorded evidence if necessary. Do not advance the narrative as though navigation
established a fault, successful transaction or recovery.

Navigation never submits transfers, captures snapshots or stops machines. Request
selection and held snapshots survive step changes within the current loaded page;
reload loses the held server-side handle in the browser, and handles expire after
15 minutes or an adapter restart. Capture again before repeating the fault scene.

Implementation checks: all visualizer Go tests and 13 JavaScript checks passed.
A browser layout/navigation check traversed all four steps and the exploration
fallback against the reachable local cluster without submitting transfers or
injecting faults. The complete Azure fault sequence still needs rehearsal.
