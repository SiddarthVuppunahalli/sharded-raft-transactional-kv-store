'use strict';

const sceneCopy = {
  routing: ['Where does your key live?', 'A key selects a range. That range has replicas and an elected leader.', 'The same range is replicated across nodes. Its leader can change without moving the key.'],
  transactions: ['Two shards. One transfer.', 'Move money between ranges and inspect one durable outcome.', 'Follow the selected request through prepare, durable decision and participant completion. Recorded events are slowed for explanation; Raft packets are not captured.'],
  recovery: ['The leader can fail. The data stays.', 'Inject a fault in your terminal, then watch reachability and leadership change.', 'A reachable status endpoint does not prove quorum. Watch for a new leader and confirm an operation succeeds.'],
  mvcc: ['The past is still readable.', 'Hold a timestamp, change the balances, then read both points in time.', 'Old balances are reread from the database at the held timestamp. They are not a screenshot of earlier values.'],
  overview: ['Inside the system.', 'Architecture notes and the boundaries of the demonstration.', ''],
  results: ['Evidence from real experiments.', 'Import recorded runs to discuss throughput, latency and correctness checks.', '']
};
let presentationScene = 'routing';
let presentationRoute = null;
let previousCluster = null;
let previousBalances = null;
const observedActions = new Map();
const observedEvents = [];

function observedEvent(title, detail, kind = '') {
  observedEvents.unshift({ title, detail, kind, time: new Date().toLocaleTimeString() });
  observedEvents.length = Math.min(observedEvents.length, 8);
  const list = $('observed-events'); list.replaceChildren();
  for (const event of observedEvents) {
    const item = element('li', undefined, 'event-' + event.kind);
    item.append(element('span', event.time + ' · observed'), element('strong', event.title), element('span', event.detail));
    list.append(item);
  }
}

function setPresentationScene(name) {
  presentationScene = name;
  $('presentation').setAttribute('data-scene', name);
  if (name === 'overview' || name === 'results') $('extra-scenes').open = true;
  const copy = sceneCopy[name];
  if (copy) {
    $('scene-title').textContent = copy[0];
    $('scene-description').textContent = copy[1];
    $('scene-takeaway').textContent = copy[2];
  }
  if (name === 'routing') {
    $('topology-request').textContent = presentationRoute?.key || $('routing-key').value;
    highlightedRange = presentationRoute ? String(presentationRoute.range.id) : 'all';
  } else {
    highlightedRange = 'all';
    $('topology-request').textContent = name === 'transactions' ? 'Alice ↔ Bob · two ranges' : name === 'mvcc' ? 'Read both accounts at a shared timestamp' : 'Observe nodes and range leadership';
  }
  if (projectCluster) paintPresentationCluster(projectCluster, false);
  if (name === 'transactions') observePresentationActions(history);
  else {
    $('topology-operation-result').textContent = name === 'recovery' ? 'OBSERVING' : 'READ-ONLY VIEW';
    $('topology-operation-result').className = 'origin-label';
  }
}

function presentationRouteObserved(result) {
  presentationRoute = result;
  highlightedRange=String(result.range.id);
  $('topology-request').textContent = result.key;
  $('scene-takeaway').textContent = `${result.key} belongs to Range ${result.range.id}. Metadata points to node ${result.range.leaderId}; the colored replicas below show placement.`;
  observedEvent('Key located in Range ' + result.range.id, result.key + ' · metadata leader hint: node ' + result.range.leaderId);
}

function leaderClaims(data, rangeID) {
  return data.nodes.filter(node => node.reachable && node.ranges?.some(range => String(range.id) === String(rangeID) && range.state === 'StateLeader')).map(node => String(node.id)).sort();
}

function paintPresentationCluster(data, observe = true) {
  const ranges = collectRanges(data);
  const reachable = data.nodes.filter(node => node.reachable).length;
  $('topology-health').textContent = `${reachable}/${data.nodes.length} nodes reachable`;
  $('topology-health').className = 'pill' + (reachable === data.nodes.length && reachable > 0 ? ' good' : '');
  $('cluster-connection').textContent = reachable ? 'Live cluster observations' : 'Cluster observations unavailable';
  const meta = $('topology-metadata'); meta.replaceChildren();
  (data.metadataPeers || []).forEach((peer, i) => {
    const unit = element('div', undefined, 'metadata-unit' + (peer.serving ? '' : ' unavailable'));
    unit.setAttribute('title', peer.url + ' · endpoint check, not metadata leader role');
    unit.append(element('strong', 'M' + (i + 1)), element('span', peer.serving ? 'Serving' : 'Unavailable'));
    meta.append(unit);
  });
  if (!data.metadataPeers?.length) meta.append(element('span', 'No individual metadata endpoint observations', 'hint'));
  const nodes = $('topology-nodes'); nodes.replaceChildren();
  for (const node of data.nodes) {
    const selected = (presentationScene === 'routing' || tourIndex === 1) && presentationRoute && String(node.id) === String(presentationRoute.range.leaderId);
    const card = element('article', undefined, 'topology-node' + (!node.reachable ? ' offline' : '') + (selected ? ' selected' : ''));
    card.setAttribute('data-node-id',String(node.id));
    const heading = element('div', undefined, 'node-heading');
    heading.append(element('strong', 'KV ' + node.id), element('i'));
    card.append(heading, element('span', node.reachable ? 'STATUS REACHABLE' : 'UNREACHABLE', 'node-subtitle'));
    for (const range of ranges) {
      const observation = node.ranges?.find(item => String(item.id) === String(range.id));
      if (!observation && !(range.replicas || []).map(String).includes(String(node.id))) continue;
      const leader = node.reachable && observation?.state === 'StateLeader';
      const other = highlightedRange !== 'all' && highlightedRange !== String(range.id);
      const box = element('div', undefined, `range-unit range-tone-${(Number(range.id) - 1) % 4}` + (leader ? ' is-leader' : '') + (other ? ' dimmed' : ''));
      box.setAttribute('data-range-id',String(range.id));
      let role = !node.reachable || !observation ? 'State unobserved' : observation.state.replace(/^State/, '');
      if (leader && leaderClaims(data, range.id).length > 1) role = 'Leader claim · disputed';
      box.append(element('strong', 'Range ' + range.id), element('span', leader ? '◆ ' + role : role));
      card.append(box);
    }
    nodes.append(card);
  }
  const legend = $('topology-ranges'); legend.replaceChildren();
  ranges.forEach(range => {
    const chip = element('button', 'Range ' + range.id + '  ' + rangeBounds(range), `range-tone-${(Number(range.id) - 1) % 4}`);
    chip.setAttribute('data-trace-range',String(range.id));
    chip.setAttribute('aria-label', 'Highlight Range ' + range.id + ' replicas');
    chip.onclick = () => { highlightedRange = highlightedRange === String(range.id) ? 'all' : String(range.id); paintPresentationCluster(projectCluster, false); };
    legend.append(chip);
  });
  if (observe && previousCluster) {
    data.nodes.forEach(node => {
      const old = previousCluster.nodes.find(item => String(item.id) === String(node.id));
      if (old && old.reachable !== node.reachable) observedEvent('KV ' + node.id + (node.reachable ? ' reachable again' : ' became unreachable'), 'Status RPC observation from the dashboard', node.reachable ? 'good' : 'warning');
    });
    ranges.forEach(range => {
      const before = leaderClaims(previousCluster, range.id), after = leaderClaims(data, range.id);
      if (after.length === 1 && before.length === 1 && before[0] !== after[0]) observedEvent('Range ' + range.id + ' leader changed', 'KV ' + before[0] + ' → KV ' + after[0] + ' · self-reported roles', 'good');
      if (after.length > 1 && before.length <= 1) observedEvent('Conflicting leader claims', 'Range ' + range.id + ': KV ' + after.join(', ') + ' · quorum authority unconfirmed', 'warning');
    });
  } else if (observe && !previousCluster) {
    observedEvent('Cluster observed', `${reachable}/${data.nodes.length} KV nodes reachable · ${ranges.length} ranges`);
  }
  if (observe) previousCluster = data;
  paintTourEvidence();
}

function observePresentationSnapshot(data) {
  if (!data.initialized) return;
  const signature = data.accounts.map(account => account.balance).join('/');
  if (signature !== previousBalances) {
    observedEvent(previousBalances === null ? 'Balances observed' : 'Balances changed', 'Alice ' + data.accounts[0].balance + ' · Bob ' + data.accounts[1].balance + ' · total ' + data.total, data.invariantOK ? 'good' : 'warning');
    previousBalances = signature;
  }
}

function observePresentationActions(actions) {
  const activeIDs = new Set(actions.map(action => action.id));
  for (const id of observedActions.keys()) if (!activeIDs.has(id)) observedActions.delete(id);
  const current = actions.find(action => action.id === selected);
  if (current && (presentationScene === 'transactions' || tourIndex === 2)) {
    const count = current.record?.participants?.length || 0;
    const acks = current.record?.acknowledged?.length || 0;
    $('topology-operation-result').textContent = current.status + (count ? ` · ${acks}/${count} ack` : '');
    $('topology-operation-result').className = 'origin-label' + (current.status === 'COMMITTED' ? ' confirmed' : ['UNKNOWN','PENDING'].includes(current.status) ? ' uncertain' : '');
  }
  for (const action of [...actions].reverse()) {
    const acks = action.record?.acknowledged?.length || 0;
    const count = action.record?.participants?.length || 0;
    const state = action.status + '/' + acks;
    const old = observedActions.get(action.id);
    if (state === old) continue;
    observedActions.set(action.id, state);
    let detail = action.id;
    if (count) detail += ` · ${acks}/${count} ranges acknowledged`;
    let title = action.status === 'SUBMITTED' ? action.label + ' submitted' : action.status === 'COMMITTED' ? 'Commit confirmed' : action.status === 'ABORTED' ? 'Abort confirmed' : action.status === 'UNKNOWN' ? 'Outcome not yet confirmed' : action.status === 'REJECTED' ? 'Request rejected' : 'Transaction pending';
    if (old && old.startsWith(action.status + '/') && count && acks > 0) title = 'Participant acknowledgments observed';
    observedEvent(title, detail, action.status === 'COMMITTED' ? 'good' : ['UNKNOWN', 'REJECTED'].includes(action.status) ? 'warning' : '');
  }
}

function presentationClusterUnavailable() {
  $('topology-health').textContent = 'Previous observations · stale';
  $('topology-health').className = 'pill';
  $('cluster-connection').textContent = 'Cluster refresh unavailable';
  projectCluster=null;paintTourEvidence();
}

// Saved browser history is not a new protocol event. Seed it without replaying.
history.forEach(action => observedActions.set(action.id, action.status + '/' + (action.record?.acknowledged?.length || 0)));
setPresentationScene('routing');
if (projectCluster) paintPresentationCluster(projectCluster);
if (snapshot) observePresentationSnapshot(snapshot);

// Open with the business outcome; navigation never submits a request.
tourIndex=0;paintTour();
