'use strict';

let projectCluster = null;
let highlightedRange = 'all';
let heldSnapshot = null;
let snapshotBusy = false;
let persistenceBaseline = null;
let importedResults = [];
let tourIndex = -1;

function switchTab(name, focus = false, fromTour = false) {
  if (!fromTour && tourIndex >= 0) {
    tourIndex = -1;
    paintTour();
  }
  const button = $('tab-' + name);
  if (!button) return;
  document.querySelectorAll('[data-tab]').forEach(tab => {
    const active = tab.dataset.tab === name;
    tab.setAttribute('aria-selected', String(active));
    tab.tabIndex = active ? 0 : -1;
    $('view-' + tab.dataset.tab).hidden = !active;
  });
  if (focus) button.focus();
  if (typeof setPresentationScene === 'function') setPresentationScene(name);
}
document.querySelectorAll('[data-tab]').forEach((tab, index, tabs) => {
  tab.onclick = () => switchTab(tab.dataset.tab);
  tab.onkeydown = event => {
    let next;
    if (event.key === 'ArrowRight') next = (index + 1) % tabs.length;
    if (event.key === 'ArrowLeft') next = (index - 1 + tabs.length) % tabs.length;
    if (event.key === 'Home') next = 0;
    if (event.key === 'End') next = tabs.length - 1;
    if (next !== undefined) { event.preventDefault(); switchTab(tabs[next].dataset.tab, true); }
  };
});
document.querySelectorAll('[data-go-tab]').forEach(button => {
  button.onclick = () => { switchTab(button.dataset.goTab, true); $('view-' + button.dataset.goTab).scrollIntoView({ block: 'start' }); };
});

function rangeBounds(range) { return `[${range.startKey || '-infinity'}, ${range.endKey || '+infinity'})`; }
function collectRanges(data) {
  const ranges = new Map();
  for (const node of data.nodes) for (const range of node.ranges || []) ranges.set(String(range.id), range);
  for (const route of data.routes) if (route.range) ranges.set(String(route.range.id), { ...route.range, replicas: route.range.replicaIds });
  return [...ranges.values()].sort((a, b) => a.id - b.id);
}
function paintProjectCluster(data) {
  projectCluster = data;
  const ranges = collectRanges(data);
  const filter = $('range-filter');
  filter.replaceChildren(new Option('All ranges', 'all'), ...ranges.map(range => new Option('Range ' + range.id, String(range.id))));
  if (!ranges.some(range => String(range.id) === highlightedRange)) highlightedRange = 'all';
  filter.value = highlightedRange;
  const legend = $('range-legend');
  legend.replaceChildren();
  ranges.forEach(range => {
    const chip = element('button', `Range ${range.id}  ${rangeBounds(range)}`, 'range-chip' + (highlightedRange === String(range.id) ? ' active' : ''));
    chip.onclick = () => { highlightedRange = String(range.id); paintProjectCluster(projectCluster); };
    legend.append(chip);
  });
  const parent = $('nodes');
  parent.replaceChildren();
  for (const node of data.nodes) {
    const card = element('article', undefined, 'node');
    const title = element('div', undefined, 'node-title');
    title.append(element('span', 'KV node ' + node.id), element('span', undefined, 'node-dot' + (node.reachable ? '' : ' down')));
    card.append(title, element('span', node.address, 'mono'), element('p', node.reachable ? 'Status RPC reachable' : 'Status RPC unavailable', 'muted'));
    const replicas = node.reachable ? [...(node.ranges || [])].sort((a, b) => a.id - b.id) : ranges.filter(range => range.replicas?.includes(node.id)).map(range => ({ ...range, state: 'Unobserved', term: '-', commitIndex: '-', appliedIndex: '-' }));
    for (const range of replicas) {
      const leader = range.state === 'StateLeader';
      const dimmed = highlightedRange !== 'all' && highlightedRange !== String(range.id);
      const replica = element('div', undefined, 'replica' + (leader ? ' leader' : '') + (dimmed ? ' dimmed' : ''));
      const heading = element('div', undefined, 'replica-title');
      heading.append(element('strong', 'Range ' + range.id), element('span', range.state.replace(/^State/, ''), 'pill' + (leader ? ' good' : '')));
      const indexes = element('div', undefined, 'replica-indexes');
      for (const [label, value] of [['Term', range.term], ['Committed', range.commitIndex], ['Applied', range.appliedIndex]]) {
        const cell = element('span', label); cell.append(element('strong', value ?? '-')); indexes.append(cell);
      }
      replica.append(heading, indexes);
      if (!node.reachable) replica.append(element('p', 'Placement from known descriptors; local state unavailable.', 'hint'));
      card.append(replica);
    }
    if (!replicas.length) card.append(element('p', 'No replica state observed.', 'hint'));
    parent.append(card);
  }
  for (const range of ranges) {
    const claims = data.nodes.filter(node => node.reachable && node.ranges?.some(r => r.id === range.id && r.state === 'StateLeader'));
    if (claims.length > 1) parent.append(element('p', `Range ${range.id}: multiple nodes reported leadership during this collection. These observations do not prove quorum authority.`, 'project-warning'));
  }
  const peers = $('metadata-peers');
  peers.replaceChildren();
  for (const peer of data.metadataPeers || []) {
    const box = element('div', undefined, 'metadata-peer');
    box.append(element('span', peer.url, 'mono'), element('span', peer.serving ? 'Serving metadata reads' : 'Lookup unavailable', 'pill' + (peer.serving ? ' good' : '')));
    peers.append(box);
  }
  if (!data.metadataPeers?.length) peers.append(element('p', 'No individual endpoint probes configured.', 'hint'));
  const selectedNode = $('fault-node').value;
  $('fault-node').replaceChildren(...data.nodes.map(node => new Option('kv' + node.id, String(node.id))));
  if (data.nodes.some(node => String(node.id) === selectedNode)) $('fault-node').value = selectedNode;
  updateFaultCommands();
  if (typeof paintPresentationCluster === 'function') paintPresentationCluster(data);
}
$('range-filter').onchange = () => { highlightedRange = $('range-filter').value; if (projectCluster) paintProjectCluster(projectCluster); };
function updateFaultCommands() {
  const id = $('fault-node').value;
  const kind = $('fault-type').value;
  const command = kind === 'partition' ? `bash faults/partition.sh isolate kv${id}\n\n# Heal all affected KV peers:\nbash faults/heal.sh` : kind === 'delay' ? `bash faults/delay.sh kv${id} 100ms\n\n# Remove injected network faults:\nbash faults/heal.sh` : `docker kill kv${id}\n\n# After observing failover, restore the same container:\ndocker start kv${id}`;
  $('fault-commands').textContent = command;
}
$('fault-node').onchange = updateFaultCommands;
$('fault-type').onchange = updateFaultCommands;

$('routing-form').onsubmit = async event => {
  event.preventDefault();
  $('lookup-button').disabled = true;
  $('routing-message').textContent = 'Looking up the key in replicated metadata...';
  try {
    const result = await api('/api/lookup?key=' + encodeURIComponent($('routing-key').value));
    const trace = $('route-trace'); trace.replaceChildren(); trace.hidden = false;
    for (const [label, value, detail] of [
      ['KEY', result.key, 'Read-only routing lookup; no account value is changed.'],
      ['RANGE', 'Range ' + result.range.id, rangeBounds(result.range)],
      ['LEADER HINT', 'Node ' + result.range.leaderId, 'Replicas: ' + result.range.replicaIds.join(', ')]
    ]) {
      const card = element('div', undefined, 'trace-card');
      card.append(element('small', label), element('strong', value), element('p', detail)); trace.append(card);
    }
    $('routing-json').hidden = false;
    $('routing-json').textContent = JSON.stringify(result, null, 2);
    $('routing-message').textContent = `Metadata version ${result.version}, observed ${stamp(result.observedAt)}. Leader hints may lag an election.`;
    highlightedRange = String(result.range.id);
    if (typeof presentationRouteObserved === 'function') presentationRouteObserved(result);
    if (projectCluster) paintProjectCluster(projectCluster);
  } catch (error) {
    $('route-trace').hidden = true; $('routing-json').hidden = true;
    $('routing-message').textContent = 'Lookup unavailable: ' + error.message;
  } finally { $('lookup-button').disabled = false; }
};

function updateProjectButtons() {
  if (!heldSnapshot && !snapshotBusy && snapshot?.initialized && $('mvcc-message').textContent.startsWith('Initialize the accounts')) {
    $('mvcc-message').textContent='Ready. Capture a snapshot before the external fault or next transfer.';
  }
  if (typeof paintTourEvidence === 'function') paintTourEvidence();
  const unresolved = history.some(action => ['SUBMITTED', 'UNKNOWN', 'PENDING'].includes(action.status));
  $('snapshot-capture').disabled = snapshotBusy || busy || unresolved || !snapshot?.initialized;
  $('snapshot-compare').disabled = snapshotBusy || busy || !heldSnapshot;
  $('baseline-capture').disabled = busy || !snapshot?.initialized;
  $('baseline-verify').disabled = busy || !persistenceBaseline;
}
function displaySnapshotValues(old, latest) {
  const body = $('snapshot-values'); body.replaceChildren();
  old.forEach((value, i) => {
    const row = element('tr');
    const a = value.found ? value.value : '(absent)';
    const b = latest ? (latest[i].found ? latest[i].value : '(absent)') : 'Not compared';
    row.append(element('td', value.key, 'mono'), element('td', a), element('td', b, latest && a !== b ? 'snapshot-changed' : ''));
    body.append(row);
  });
}
$('snapshot-capture').onclick = async () => {
  snapshotBusy = true; updateProjectButtons();
  $('mvcc-message').textContent = 'Allocating a timestamp and reading both ranges...';
  try {
    heldSnapshot = await api('/api/snapshots', { method: 'POST', headers: { 'Content-Type': 'application/json' }, body: '{}' });
    $('held-timestamp').textContent = heldSnapshot.timestamp;
    $('latest-timestamp').textContent = 'Not compared';
    displaySnapshotValues(heldSnapshot.values);
    $('mvcc-message').textContent = 'Captured. Make a transfer, return here, then re-read old + latest. The held timestamp will stay fixed.';
  } catch (error) { $('mvcc-message').textContent = 'Capture failed: ' + error.message; }
  finally { snapshotBusy = false; updateProjectButtons(); }
};
$('snapshot-compare').onclick = async () => {
  if (!heldSnapshot) return;
  snapshotBusy = true; updateProjectButtons();
  $('mvcc-message').textContent = 'Re-reading the old snapshot and a newly issued timestamp...';
  try {
    const result = await api('/api/snapshots/' + encodeURIComponent(heldSnapshot.id));
    $('held-timestamp').textContent = result.snapshotTimestamp;
    $('latest-timestamp').textContent = result.latestTimestamp;
    displaySnapshotValues(result.snapshotValues, result.latestValues);
    const retained = JSON.stringify(result.snapshotValues) === JSON.stringify(heldSnapshot.values);
    const changed = JSON.stringify(result.snapshotValues) !== JSON.stringify(result.latestValues);
    $('mvcc-message').textContent = !retained ? 'Unexpected result: the old snapshot no longer matches its captured values.' : changed ? 'Old versions retained: the held snapshot is unchanged while the latest snapshot sees the new balances.' : 'Both views currently match. Commit a transfer after capture, then compare again.';
  } catch (error) {
    $('mvcc-message').textContent = 'Comparison unavailable: ' + error.message + ' Previously displayed values are stale.';
    if (error.http === 404) heldSnapshot = null;
  } finally { snapshotBusy = false; updateProjectButtons(); }
};

function balanceSignature(data) { return JSON.stringify(data.accounts.map(account => [account.key, account.found, account.balance])); }
$('baseline-capture').onclick = async () => {
  $('baseline-capture').disabled = true;
  try {
    const data = await api('/api/state');
    if (!data.initialized || !data.invariantOK) throw new Error('Initialize valid balances totaling 200 first.');
    persistenceBaseline = { signature: balanceSignature(data), values: data.accounts.map(a => a.balance), at: data.observedAt };
    $('persistence-message').textContent = `Baseline ${persistenceBaseline.values.join(' / ')} at ${stamp(data.observedAt)}. Restart the same containers with existing volumes, then verify. Do not reset or transfer in between.`;
  } catch (error) { $('persistence-message').textContent = 'Baseline unavailable: ' + error.message; }
  finally { updateProjectButtons(); }
};
$('baseline-verify').onclick = async () => {
  if (!persistenceBaseline) return;
  $('baseline-verify').disabled = true;
  try {
    const data = await api('/api/state');
    const match = balanceSignature(data) === persistenceBaseline.signature;
    $('persistence-message').textContent = match ? `Balances match the baseline: ${persistenceBaseline.values.join(' / ')}. This comparison assumes you performed the restart externally and no other writer ran.` : 'Balances differ from the baseline. Check whether another write/reset occurred and investigate before claiming persistence.';
  } catch (error) { $('persistence-message').textContent = 'Verification unavailable: ' + error.message + ' No persistence conclusion can be made.'; }
  finally { updateProjectButtons(); }
};

function svgElement(tag, attrs, text) {
  const node = document.createElementNS('http://www.w3.org/2000/svg', tag);
  for (const [key, value] of Object.entries(attrs || {})) node.setAttribute(key, String(value));
  if (text !== undefined) node.textContent = text;
  return node;
}
function chartRoot(height, title) {
  const root = svgElement('svg', { viewBox: `0 0 760 ${height}`, role: 'img', 'aria-label': title });
  root.append(svgElement('title', {}, title));
  return root;
}
const number = value => Number.isFinite(value) ? new Intl.NumberFormat(undefined, { maximumFractionDigits: 2 }).format(value) : '-';
function throughputChart() {
  const height = 55 + importedResults.length * 38;
  const svg = chartRoot(height, 'Throughput in completed attempts per second by experiment');
  const max = Math.max(1, ...importedResults.map(row => row.data.throughput_ops_per_sec));
  importedResults.forEach((row, i) => {
    const y = 20 + i * 38;
    svg.append(svgElement('text', { x: 8, y: y + 16 }, `Run ${i + 1}`));
    svg.append(svgElement('rect', { x: 75, y, width: 550 * row.data.throughput_ops_per_sec / max, height: 24, rx: 3, class: 'chart-bar' }));
    svg.append(svgElement('text', { x: 640, y: y + 16 }, number(row.data.throughput_ops_per_sec)));
  });
  svg.append(svgElement('text', { x: 75, y: height - 7 }, 'Completed attempts / second. Compare equivalent configurations.'));
  $('throughput-chart').replaceChildren(svg);
}
function timelineChart(data) {
  const rows = [...(data.timeline || [])].sort((a, b) => a.t - b.t);
  if (!rows.length) { $('timeline-chart').replaceChildren(element('p', 'No per-second timeline in this file.', 'hint')); return; }
  const svg = chartRoot(245, 'Per-second completed attempts and request errors');
  const maxX = Math.max(1, ...rows.map(row => row.t));
  const maxY = Math.max(1, ...rows.flatMap(row => [row.ok, row.errors]));
  svg.append(svgElement('line', { x1: 55, x2: 725, y1: 195, y2: 195, class: 'chart-axis' }));
  svg.append(svgElement('line', { x1: 55, x2: 55, y1: 25, y2: 195, class: 'chart-axis' }));
  for (const [field, cls] of [['ok', 'ok-line'], ['errors', 'error-line']]) {
    const points = rows.map(row => `${55 + row.t / maxX * 670},${195 - row[field] / maxY * 160}`).join(' ');
    svg.append(svgElement('polyline', { points, class: cls }));
  }
  svg.append(svgElement('text', { x: 8, y: 35 }, number(maxY)));
  svg.append(svgElement('text', { x: 30, y: 199 }, '0'));
  svg.append(svgElement('text', { x: 55, y: 220 }, '0 s'));
  svg.append(svgElement('text', { x: 680, y: 220 }, `${maxX} s`));
  svg.append(svgElement('text', { x: 240, y: 235 }, 'Blue: completed attempts. Orange: request errors.'));
  $('timeline-chart').replaceChildren(svg);
}
function paintResultDetail() {
  const row = importedResults[Number($('result-select').value)];
  if (!row) return;
  const data = row.data;
  const metrics = $('result-metrics'); metrics.replaceChildren();
  const latency = (kind, field) => !data[kind]?.count ? 'No samples' : Number.isFinite(data[kind][field]) ? number(data[kind][field]) + ' ms' : 'Not reported';
  for (const [label, value] of [
    ['Duration', number(data.duration_sec) + ' s'], ['Workers', Number.isSafeInteger(data.concurrency) ? String(data.concurrency) : 'Not reported'],
    ['Read p50 / p99', latency('read', 'p50_ms') + ' / ' + latency('read', 'p99_ms')],
    ['Write p50 / p99', latency('write', 'p50_ms') + ' / ' + latency('write', 'p99_ms')],
    ['Longest completion gap', Number.isFinite(data.max_unavailability_ms) ? number(data.max_unavailability_ms) + ' ms' : 'Not reported'],
    ['Completed attempts', number(data.ok)], ['Request errors', number(data.errors)], ['Reported correctness', String(data.correctness || 'Not reported')]
  ]) {
    const metric = element('div', undefined, 'metric'); metric.append(element('small', label), element('strong', value)); metrics.append(metric);
  }
  $('result-details').textContent = `Source: ${row.file}. ${data.details || 'No correctness details supplied.'} ${data.error_kinds ? 'Error kinds: ' + JSON.stringify(data.error_kinds) : ''}`;
  timelineChart(data);
}
$('result-select').onchange = paintResultDetail;
$('results-files').onchange = async () => {
  const files = [...$('results-files').files];
  if (!files.length) return;
  if (files.length > 12) { $('results-message').textContent = 'Choose at most 12 result files.'; return; }
  const loaded = [], failures = [];
  for (const file of files) {
    try {
      if (file.size > 2 * 1024 * 1024) throw new Error('File exceeds 2 MiB.');
      loaded.push({ file: file.name, data: parseBenchmarkResult(JSON.parse(await file.text())) });
    } catch (error) { failures.push(file.name + ': ' + error.message); }
  }
  importedResults = loaded;
  $('results-content').hidden = !loaded.length;
  $('results-message').textContent = `Loaded ${loaded.length} actual result file(s). ${failures.join(' ')}`;
  const body = $('results-rows'); body.replaceChildren();
  loaded.forEach((row, index) => {
    const tr = element('tr'), label = element('td', `Run ${index + 1}: ${row.data.label || 'Unnamed experiment'}`);
    label.append(element('span', row.file, 'result-source'));
    tr.append(label, element('td', row.data.workload), element('td', number(row.data.ok)), element('td', number(row.data.errors)), element('td', number(row.data.throughput_ops_per_sec)), element('td', String(row.data.correctness || 'Not reported')));
    body.append(tr);
  });
  $('result-select').replaceChildren(...loaded.map((row, index) => new Option(`Run ${index + 1}: ${row.data.label || row.file}`, String(index))));
  if (loaded.length) { throughputChart(); paintResultDetail(); }
};

const tour = [
  {tab:'transactions',title:'Make a transfer',description:'Two accounts on different shards. One shared outcome.',text:'Transfer funds across two ranges. Inspect the conserved total, durable decision and participant acknowledgments.'},
  {tab:'transactions',title:'Follow the request',description:'Trace a transfer from routing to durable completion.',text:'Replay the selected transaction and locate each account to inspect range ownership, preparation, the durable decision and completion.'},
  {tab:'recovery',title:'Survive a failure',description:'Hold a before-view. Remove one machine. Try a transfer through survivors.',text:'Capture a snapshot before an externally controlled failure. Observe reachability and leadership, test a transfer through survivors, then restore the affected machine.'},
  {tab:'mvcc',title:'Verify the outcome',description:'An earlier consistent view remains readable after later changes.',text:'Compare the held snapshot with current balances. Inspect the latest transaction decision, participant acknowledgments and conserved total.'}
];
function paintTourEvidence() {
  if (tourIndex < 0) return;
  const action = history.find(item => item.id === selected);
  const count = action?.record?.participants?.length || 0;
  const ack = action?.record?.acknowledged?.length || 0;
  const decision = action ? `${action.status}${action.observationError?' (journal observation stale)':''}${count ? `; ${ack}/${count} acknowledgments` : ''}` : 'No request selected';
  const balances = snapshot?.initialized ? `Alice ${snapshot.accounts[0].balance}; Bob ${snapshot.accounts[1].balance}; total ${snapshot.total}` : 'Current balances unavailable or not initialized';
  const held = heldSnapshot ? `Held timestamp ${heldSnapshot.timestamp}` : 'No before-snapshot captured';
  const nodes = projectCluster ? `${projectCluster.nodes.filter(n=>n.reachable).length}/${projectCluster.nodes.length} KV endpoints reachable` : 'Cluster observations unavailable';
  $('presentation-evidence').textContent = [balances,decision,held,nodes].join(' | ');
}
function paintTour() {
  const guided = tourIndex >= 0;
  $('presentation').setAttribute('data-mode',guided?'presentation':'explore');
  $('presentation').setAttribute('data-present-step',String(tourIndex));
  $('walk-architecture').hidden = !guided || tourIndex !== 1;
  $('tour-prev').disabled = tourIndex <= 0;
  $('tour-exit').hidden = !guided;
  document.querySelectorAll('[data-guide-step]').forEach(button => button.setAttribute('aria-current',String(Number(button.dataset.guideStep)===tourIndex)));
  if (!guided) {
    $('tour-title').textContent='Explore the system';
    $('tour-text').textContent='Existing requests, balances and held snapshot stay in this browser while you explore.';
    $('tour-next').textContent='Guided workflow';
    $('presentation-evidence').textContent='Select a feature to inspect transactions, routing, recovery or historical reads.';
    return;
  }
  const step=tour[tourIndex];
  switchTab(step.tab,false,true);
  const views = tourIndex===1 ? ['transactions','routing'] : tourIndex===2 ? ['transactions','recovery','mvcc'] : tourIndex===3 ? ['transactions','mvcc'] : ['transactions'];
  document.querySelectorAll('[data-tab]').forEach(tab => $('view-'+tab.dataset.tab).hidden=!views.includes(tab.dataset.tab));
  $('scene-title').textContent=step.title;
  $('scene-description').textContent=step.description;
  $('scene-takeaway').textContent=step.text;
  $('tour-title').textContent=step.title;
  $('tour-text').textContent=step.text;
  $('tour-next').textContent=tourIndex===3?'Finish / explore':`Next: ${tour[tourIndex+1].title.toLowerCase()}`;
  paintTourEvidence();
}
$('tour-next').onclick=()=>{tourIndex=tourIndex>=tour.length-1?-1:tourIndex+1;paintTour();if(tourIndex<0)switchTab('mvcc');};
$('tour-prev').onclick=()=>{tourIndex=Math.max(0,tourIndex-1);paintTour();};
$('tour-exit').onclick=()=>{tourIndex=-1;paintTour();switchTab('transactions');};
document.querySelectorAll('[data-guide-step]').forEach(button=>button.onclick=()=>{tourIndex=Number(button.dataset.guideStep);paintTour();});
updateProjectButtons();
