'use strict';

function createTracePlayback(limit = 256) {
  const events = [], seen = new Set();
  let cursor = 0, capped = false;
  return {
    events,
    add(event, transactionID) {
      if (!event || event.transactionId !== transactionID || typeof event.id !== 'string' || !event.id || typeof event.instance !== 'string' || !event.instance || !Number.isSafeInteger(event.sequence) || event.sequence < 1 || !Number.isSafeInteger(event.nodeId) || event.nodeId < 1 || typeof event.kind !== 'string' || event.kind.length > 64 || !Number.isFinite(Date.parse(event.time))) return false;
      if (event.rangeId !== undefined && (!Number.isSafeInteger(event.rangeId) || event.rangeId < 1)) return false;
      if (seen.has(event.id)) return false;
      if (events.length >= limit) { capped = true; return false; }
      seen.add(event.id); events.push(event);
      // Reorder only events the presenter has not played. Node clocks remain approximate.
      const pending = events.splice(cursor);
      pending.sort((a,b) => {
        if (a.instance === b.instance) return a.sequence - b.sequence;
        const milliseconds = Date.parse(a.time) - Date.parse(b.time);
        if (milliseconds) return milliseconds;
        const fraction = time => ((time.match(/\.(\d+)/) || [,''])[1]).padEnd(9,'0');
        return fraction(a.time).localeCompare(fraction(b.time));
      });
      events.push(...pending); return true;
    },
    next() { return cursor < events.length ? events[cursor++] : null; },
    replay() { cursor = 0; },
    get cursor() { return cursor; },
    get capped() { return capped; }
  };
}
if (typeof module !== 'undefined') module.exports = { createTracePlayback };

let tracePlayback = createTracePlayback(), traceID = '', traceStream = null;
let tracePaused = false, traceTimer = null, traceDeadline = null, tracePartial = false;
const traceInstances = new Map();
let traceCoordinator = null;
const traceRangeSenders = new Map();

const traceLabels = {
  coordinator_received:'Coordinator received request', begin_confirmed:'Transaction begin confirmed by journal',
  prepare_sent:'Prepare requested', prepare_received:'Participant received prepare', prepare_applied:'Durable prepare confirmed at participant',
  prepare_confirmed:'Coordinator received prepare confirmation', prepare_unconfirmed:'Prepare outcome unconfirmed',
  decision_requested:'Decision requested from journal', decision_confirmed:'Durable decision confirmed by journal',
  finish_sent:'Decision delivery requested', finish_received:'Participant received finish request', finish_applied:'Durable finish confirmed at participant',
  ack_confirmed:'Participant acknowledgment confirmed by journal', delivery_unconfirmed:'Decision delivery unconfirmed', ack_unconfirmed:'Acknowledgment unconfirmed', recovery_delivery:'Recovery redelivering durable decision'
};

function closeRequestTrace() {
  if (traceStream) traceStream.close();
  traceStream = null;
  if (traceDeadline !== null) clearTimeout(traceDeadline);
  traceDeadline = null;
}

function traceControls() {
  $('trace-pause').disabled = !traceID;
  $('trace-pause').textContent = tracePaused ? 'Play' : 'Pause';
  $('trace-step').disabled = tracePlayback.cursor >= tracePlayback.events.length;
  $('trace-replay').disabled = !tracePlayback.events.length;
  $('trace-progress').textContent = `${tracePlayback.cursor} / ${tracePlayback.events.length} events`;
  if (tracePlayback.capped) $('trace-source-status').textContent = 'Partial capture: 256-event display limit reached.';
}

function traceActor(event) {
  const node = document.querySelector(`.topology-node[data-node-id="${event.nodeId}"]`);
  return event.rangeId ? node?.querySelector(`.range-unit[data-range-id="${event.rangeId}"]`) || node : node;
}

function drawReplicationIllustration(event, source, panel, svg) {
  if (!source || !event.rangeId) return;
  const followers = [...document.querySelectorAll(`.range-unit[data-range-id="${event.rangeId}"]`)]
    .filter(unit => unit !== source && !unit.closest('.topology-node.offline'));
  const root = panel.getBoundingClientRect(), a = source.getBoundingClientRect();
  svg.setAttribute('viewBox', `0 0 ${root.width} ${root.height}`);
  const x1 = a.left + a.width / 2 - root.left, y1 = a.top + a.height / 2 - root.top;
  const reducedMotion = window.matchMedia('(prefers-reduced-motion: reduce)').matches;
  source.classList.add('trace-focus');
  for (const follower of followers) {
    const b = follower.getBoundingClientRect();
    const x2 = b.left + b.width / 2 - root.left, y2 = b.top + b.height / 2 - root.top;
    const path = `M${x1},${y1} Q${(x1+x2)/2},${(y1+y2)/2-18} ${x2},${y2}`;
    svg.append(svgElement('path', {d:path, class:'trace-replication-path'}));
    const dot = svgElement('circle', {r:4, class:'trace-replication-packet'});
    if (reducedMotion) {
      dot.setAttribute('cx', x2); dot.setAttribute('cy', y2);
    } else {
      const motion = svgElement('animateMotion', {dur:'0.6s', fill:'freeze', path, begin:'indefinite'});
      dot.append(motion);
      svg.append(dot);
      motion.beginElement();
      continue;
    }
    svg.append(dot);
  }
}

function drawTraceEvent(event) {
  document.querySelectorAll('.trace-focus').forEach(node => node.classList.remove('trace-focus'));
  let target = traceActor(event), source = null;
  if (event.kind === 'coordinator_received') { traceCoordinator = event.nodeId; source = document.querySelector('.client-origin'); }
  if (event.kind === 'decision_requested') {
    source = target; target = document.querySelector('.metadata-layer');
  } else if (['begin_confirmed','decision_confirmed','ack_confirmed'].includes(event.kind)) {
    source = document.querySelector('.metadata-layer');
  } else if (['prepare_sent','finish_sent'].includes(event.kind)) {
    traceCoordinator = event.nodeId; source = target;
    traceRangeSenders.set(event.kind.split('_')[0] + ':' + event.rangeId,event.nodeId);
    target = document.querySelector(`[data-trace-range="${event.rangeId}"]`);
  } else if (['prepare_received','finish_received'].includes(event.kind)) {
    const sender=traceRangeSenders.get(event.kind.split('_')[0] + ':' + event.rangeId);
    if(sender) source = document.querySelector(`.topology-node[data-node-id="${sender}"]`);
  }
  if (target) target.classList.add('trace-focus');
  const panel = document.querySelector('.topology-panel');
  let svg = document.getElementById('trace-overlay');
  if (!svg) { svg = svgElement('svg', {id:'trace-overlay','aria-hidden':'true'}); panel.append(svg); }
  svg.replaceChildren();
  if (['prepare_applied', 'finish_applied'].includes(event.kind)) {
    drawReplicationIllustration(event, target, panel, svg);
    return;
  }
  if (!target || !source || source === target) return;
  const root = panel.getBoundingClientRect(), a = source.getBoundingClientRect(), b = target.getBoundingClientRect();
  svg.setAttribute('viewBox',`0 0 ${root.width} ${root.height}`);
  const x1=a.left+a.width/2-root.left, y1=a.top+a.height/2-root.top;
  const x2=b.left+b.width/2-root.left, y2=b.top+b.height/2-root.top;
  const path=`M${x1},${y1} Q${(x1+x2)/2+35},${(y1+y2)/2} ${x2},${y2}`;
  svg.append(svgElement('path',{d:path,class:'trace-flight-path'}));
  const dot=svgElement('circle',{r:5,class:'trace-packet'});
  if (window.matchMedia('(prefers-reduced-motion: reduce)').matches) { dot.setAttribute('cx',x2);dot.setAttribute('cy',y2);svg.append(dot);return; }
  const motion=svgElement('animateMotion',{dur:'0.6s',fill:'freeze',path,begin:'indefinite'});
  dot.append(motion); svg.append(dot); motion.beginElement();
}

function playTraceEvent() {
  const event = tracePlayback.next();
  if (!event) { traceControls();return; }
  const title = (traceLabels[event.kind] || event.kind) + (event.rangeId ? ' · Range ' + event.rangeId : '') + (event.decision ? ' · ' + event.decision : '');
  $('trace-status').textContent = title;
  $('trace-status').className = 'trace-status' + (event.kind.includes('unconfirmed') ? ' warning' : '');
  const replicated = ['prepare_applied', 'finish_applied'].includes(event.kind);
  const replicationNote = $('trace-replication-note');
  if (replicationNote) replicationNote.hidden = !replicated;
  const item=element('li');
  item.append(element('strong',title),element('span',`KV ${event.nodeId} · source ${new Date(event.time).toLocaleTimeString()} · #${event.sequence}`));
  if (tracePlayback.cursor === 1) $('trace-events').replaceChildren();
  $('trace-events').append(item);
  $('trace-events').scrollTop=$('trace-events').scrollHeight;
  drawTraceEvent(event);traceControls();
}

function scheduleTrace() {
  if (traceTimer !== null || tracePaused || tracePlayback.cursor >= tracePlayback.events.length) return;
  traceTimer=setTimeout(()=>{traceTimer=null;playTraceEvent();scheduleTrace();},Number($('trace-speed').value)||700);
}

function resetTraceDrawing(message) {
  document.querySelectorAll('.trace-focus').forEach(node => node.classList.remove('trace-focus'));
  document.querySelector('#trace-overlay')?.replaceChildren();
  $('trace-status').className='trace-status';
  $('trace-status').textContent=message;
  const replicationNote = $('trace-replication-note');
  if (replicationNote) replicationNote.hidden=true;
}

function startRequestTrace(id) {
  if (traceID === id && traceStream) return;
  closeRequestTrace();
  if (traceTimer !== null) clearTimeout(traceTimer);
  traceTimer=null;tracePaused=false;traceCoordinator=null;traceID=id;tracePartial=false;
  traceRangeSenders.clear();
  traceInstances.clear();tracePlayback=createTracePlayback();
  $('trace-current-id').textContent=id;
  $('trace-events').replaceChildren(element('li','Waiting for instrumented events...'));
  resetTraceDrawing('Capturing real events. Playback is slowed independently of the request.');
  traceControls();
  if (typeof EventSource === 'undefined') { $('trace-source-status').textContent='Event streaming is unavailable in this browser.';return; }
  traceStream=new EventSource('/api/trace?id='+encodeURIComponent(id));
  traceStream.addEventListener('trace',message=>{
    if(traceID!==id)return;
    try { const added=tracePlayback.add(JSON.parse(message.data),id);traceControls();if(added)scheduleTrace(); }
    catch {tracePartial=true;$('trace-source-status').textContent='Partial capture: malformed event was rejected.';}
  });
  traceStream.addEventListener('sources',message=>{
    if(traceID!==id)return;
    try {
      const sources=JSON.parse(message.data), up=sources.filter(source=>source.available).length;
      for(const source of sources) {
        if(!source.available || source.truncated || (traceInstances.has(source.url) && traceInstances.get(source.url)!==source.instance)) tracePartial=true;
        if(source.instance) traceInstances.set(source.url,source.instance);
      }
      $('trace-source-status').textContent=`${up}/${sources.length} configured trace endpoints available. `+(tracePartial?'Capture may be partial (unavailable source, rotated buffer or restart). ':'')+'Live topology; recorded events. Order is approximate across node clocks.'+(up===0?' Rebuild KV images and verify node-http-urls.':'');
    } catch {tracePartial=true;$('trace-source-status').textContent='Trace source status unavailable; capture may be partial.';}
  });
  traceStream.addEventListener('capture-limit',()=>{if(traceID!==id)return;tracePartial=true;$('trace-source-status').textContent='Partial capture: stream limit reached.';closeRequestTrace();});
  traceStream.onerror=()=>{if(traceID!==id)return;$('trace-source-status').textContent='Trace stream reconnecting; buffered events will be replayed and deduplicated.';};
  traceDeadline=setTimeout(()=>{closeRequestTrace();$('trace-source-status').textContent=(tracePartial?'Capture may be partial. ':'')+'Live capture stopped after two minutes. Buffered events remain available for replay.';},120000);
}

if (typeof document !== 'undefined') {
  $('trace-watch').onclick=()=>{if(selected) startRequestTrace(selected);else $('trace-status').textContent='Make or select a demo request first.';};
  $('trace-pause').onclick=()=>{tracePaused=!tracePaused;if(tracePaused && traceTimer!==null){clearTimeout(traceTimer);traceTimer=null;}traceControls();scheduleTrace();};
  $('trace-step').onclick=()=>{tracePaused=true;if(traceTimer!==null){clearTimeout(traceTimer);traceTimer=null;}playTraceEvent();traceControls();};
  $('trace-replay').onclick=()=>{if(traceTimer!==null)clearTimeout(traceTimer);traceTimer=null;traceCoordinator=null;traceRangeSenders.clear();tracePlayback.replay();$('trace-events').replaceChildren();resetTraceDrawing('Replay ready. No new request is submitted.');tracePaused=false;traceControls();scheduleTrace();};
  $('trace-speed').onchange=()=>{if(traceTimer!==null){clearTimeout(traceTimer);traceTimer=null;}scheduleTrace();};
}

