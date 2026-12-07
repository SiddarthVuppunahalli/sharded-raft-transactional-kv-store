'use strict';
const $ = id => document.getElementById(id);
const storageKey = 'kvvisualizer.history.v1';
let history = [];
try { history = JSON.parse(sessionStorage.getItem(storageKey) || '[]').filter(x => x && /^viz-[\w-]+$/.test(x.id) && ['/api/reset','/api/transfer'].includes(x.endpoint)).slice(0,12); } catch { history = []; }
let selected = history[0]?.id, snapshot = null, busy = false, refreshing = false;
const save = () => { try { sessionStorage.setItem(storageKey, JSON.stringify(history)); } catch {} };
const newID = () => 'viz-' + crypto.randomUUID();
const stamp = time => time ? new Date(time).toLocaleTimeString() : '—';
function message(text, kind='') { $('message').textContent=text; $('message').className='message'+(kind?' '+kind:''); }
function element(tag, text, className) { const node=document.createElement(tag); if(text!==undefined) node.textContent=text; if(className) node.className=className; return node; }
async function api(path, options={}) {
  const response=await fetch(path,{...options,signal:AbortSignal.timeout(25000)});
  const data=await response.json();
  if(!response.ok) { const error=new Error(data.error || 'Request failed'); error.data=data; error.http=response.status; throw error; }
  return data;
}
function updateButtons() {
  const uncertain=history.some(a=>['SUBMITTED','UNKNOWN','PENDING'].includes(a.status));
  document.querySelectorAll('[data-write]').forEach(b=>b.disabled=busy || uncertain || !snapshot?.initialized || !snapshot?.invariantOK);
  $('reset').disabled=busy || uncertain;
  $('retry').disabled=busy;
  if (typeof updateProjectButtons === 'function') updateProjectButtons();
}
function paintSnapshot(data) {
  snapshot=data;
  ['alice','bob'].forEach((name,i)=>$(name+'-balance').textContent=data.accounts[i].found ? data.accounts[i].balance : '—');
  $('total').textContent=data.initialized ? data.total : '—';
  $('invariant').textContent=!data.initialized ? 'Initialize demo accounts' : data.invariantOK ? '✓ Total preserved · 200' : 'Total differs from 200';
  $('invariant').className='pill'+(data.initialized?(data.invariantOK?' good':' bad'):'');
  $('snapshot-time').textContent='One snapshot · observed '+stamp(data.observedAt);
  updateButtons();
  if (typeof observePresentationSnapshot === 'function') observePresentationSnapshot(data);
}
function paintCluster(data) {
  const parent=$('nodes'); parent.replaceChildren();
  for(const node of data.nodes) {
    const card=element('article',undefined,'node'), title=element('div',undefined,'node-title');
    title.append(element('span','Node '+node.id),element('span',undefined,'node-dot'+(node.reachable?'':' down')));
    card.append(title,element('span',node.address,'mono'),element('p',node.reachable?'Reachable · '+(node.leading.length?'leads range '+node.leading.join(', '):'no locally reported leadership'):'Unreachable from adapter','muted'));
    parent.append(card);
  }
  data.routes.forEach((route,i)=>{
    const name=i===0?'alice':'bob';
    $(name+'-range').textContent=route.range?'Range '+route.range.id:'Range unknown';
    $(name+'-leader').textContent=route.range ? 'Metadata leader hint: '+(route.range.leaderId?'node '+route.range.leaderId:'unavailable') : 'Metadata lookup unavailable';
  });
  $('cluster-time').textContent='Observed '+stamp(data.observedAt)+' · An unreachable node may reflect a network failure or a stopped process.';
  if (typeof paintProjectCluster === 'function') paintProjectCluster(data);
}
function paintHistory() {
  const body=$('history'); body.replaceChildren();
  if(!history.length) { const row=element('tr'),cell=element('td','No demo requests yet.','empty-row'); cell.colSpan=4; row.append(cell); body.append(row); }
  for(const action of history) {
    const row=element('tr'); if(action.id===selected) row.className='selected';
    const idCell=element('td'), link=element('button',action.id,'row-link'); link.title=action.id; link.onclick=()=>{selected=action.id;paintHistory();}; idCell.append(link);
    const status=element('td'); status.append(element('span',action.status,'badge '+action.status));
    row.append(element('td',action.label),idCell,status,element('td',action.record?`${action.record.acknowledged?.length||0} / ${action.record.participants?.length||0}`:'Not observed'));
    body.append(row);
  }
  paintInspector(); updateButtons();
  if (typeof observePresentationActions === 'function') observePresentationActions(history);
}
function paintInspector() {
  const action=history.find(a=>a.id===selected);
  $('inspector-empty').hidden=!!action; $('inspector').hidden=!action;
  if(!action) return;
  $('decision').textContent=action.status; $('decision').className='badge '+action.status;
  $('transaction-id').textContent=action.id;
  $('start-timestamp').textContent=action.record?.startTimestamp || 'Not observed';
  const commit=action.record?.commitTimestamp && action.record.commitTimestamp!=='0' ? action.record.commitTimestamp : action.response?.commitTimestamp;
  $('commit-timestamp').textContent=commit && commit!=='0'?commit:'—';
  const participants=action.record?.participants || [], acked=action.record?.acknowledged || [];
  $('ack-summary').textContent=action.record?`${acked.length} / ${participants.length} participants acknowledged`:'Journal acknowledgments not observed';
  const list=$('participants'); list.replaceChildren();
  participants.forEach(id=>{const done=acked.includes(id),card=element('div',undefined,'participant'+(done?' done':''));card.append(element('strong','Range '+id),element('span',done?'✓ Durable finish acknowledged':'Awaiting acknowledgment'));list.append(card);});
  let note=action.status==='ABORTED'?'The transaction was aborted. Its writes must not become visible.':action.status==='COMMITTED'?'The commit decision is durable. Participant delivery may still be completing.':action.status==='REJECTED'?'The adapter rejected this request before submission.':'Outcome is not yet confirmed. Check the journal or retry the identical request.';
  if(action.record && acked.length===participants.length && participants.length) note=action.status==='COMMITTED'?'Committed and acknowledged by every participant.':'Aborted and acknowledged by every participant.';
  if(action.observationError) note+=' Journal refresh unavailable; displayed decision is the last observation.';
  if(action.error) note+=' '+action.error;
  $('decision-note').textContent=note;
  $('retry').hidden=!['UNKNOWN','PENDING','SUBMITTED'].includes(action.status);
  $('request-json').textContent=JSON.stringify(action.body,null,2);
}
async function refresh() {
  if(refreshing) return; refreshing=true; $('refresh').disabled=true;
  try {
    const statePromise=api('/api/state').then(data=>{paintSnapshot(data);if(data.initialized && !data.invariantOK) message('Snapshot total differs from 200. Inspect the balances before continuing.','error'); else if(!busy && (!history.length || $('message').textContent==='Connecting to the cluster...' || $('message').classList.contains('error'))) message(data.initialized?'Connected. Both balances were read in one snapshot.':'Connected. Initialize the two demo accounts to begin.');}).catch(error=>{snapshot=null;updateButtons();$('snapshot-time').textContent='Snapshot unavailable · displayed balances are stale';message(error.message,'error');});
    const clusterPromise=api('/api/cluster').then(paintCluster).catch(()=>{$('cluster-time').textContent='Cluster refresh failed · previous node observations are stale';if(typeof presentationClusterUnavailable==='function') presentationClusterUnavailable();});
    const pending=history.filter(a=>a.status!=='REJECTED' && (!a.record || a.observationError || ['UNKNOWN','PENDING','SUBMITTED'].includes(a.status) || (a.record.acknowledged?.length||0)!==(a.record.participants?.length||0)));
    await Promise.all([statePromise,clusterPromise,...pending.map(async action=>{
      try { const record=await api('/api/transaction?id='+encodeURIComponent(action.id)); if(['COMMITTED','ABORTED'].includes(action.status) && record.status==='PENDING') return; action.record=record; action.status=record.status; action.observationError=false; action.error=''; }
      catch { action.observationError=true; }
    })]); save(); paintHistory();
  } finally { refreshing=false; $('refresh').disabled=false; }
}
async function submit(endpoint,body,label,existing) {
  const action=existing || {id:body.id,body,endpoint,label,status:'SUBMITTED'};
  if(!existing) history.unshift(action); history=history.slice(0,12); selected=action.id; save();paintHistory();
  if(typeof startRequestTrace==='function') startRequestTrace(action.id);
  try {
    action.response=await api(endpoint,{method:'POST',headers:{'Content-Type':'application/json'},body:JSON.stringify(body)});
    action.status=action.response.status; action.error=action.response.abortReason || '';
  } catch(error) {
    action.status=error.http && error.http<500?'REJECTED':'UNKNOWN'; action.error=error.message;
  }
  save();paintHistory();return action;
}
async function runAction(fn) { if(busy) return;busy=true;updateButtons();try {await fn();}catch(error){message(error.message,'error');}finally{busy=false;updateButtons();await refresh();} }
function transferBody(expected) { return {id:newID(),amount:Number($('amount').value),direction:$('direction').value,expected:[...expected]}; }
function expectedBalances() { if(!snapshot?.initialized || !snapshot.invariantOK) throw new Error('Refresh a valid initialized snapshot first.');return snapshot.accounts.map(a=>a.balance); }
$('transfer-form').addEventListener('submit',event=>{event.preventDefault();runAction(async()=>{const action=await submit('/api/transfer',transferBody(expectedBalances()),'Transfer');message('Transfer '+action.status.toLowerCase()+'.',action.status==='COMMITTED'?'success':'');});});
$('reset').onclick=()=>runAction(async()=>{const action=await submit('/api/reset',{id:newID()},'Initialize / reset');message('Reset '+action.status.toLowerCase()+'.');});
$('conflict').onclick=()=>runAction(async()=>{
  const before=expectedBalances(),first=transferBody(before),second={...first,id:newID(),expected:[...before]};
  message('Submitting the first transfer, then a second with the same original balance guards…');
  const a=await submit('/api/transfer',first,'Conflict · first');
  if(a.status!=='COMMITTED') {message('First request did not confirm a commit. The second was not submitted.');return;}
  const b=await submit('/api/transfer',second,'Conflict · stale');
  message(b.status==='ABORTED'?'Stale-write conflict confirmed: the second transfer aborted.':'Second request: '+b.status+'. Inspect the journal for its outcome.',b.status==='ABORTED'?'success':'');
});
$('retry').onclick=()=>runAction(async()=>{const action=history.find(a=>a.id===selected);if(action) await submit(action.endpoint,action.body,action.label,action);});
$('refresh').onclick=refresh;
setInterval(()=>{if($('live').checked && !document.hidden && !busy) refresh();},5000);
paintHistory();refresh();
