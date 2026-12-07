'use strict';
// Dependency-free interaction smoke tests. This DOM fixture does not render CSS
// and is not a substitute for a real browser/cluster rehearsal.
const test = require('node:test');
const assert = require('node:assert/strict');
const fs = require('node:fs');
const path = require('node:path');
const vm = require('node:vm');
const crypto = require('node:crypto');

class Element {
  constructor(tag = 'div') { this.tag = tag; this.children = []; this.dataset = {}; this.attributes = {}; this.listeners = {}; this.className = ''; this.textContent = ''; this.value = ''; this.hidden = false; this.disabled = false; this.checked = false; }
  append(...nodes) { this.children.push(...nodes); }
  replaceChildren(...nodes) { this.children = nodes; if (this.tag === 'select' && !nodes.some(node => node.value === this.value)) this.value = nodes[0]?.value || ''; }
  setAttribute(key, value) { this.attributes[key] = String(value); }
  addEventListener(event, fn) { this.listeners[event] = fn; }
  focus() {}
  scrollIntoView() {}
  get classList() {
    return { contains: value => this.className.split(/\s+/).includes(value), add: value => { this.className += ' ' + value; }, remove: value => { this.className = this.className.split(/\s+/).filter(x => x !== value).join(' '); } };
  }
}
async function harness() {
  const html = fs.readFileSync(path.join(__dirname, 'web/index.html'), 'utf8');
  const ids = new Map(), all = [];
  for (const match of html.matchAll(/<([a-z][\w-]*)\b([^>]*)>/gi)) {
    const node = new Element(match[1]), attrs = match[2];
    node.sourceAttrs = attrs;
    node.value = attrs.match(/\bvalue="([^"]*)"/)?.[1] || '';
    node.checked = /\bchecked\b/.test(attrs);
    node.hidden = /\bhidden\b/.test(attrs);
    node.className = attrs.match(/\bclass="([^"]*)"/)?.[1] || '';
    for (const attr of attrs.matchAll(/data-([\w-]+)="([^"]*)"/g)) node.dataset[attr[1].replace(/-([a-z])/g, (_, c) => c.toUpperCase())] = attr[2];
    const id = attrs.match(/\bid="([^"]*)"/)?.[1];
    if (id) { assert.ok(!ids.has(id), 'duplicate id ' + id); ids.set(id, node); }
    all.push(node);
  }
  for (const match of html.matchAll(/<select\b[^>]*id="([^"]+)"[^>]*>([\s\S]*?)<\/select>/g)) ids.get(match[1]).value = match[2].match(/<option[^>]*value="([^"]*)"/)?.[1] || '';
  const document = {
    hidden: false,
    getElementById: id => { assert.ok(ids.has(id), 'missing HTML element ' + id); return ids.get(id); },
    createElement: tag => new Element(tag), createElementNS: (_, tag) => new Element(tag),
    querySelectorAll: selector => selector.startsWith('[data-') ? all.filter(node => new RegExp('(?:^|\\s)' + selector.slice(1, -1) + '(?:=|\\s|$)').test(node.sourceAttrs)) : all.filter(node => node.classList.contains(selector.slice(1)))
  };
  const keys = ['b-viz-alice', 'x-viz-bob'];
  let balances = null, captured, tick = 100;
  const records = new Map();
  const values = source => keys.map((key, i) => ({key, found: !!source, value: source ? String(source[i]) : ''}));
  const fetch = async (endpoint, options = {}) => {
    let status = 200, data;
    if (endpoint === '/api/state') data = {accounts: keys.map((key, i) => ({key, found: !!balances, balance: balances?.[i] ?? null})), initialized: !!balances, invariantOK: !!balances, total: balances ? 200 : 0, observedAt: new Date().toISOString()};
    else if (endpoint === '/api/cluster') data = {nodes: [1,2,3].map(id => ({id, address: 'kv' + id, reachable: true, leading: id === 1 ? [1,2] : [], ranges: [1,2].map(rid => ({id:rid, startKey:rid === 1 ? '' : 'm', endKey:rid === 1 ? 'm' : '', replicas:[1,2,3], state:id === 1 ? 'StateLeader' : 'StateFollower', term:'2', commitIndex:'10', appliedIndex:'10'}))})), routes:[], metadataPeers:[], observedAt:new Date().toISOString()};
    else if (endpoint === '/api/reset' || endpoint === '/api/transfer') {
      const input = JSON.parse(options.body);
      let outcome = 'COMMITTED';
      if (endpoint === '/api/reset') balances = [100,100];
      else if (JSON.stringify(input.expected) !== JSON.stringify(balances)) outcome = 'ABORTED';
      else { const sign = input.direction === 'alice-to-bob' ? 1 : -1; balances = [balances[0] - sign * input.amount, balances[1] + sign * input.amount]; }
      records.set(input.id, {id:input.id, status:outcome, startTimestamp:String(++tick), commitTimestamp:outcome === 'COMMITTED' ? String(++tick) : '0', participants:[1,2], acknowledged:[1,2]});
      data = records.get(input.id);
    } else if (endpoint.startsWith('/api/transaction?')) data = records.get(new URL(endpoint, 'http://demo').searchParams.get('id'));
    else if (endpoint === '/api/snapshots') { captured = {id:'held', timestamp:String(++tick), values:values(balances)}; data = captured; }
    else if (endpoint === '/api/snapshots/held') data = {snapshotTimestamp:captured.timestamp, latestTimestamp:String(++tick), snapshotValues:captured.values, latestValues:values(balances)};
    else { status = 404; data = {error:'unknown test endpoint'}; }
    return {ok:status === 200, status, json:async () => structuredClone(data)};
  };
  const storage = new Map();
  const context = vm.createContext({document, fetch, console, URL, AbortSignal, crypto:crypto.webcrypto, structuredClone, Option:class extends Element {constructor(label, value) {super('option');this.textContent=label;this.value=value;}}, sessionStorage:{getItem:key => storage.get(key), setItem:(key,value) => storage.set(key,value)}, setInterval:() => 0});
  for (const name of ['app.js','benchmark.js','project.js']) vm.runInContext(fs.readFileSync(path.join(__dirname,'web',name),'utf8'), context, {filename:name});
  const flush = async () => { for(let i=0;i<6;i++) await new Promise(setImmediate); };
  await flush();
  return {ids, context, flush, records};
}

test('dashboard boots and the user can capture, transfer, compare and demonstrate conflict', async () => {
  const {ids, flush, records} = await harness();
  assert.equal(ids.get('nodes').children.length,3);
  assert.equal(ids.get('snapshot-capture').disabled,true);
  ids.get('tab-transactions').onclick();
  await ids.get('reset').onclick();
  assert.equal(ids.get('alice-balance').textContent,100);
  ids.get('tab-mvcc').onclick();
  await ids.get('snapshot-capture').onclick();
  assert.equal(ids.get('snapshot-compare').disabled,false);
  ids.get('tab-transactions').onclick();
  ids.get('transfer-form').listeners.submit({preventDefault(){}});
  await flush();
  assert.equal(ids.get('alice-balance').textContent,90);
  assert.equal(ids.get('bob-balance').textContent,110);
  ids.get('tab-mvcc').onclick();
  await ids.get('snapshot-compare').onclick();
  assert.match(ids.get('mvcc-message').textContent,/Old versions retained/);
  assert.equal(ids.get('snapshot-values').children[0].children[1].textContent,'100');
  assert.equal(ids.get('snapshot-values').children[0].children[2].textContent,'90');
  ids.get('tab-transactions').onclick();
  await ids.get('conflict').onclick();
  assert.equal([...records.values()].at(-1).status,'ABORTED');
  assert.equal(ids.get('alice-balance').textContent,80);
  assert.equal(ids.get('bob-balance').textContent,120);
});

test('walkthrough navigation and local result import use the actual controls', async () => {
  const {ids} = await harness();
  ids.get('tour-next').onclick();
  assert.match(ids.get('tour-title').textContent,/Consensus/);
  ids.get('tour-next').onclick();
  assert.equal(ids.get('view-routing').hidden,false);
  ids.get('fault-type').value='partition';ids.get('fault-type').onchange();
  assert.match(ids.get('fault-commands').textContent,/bash faults\/partition.sh isolate kv1/);
  const data={workload:'bank',ok:10,errors:1,duration_sec:10,throughput_ops_per_sec:1,timeline:[{t:0,ok:1,errors:0}],correctness:'UNKNOWN'};
  ids.get('results-files').files=[{name:'actual-result.json',size:200,text:async()=>JSON.stringify(data)}];
  await ids.get('results-files').onchange();
  assert.equal(ids.get('results-content').hidden,false);
  assert.equal(ids.get('results-rows').children.length,1);
  assert.equal(ids.get('throughput-chart').children[0].tag,'svg');
  assert.equal(ids.get('timeline-chart').children[0].tag,'svg');
  assert.match(ids.get('result-details').textContent,/actual-result.json/);
});
