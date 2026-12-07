const test=require('node:test');
const assert=require('node:assert/strict');
const {createTracePlayback}=require('./web/trace.js');
const event=(n,extra={})=>({id:'boot:'+n,instance:'boot',sequence:n,nodeId:2,transactionId:'viz-one',kind:'prepare_applied',rangeId:1,time:'2026-12-07T20:00:00Z',...extra});

test('playback deduplicates SSE reconnects and preserves restart identities',()=>{
  const p=createTracePlayback();
  assert.equal(p.add(event(1),'viz-one'),true);
  assert.equal(p.add(event(1),'viz-one'),false);
  assert.equal(p.add(event(1,{instance:'new-boot',id:'new-boot:1'}),'viz-one'),true);
  assert.equal(p.next().id,'boot:1');assert.equal(p.next().id,'new-boot:1');assert.equal(p.next(),null);
  p.replay();assert.equal(p.next().id,'boot:1');
});
test('capture rejects cross-request events and caps memory without recycling old IDs',()=>{
  const p=createTracePlayback(2);
  assert.equal(p.add(event(1,{transactionId:'viz-other'}),'viz-one'),false);
  assert.equal(p.add(event(1,{nodeId:NaN}),'viz-one'),false);
  assert.equal(p.add(event(1,{time:'not a date'}),'viz-one'),false);
  assert.equal(p.add(event(1),'viz-one'),true);assert.equal(p.add(event(2),'viz-one'),true);
  assert.equal(p.add(event(3),'viz-one'),false);assert.equal(p.capped,true);
  assert.equal(p.add(event(1),'viz-one'),false);assert.equal(p.events.length,2);
});


test('late source events sort before unplayed confirmations without rewinding played events',()=>{
  const p=createTracePlayback();
  p.add(event(1,{time:'2026-12-07T20:00:00.000000001Z'}),'viz-one');
  assert.equal(p.next().id,'boot:1');
  p.add(event(2,{time:'2026-12-07T20:00:00.000000009Z'}),'viz-one');
  p.add(event(1,{id:'other:1',instance:'other',time:'2026-12-07T20:00:00.000000005Z'}),'viz-one');
  assert.equal(p.cursor,1);
  assert.equal(p.next().id,'other:1');
  assert.equal(p.next().id,'boot:2');
  p.add(event(2,{id:'other:2',instance:'other',time:'2026-12-07T19:59:59Z'}),'viz-one');
  assert.equal(p.cursor,3);
  assert.equal(p.next().id,'other:2');
});
