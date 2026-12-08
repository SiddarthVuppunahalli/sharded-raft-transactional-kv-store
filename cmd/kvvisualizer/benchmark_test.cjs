'use strict';
const test = require('node:test');
const assert = require('node:assert/strict');
const fs = require('node:fs');
const path = require('node:path');
const { parseBenchmarkResult } = require('./web/benchmark.js');

const result = () => ({workload:'bank',ok:37,errors:0,throughput_ops_per_sec:1.7,duration_sec:21.4,concurrency:4,correctness:'OK',read:{count:0},write:{count:37,p50_ms:2129,p99_ms:4264},timeline:[{t:0,ok:0,errors:0},{t:1,ok:2,errors:0}],details:'15 audits, 0 violations, 15 aborted transfers'});

test('imports actual kvbench files without relabeling completed attempts as commits', () => {
  for (const name of ['transactions-bank.json','transactions-bank-leader-crash.json']) {
    const source=path.resolve(__dirname,'../../results',name);
    if(fs.existsSync(source)) {
      const data=JSON.parse(fs.readFileSync(source,'utf8'));
      assert.equal(parseBenchmarkResult(data).ok,data.ok);
      assert.equal(parseBenchmarkResult(data).details,data.details);
    }
  }
  const data=result();
  assert.equal(parseBenchmarkResult(data).ok,37);
  assert.match(data.details,/15 aborted/);
  assert.equal(data.read.count,0);
});

test('does not treat runner summaries, skipped checks or missing fields as measured throughput', () => {
  assert.throws(()=>parseBenchmarkResult({status:'PASS',tests:[]}));
  assert.throws(()=>parseBenchmarkResult({correctness:'SKIPPED'}));
  for(const field of ['ok','errors','throughput_ops_per_sec','duration_sec']) {
    const data=result(); delete data[field];assert.throws(()=>parseBenchmarkResult(data));
  }
});

test('rejects invalid numbers, latency samples and malformed timelines', () => {
  for(const value of [-1,Infinity,NaN,'12',null]) {
    const data=result();data.throughput_ops_per_sec=value;
    assert.throws(()=>parseBenchmarkResult(data));
  }
  for(const timeline of [[{t:0,ok:-1,errors:0}],[{t:0,ok:1,errors:0},{t:0,ok:1,errors:0}],new Array(7201).fill({t:0,ok:0,errors:0})]) {
    const data=result();data.timeline=timeline;assert.throws(()=>parseBenchmarkResult(data));
  }
  const data=result();data.write.p99_ms=-1;assert.throws(()=>parseBenchmarkResult(data));
});
