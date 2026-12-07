'use strict';

// Result parsing is pure and shared with the dependency-free Node regression tests.
function parseBenchmarkResult(data) {
  if (!data || typeof data !== 'object' || Array.isArray(data)) throw new Error('Expected one kvbench result object.');
  for (const field of ['ok', 'errors', 'throughput_ops_per_sec', 'duration_sec']) {
    if (typeof data[field] !== 'number' || !Number.isFinite(data[field]) || data[field] < 0 || data[field] > Number.MAX_SAFE_INTEGER) throw new Error('Missing or invalid kvbench field: ' + field);
  }
  if (!Number.isSafeInteger(data.ok) || !Number.isSafeInteger(data.errors) || data.duration_sec <= 0 || !['kv', 'linear', 'bank'].includes(data.workload)) throw new Error('Invalid counts, duration or workload.');
  if (data.timeline !== undefined && (!Array.isArray(data.timeline) || data.timeline.length > 7200)) throw new Error('Invalid or oversized timeline.');
  const seen = new Set();
  for (const row of data.timeline || []) {
    if (!row || ['t', 'ok', 'errors'].some(field => !Number.isSafeInteger(row[field]) || row[field] < 0) || row.t > 86400 || seen.has(row.t)) throw new Error('Timeline entries need unique nonnegative seconds and integer counts.');
    seen.add(row.t);
  }
  for (const kind of ['read', 'write']) {
    if (data[kind] === undefined) continue;
    if (!data[kind] || !Number.isSafeInteger(data[kind].count) || data[kind].count < 0) throw new Error('Invalid latency sample count.');
    for (const field of ['p50_ms', 'p95_ms', 'p99_ms']) if (data[kind][field] !== undefined && (!Number.isFinite(data[kind][field]) || data[kind][field] < 0)) throw new Error('Invalid latency percentile.');
  }
  if (data.concurrency !== undefined && (!Number.isSafeInteger(data.concurrency) || data.concurrency < 1)) throw new Error('Invalid concurrency.');
  if (data.max_unavailability_ms !== undefined && (!Number.isFinite(data.max_unavailability_ms) || data.max_unavailability_ms < 0)) throw new Error('Invalid completion gap.');
  return data;
}

if (typeof module !== 'undefined' && module.exports) module.exports = { parseBenchmarkResult };
