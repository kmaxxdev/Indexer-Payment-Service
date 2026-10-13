import { test } from 'node:test';
import assert from 'node:assert/strict';
import { memUsage } from '../src/server/docker.ts';

const G = 1024 ** 3;

test('memUsage leaves the whole page cache out (cgroup v2)', () => {
  // the TRON node on 2026-10-13: 31 GB of heap, 24 GB of LevelDB files cached, 56 GB limit
  const r = memUsage({ memory_stats: { usage: 55.9 * G, limit: 56 * G, stats: { anon: 31.2 * G, file: 24 * G, inactive_file: 0.1 * G } } });
  assert.equal(Math.round(r.memBytes / G), 32);
  assert.equal(r.memLimit, 56 * G);
});

test('memUsage reads the cgroup v1 cache', () => {
  const r = memUsage({ memory_stats: { usage: 10 * G, limit: 16 * G, stats: { total_cache: 4 * G, total_inactive_file: 1 * G } } });
  assert.equal(r.memBytes, 6 * G);
});

test('memUsage without stats is the raw usage', () => {
  assert.equal(memUsage({ memory_stats: { usage: 3 * G, limit: 4 * G } }).memBytes, 3 * G);
  assert.equal(memUsage({}).memBytes, 0);
});
