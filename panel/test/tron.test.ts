import { test } from 'node:test';
import assert from 'node:assert/strict';
import { compareVersions, isMandatory, newerReleases, parseDf, parseDu, parseHistory, parsePruneFlags, tagVersion, toReleases } from '../src/server/tron.ts';
import { summarizeIndexer, summarizeTronNode } from '../src/server/status.ts';

test('prune flags', () => {
  assert.deepEqual(parsePruneFlags('.\n..\nconfig.conf\noutput-directory\n', ''), { state: 'idle', flags: [], pending: null });
  assert.equal(parsePruneFlags('. .. .prune-requested', '').state, 'requested');
  const p = parsePruneFlags('. .. .prune-pending .prune-history.jsonl', 'head=86890600\nold=/snapshot/x\nattempts=2\n');
  assert.equal(p.state, 'pending');
  assert.deepEqual(p.pending, { head: '86890600', old: '/snapshot/x', attempts: '2' });
  assert.equal(parsePruneFlags('.prune-pending .prune-rollback', '').state, 'rollback');
  assert.equal(parsePruneFlags('.prune-running .prune-requested', '').state, 'running');
});

test('history: newest first, malformed lines skipped, last 50', () => {
  const lines = Array.from({ length: 60 }, (_, i) => JSON.stringify({ at: `t${i}`, event: 'requested', db_gb: i, free_gb: '100', detail: 'd' }));
  lines.splice(5, 0, 'not json');
  const h = parseHistory(lines.join('\n') + '\n');
  assert.equal(h.length, 50);
  assert.equal(h[0]!.at, 't59');
  assert.equal(h[0]!.free_gb, 100);
});

test('df and du parsing', () => {
  assert.deepEqual(parseDf('Filesystem 1024-blocks Used Available Capacity Mounted on\n/dev/sdb 1000 400 600 40% /snapshot\n'), {
    totalBytes: 1024000,
    usedBytes: 409600,
    freeBytes: 614400,
  });
  assert.equal(parseDu('123\t/snapshot/output-directory/database\n'), 123 * 1024);
  assert.equal(parseDu(''), null);
});

test('versions and releases', () => {
  assert.equal(tagVersion('GreatVoyage-v4.8.2.3'), '4.8.2.3');
  assert.equal(tagVersion('4.8.2.1'), '4.8.2.1');
  assert.equal(compareVersions('4.8.2.1', '4.8.2.3'), -1);
  assert.equal(compareVersions('4.8.10', '4.8.9'), 1);
  assert.equal(compareVersions('4.8', '4.8.0'), 0);
  assert.equal(isMandatory('This is a Mandatory upgrade version'), true);
  assert.equal(isMandatory('Non-mandatory upgrade. ... Mandatory upgrade'), false);
  assert.equal(isMandatory('bug fixes'), false);
  const rel = toReleases([
    { tag_name: 'GreatVoyage-v4.8.2.3', name: 'a', published_at: null, body: 'Mandatory upgrade', html_url: 'u', draft: false, prerelease: false },
    { tag_name: 'GreatVoyage-v4.8.3', name: 'pre', published_at: null, body: '', html_url: 'u', draft: false, prerelease: true },
    { tag_name: 'GreatVoyage-v4.8.2.1', name: 'b', published_at: null, body: 'Non-mandatory upgrade', html_url: 'u', draft: false, prerelease: false },
    { tag_name: 'GreatVoyage-v4.8.2.2', name: 'c', published_at: null, body: '', html_url: 'u', draft: false, prerelease: false },
  ]);
  assert.deepEqual(rel.map((r) => r.version), ['4.8.2.3', '4.8.2.2', '4.8.2.1']);
  assert.deepEqual(newerReleases(rel, '4.8.2.1').map((r) => [r.version, r.mandatory]), [
    ['4.8.2.3', true],
    ['4.8.2.2', false],
  ]);
  assert.deepEqual(newerReleases(rel, null), []);
});

test('status summaries', () => {
  assert.deepEqual(summarizeIndexer({ head_block: 86890600, lag: 2, healthy: true }), { ok: true, summary: 'head 86890600, lag 2' });
  assert.deepEqual(summarizeIndexer({ head_block: 5, lag: 900, healthy: false, unhealthy_reason: 'cursor stale' }), {
    ok: false,
    summary: 'cursor stale, head 5, lag 900',
  });
  assert.deepEqual(summarizeIndexer({ head_block: 0, lag: null, healthy: true }), { ok: true, summary: 'head unknown' });
  assert.equal(summarizeIndexer({ watched: 10, last_event_at: 1000 }, 61_000).summary, 'watched 10, last event 60s ago');
  assert.deepEqual(summarizeTronNode(100, 102), { ok: true, summary: 'head 100, lag 2' });
  assert.equal(summarizeTronNode(100, 1000).ok, false);
  assert.equal(summarizeTronNode(null, 1000).ok, false);
});
