import { test } from 'node:test';
import assert from 'node:assert/strict';
import { alertText, Alerter, diffProblems } from '../src/server/alerts.ts';
import { openDb } from '../src/server/db.ts';
import {
  behindSecOf,
  capacityLevel,
  classifyReader,
  computeProblems,
  HealthService,
  lookupCredits,
  matchCredit,
  search,
  verdictOf,
  worstReader,
} from '../src/server/health.ts';
import { silentLogger } from '../src/server/log.ts';
import type { StreamInspector, StreamReaders } from '../src/server/streams.ts';
import type { Delivery, PipelineRow, Problem, ProjectHealth } from '../src/shared/types.ts';
import { login, makePanel } from './helpers.ts';

const MIN = 60_000;
const group = (o: Partial<NonNullable<StreamReaders['groups']>[number]> = {}) => ({
  name: 'payments',
  consumers: 1,
  pending: 0,
  lastDeliveredId: '0-0',
  lag: 0,
  consumerList: [{ name: 'c1', pending: 0, idleMs: 1000 }],
  oldestPendingIdleMs: null,
  ...o,
});

test('reader state: unknown, no_reader, ok, stalled by pending, stalled by lag with idle readers', () => {
  assert.equal(classifyReader(null, 's').state, 'unknown');
  assert.equal(classifyReader({ groups: null, length: 0, error: 'down' }, 's').state, 'unknown');
  assert.equal(classifyReader({ groups: [], length: 5, error: null }, 's').state, 'no_reader');
  assert.equal(classifyReader({ groups: [group({ pending: 3, oldestPendingIdleMs: 4 * MIN })], length: 5, error: null }, 's').state, 'ok');
  const st = classifyReader({ groups: [group({ pending: 3, oldestPendingIdleMs: 6 * MIN })], length: 5, error: null }, 's');
  assert.equal(st.state, 'stalled');
  assert.equal(st.pending, 3);
  assert.equal(st.oldestPendingMs, 6 * MIN);
  const lag = classifyReader({ groups: [group({ lag: 10, consumerList: [{ name: 'c1', pending: 0, idleMs: 7 * MIN }] })], length: 5, error: null }, 's');
  assert.equal(lag.state, 'stalled');
  // lag while a consumer is active is just a busy reader
  assert.equal(classifyReader({ groups: [group({ lag: 10 })], length: 5, error: null }, 's').state, 'ok');
  assert.equal(worstReader(['ok', 'no_reader', 'unknown']), 'no_reader');
  assert.equal(worstReader(['ok', 'stalled', 'no_reader']), 'stalled');
});

const prow = (o: Partial<PipelineRow>): PipelineRow => ({
  chain: 'tron',
  component: 'tron-indexer',
  enabled: true,
  running: true,
  provider: null,
  source: 'x',
  lastEventAt: null,
  behindSec: null,
  published24h: 0,
  readers: { total: 0, ok: 0, stalled: 0 },
  ...o,
});
const ph = (o: Partial<ProjectHealth> = {}): ProjectHealth => ({
  slug: 'zenith',
  name: 'Zenith',
  enabled: true,
  chains: ['tron'],
  readers: { state: 'ok', pending: 0, oldestPendingMs: null, detail: '' },
  detected24h: 0,
  credited24h: null,
  notCredited: null,
  lastDepositAt: null,
  ...o,
});

test('problems and verdict rules', () => {
  const now = Date.parse('2026-10-11T12:00:00Z');
  assert.equal(verdictOf([]), 'ok');
  const base = { nowMs: now, unhealthy: new Map<string, string>(), capacity: [] };
  // enabled indexer not running → risk
  let p = computeProblems({ ...base, pipeline: [prow({ running: false })], projects: [] });
  assert.deepEqual(p.map((x) => [x.id, x.severity]), [['down:tron-indexer', 'risk']]);
  assert.equal(verdictOf(p), 'at_risk');
  // behind > 120 s → delay
  p = computeProblems({ ...base, pipeline: [prow({ behindSec: 300 })], projects: [] });
  assert.deepEqual(p.map((x) => x.id), ['behind:tron']);
  assert.equal(verdictOf(p), 'degraded');
  // quiet chain that is normally busy and used by a project → delay
  p = computeProblems({
    ...base,
    pipeline: [prow({ published24h: 100, lastEventAt: new Date(now - 3 * 3600_000).toISOString() })],
    projects: [{ health: ph(), delivery: null, chainsEnabled: ['tron'] }],
  });
  assert.deepEqual(p.map((x) => x.id), ['quiet:tron']);
  // stalled reader + not credited > 10 min → risk; fresh not-credited is fine; disabled indexer used → info
  const delivery: Delivery = {
    chains: [{ chain: 'tron', stream: 'tron:deposits:zenith', detected24h: 2, pending: 4, oldestPendingMs: 6 * MIN, state: 'stalled', readers: [], credited24h: 0, ignored24h: 0, watched: null, inDb: null }],
    notCredited: [
      { chain: 'tron', txid: 'old', logIndex: 0, to: 'T1', asset: 'USDT', amountRaw: '1', decimals: 6, detectedAt: new Date(now - 20 * MIN).toISOString(), reason: 'x' },
      { chain: 'tron', txid: 'new', logIndex: 0, to: 'T1', asset: 'USDT', amountRaw: '1', decimals: 6, detectedAt: new Date(now - 1 * MIN).toISOString(), reason: 'x' },
    ],
    creditCheck: 'ok',
    creditError: null,
  };
  p = computeProblems({
    ...base,
    pipeline: [prow({}), prow({ chain: 'bsc', component: 'bsc-indexer', enabled: false, running: false })],
    projects: [{ health: ph({ chains: ['tron', 'bsc'] }), delivery, chainsEnabled: ['tron', 'bsc'] }],
    capacity: [{ id: 'tron-node-disk', name: 'disk', used: 95, total: 100, unit: 'bytes', note: '', level: 'risk' }],
  });
  assert.deepEqual(p.map((x) => [x.id, x.severity]), [
    ['reader:zenith:tron', 'risk'],
    ['credit:zenith', 'risk'],
    ['cap:tron-node-disk', 'risk'],
    ['chainoff:zenith:bsc', 'info'],
  ]);
  assert.match(p[1]!.title, /1 deposit/);
  assert.equal(verdictOf([{ id: 'i', severity: 'info', title: '', detail: '', since: null, href: null }]), 'ok');
  assert.equal(capacityLevel(80, 100, 0.8, 0.9), 'warn');
  assert.equal(capacityLevel(null, 100, 0.8, 0.9), 'ok');
  assert.equal(behindSecOf('ethereum', { lag: 20 }), 240);
  assert.equal(behindSecOf('solana', { lag: 20 }), null);
});

function seed(db: ReturnType<typeof openDb>) {
  const ins = db.prepare(
    `INSERT INTO deposits (chain, tenant, txid, log_index, to_addr, from_addr, asset, contract, amount_raw, decimals, block, block_ts_ms, stream_id, recorded_at)
     VALUES (?, ?, ?, ?, ?, '', 'USDT', '', '1000000', 6, '100', NULL, ?, ?)`,
  );
  const at = new Date(Date.now() - 20 * MIN).toISOString();
  ins.run('ethereum', 'zenith', '0xABCDEF0123456789', '3', '0xWalletOne', `${Date.now() - 20 * MIN}-0`, at);
  ins.run('tron', 'zenith', 'aa11bb22cc33dd44', '0', 'TWalletTwo', `${Date.now() - 20 * MIN}-0`, at);
  ins.run('tron', 'other', 'ff00ff00ff00ff00', '0', 'TWalletTwo', null, at);
}

test('search: exact txid any case, prefix from 8 chars, wallets grouped, projects by name', () => {
  const db = openDb(':memory:');
  seed(db);
  const projects = [{ slug: 'zenith', name: 'App Zenith' }];
  assert.deepEqual(search(db, projects, 'x').hits, []);
  let r = search(db, projects, '0xabcdef0123456789');
  assert.deepEqual(r.hits.map((h) => h.kind), ['deposit']);
  assert.equal(r.hits[0]!.href, '/search?chain=ethereum&txid=0xABCDEF0123456789');
  assert.equal(r.hits[0]!.deposit?.logIndex, '3');
  r = search(db, projects, '0xabcdef01');
  assert.equal(r.hits.filter((h) => h.kind === 'deposit').length, 1);
  assert.equal(search(db, projects, 'aa11bb').hits.length, 0); // under 8: exact only
  r = search(db, projects, 'twallettwo');
  assert.deepEqual(r.hits.map((h) => [h.kind, h.project]).sort(), [['wallet', 'other'], ['wallet', 'zenith']]);
  r = search(db, projects, 'zenith');
  assert.deepEqual(r.hits.map((h) => h.kind), ['project']);
  // LIKE wildcards are literal
  assert.equal(search(db, projects, '0x%%%%%%%%').hits.length, 0);
});

test('credit check: matching, off without a URL, no_table, error never throws', async () => {
  const ev = [
    { network: 'ETHEREUM', txid: '0xabcdef', logIndex: '2', address: '0xw', status: 'PENDING', createdAt: null },
    { network: 'ETHEREUM', txid: '0xabcdef', logIndex: '3', address: '0xw', status: 'credited', createdAt: null },
  ];
  assert.equal(matchCredit({ txid: '0xABCDEF', logIndex: '3', to: '0xW' }, ev)?.status, 'credited');
  assert.equal(matchCredit({ txid: '0xABCDEF', logIndex: '2', to: '0xW' }, ev)?.status, 'PENDING');
  assert.equal(matchCredit({ txid: '0xABCDEF', logIndex: '9', to: '0xW' }, ev)?.status, 'credited'); // no index match: best status
  assert.equal(matchCredit({ txid: '0xother', logIndex: '3', to: '0xW' }, ev), null);

  const deps = [{ chain: 'ethereum' as const, txid: '0xA' }];
  const fail = (msg: string) => ({ readOnly: async () => Promise.reject(new Error(msg)) }) as any;
  assert.equal((await lookupCredits(fail('x'), 1, [{ chain: 'ethereum', url: null }], deps)).check, 'off');
  const nt = await lookupCredits(fail('relation "deposit_event" does not exist'), 1, [{ chain: 'ethereum', url: 'postgres://x' }], deps);
  assert.equal(nt.check, 'no_table');
  assert.equal(nt.checkedChains.size, 0);
  const er = await lookupCredits(fail('connection refused'), 1, [{ chain: 'ethereum', url: 'postgres://x' }], deps);
  assert.deepEqual([er.check, er.error], ['error', 'connection refused']);
  // batches: 600 txids (+ lowercase variants deduped) → 2 queries
  let calls = 0;
  const ok = { readOnly: async (_p: number, _c: string, _u: string, fn: any) => fn(async () => (calls++, [])) } as any;
  const many = Array.from({ length: 600 }, (_, i) => ({ chain: 'tron' as const, txid: `t${i}` }));
  const r = await lookupCredits(ok, 1, [{ chain: 'tron', url: 'postgres://a' }, { chain: 'ethereum', url: 'postgres://a' }], many);
  assert.equal(r.check, 'ok');
  assert.equal(calls, 2);
  assert.ok(r.checkedChains.has('ethereum'));
});

class FakeStreams implements StreamInspector {
  map = new Map<string, StreamReaders>();
  async readers(stream: string): Promise<StreamReaders> {
    return this.map.get(stream) ?? { groups: [], length: 0, error: null };
  }
  async memory() {
    return { used: 95, max: 100 };
  }
}

test('endpoints: health, delivery, search, trace (auth required, fake Dragonfly and Postgres)', async () => {
  const p = makePanel();
  const pw = await p.users.add('admin');
  const s = await login(p.app, 'admin', pw);
  assert.equal((await p.app.request('/api/health')).status, 401);
  await p.projects.create('zenith', 'Zenith', 'admin');
  p.projects.setChain('zenith', 'ethereum', { enabled: true, tenantId: 1, databaseUrl: 'postgres://u:secretpw@db/x' });
  seed(p.db);
  p.pg.answer = (text) => {
    if (/FROM deposit_event/.test(text)) return [{ network: 'ethereum', txid: '0xabcdef0123456789', log_index: '3', address: '0xwalletone', status: 'PENDING', created_at: null }];
    if (/count\(\*\)/.test(text)) return [{ n: 7 }];
    return [];
  };
  // the default app has no stream inspector: readers unknown, never an error
  const h = (await (await s.call('GET', '/api/health')).json()) as any;
  assert.ok(['ok', 'degraded', 'at_risk'].includes(h.verdict));
  assert.equal(h.pipeline.length >= 5, true);
  assert.equal(h.projects[0].slug, 'zenith');
  assert.equal(h.projects[0].notCredited, 1);
  assert.ok(h.problems.some((x: Problem) => x.id === 'credit:zenith'));

  const del = (await (await s.call('GET', '/api/projects/zenith/delivery')).json()) as any;
  assert.equal(del.creditCheck, 'ok');
  assert.equal(del.chains[0].chain, 'ethereum');
  assert.equal(del.chains[0].state, 'unknown');
  assert.equal(del.chains[0].inDb, 7);
  assert.equal(del.chains[0].detected24h, 1);
  assert.equal(del.notCredited[0].reason, 'PENDING in deposit_event');
  assert.doesNotMatch(JSON.stringify(del), /secretpw/);
  assert.equal((await s.call('GET', '/api/projects/nope/delivery')).status, 404);

  const sr = (await (await s.call('GET', '/api/search?q=0xabcdef0123456789')).json()) as any;
  assert.equal(sr.hits[0].kind, 'deposit');

  const tr = (await (await s.call('GET', '/api/deposits/ethereum/0xabcdef0123456789')).json()) as any;
  assert.deepEqual(tr.stages.map((x: any) => x.key), ['block', 'detected', 'published', 'read', 'credited']);
  assert.equal(tr.stages[4].state, 'failed'); // PENDING for 20 min
  assert.equal(tr.stages[3].state, 'done'); // the payments have a row
  assert.equal(tr.verdictLevel, 'risk');
  assert.equal((await s.call('GET', '/api/deposits/ethereum/0xnothing')).status, 404);
  assert.equal((await s.call('GET', '/api/deposits/nochain/0x1')).status, 404);

  // with a stream inspector: stalled reader and Dragonfly memory near the limit
  const streams = new FakeStreams();
  streams.map.set('ethereum:deposits:zenith', { groups: [group({ pending: 2, oldestPendingIdleMs: 9 * MIN })], length: 3, error: null });
  const svc = new HealthService({ db: p.db, hub: p.hub, projects: p.projects, projectDb: p.projectDb, streams, log: silentLogger });
  const h2 = await svc.health();
  assert.equal(h2.verdict, 'at_risk');
  assert.equal(h2.projects[0]!.readers.state, 'stalled');
  assert.ok(h2.problems.some((x) => x.id === 'reader:zenith:ethereum'));
  assert.ok(h2.capacity.some((c) => c.id === 'dragonfly-memory' && c.level === 'risk'));
  assert.equal(h2.pipeline.find((r) => r.chain === 'ethereum')!.readers.stalled, 1);
});

test('telegram alerts: opened once, cleared once, failure retried, token never in errors', async () => {
  const db = openDb(':memory:');
  const pr = (id: string, severity: Problem['severity'] = 'risk'): Problem => ({ id, severity, title: `t ${id}`, detail: 'd', since: null, href: '/x' });
  assert.deepEqual(diffProblems({}, [pr('a'), pr('i', 'info')]).opened.map((x) => x.id), ['a']);
  assert.match(alertText([pr('a')], [{ title: 'gone' }], 'https://hub.example/m/'), /\[RISK\] t a[\s\S]*https:\/\/hub\.example\/m\/x[\s\S]*\[CLEARED\] gone/);
  let problems: Problem[] = [pr('a')];
  const sent: string[] = [];
  let failNext = false;
  const a = new Alerter({
    db,
    log: silentLogger,
    token: '123:SECRET',
    chatId: '42',
    panelUrl: null,
    health: async () => ({ verdict: 'at_risk', checkedAt: new Date().toISOString(), problems, pipeline: [], projects: [], capacity: [] }),
    fetchFn: (async (url: string, init: RequestInit) => {
      if (failNext) return new Response('nope', { status: 500 });
      assert.match(url, /bot123:SECRET\/sendMessage$/);
      sent.push(JSON.parse(String(init.body)).text);
      return new Response('{}');
    }) as unknown as typeof fetch,
  });
  assert.deepEqual(await a.tick(), { opened: ['a'], cleared: [] });
  assert.deepEqual(await a.tick(), { opened: [], cleared: [] });
  problems = [];
  failNext = true;
  await assert.rejects(a.tick(), (e: Error) => !e.message.includes('SECRET'));
  failNext = false;
  assert.deepEqual(await a.tick(), { opened: [], cleared: ['a'] });
  assert.equal(sent.length, 2);
});
