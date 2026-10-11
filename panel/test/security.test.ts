import { test } from 'node:test';
import assert from 'node:assert/strict';
import { randomBytes } from 'node:crypto';
import { clientIp, FailureLimiter, Gate } from '../src/server/auth.ts';
import { isReservedKey, validateSetting } from '../src/server/components.ts';
import { encrypt } from '../src/server/crypto.ts';
import { audit, checkMasterKey, openDb, pruneAudit } from '../src/server/db.ts';
import { buildCaddyConfig } from '../src/server/edge.ts';
import { cidrSet, ipBucket } from '../src/server/net.ts';
import { deniedUpstream } from '../src/server/routes.ts';
import { StateStore } from '../src/server/state.ts';
import { getComponent } from '../src/server/components.ts';
import { internalGet, login, makePanel } from './helpers.ts';

async function setup(env: Record<string, string> = {}) {
  const p = makePanel(env);
  const pw = await p.users.add('admin');
  p.docker.add({ id: 'c-node', ip: '172.20.0.13', project: 'hubtest', service: 'tron-node', state: 'running', env: [] });
  p.docker.add({ id: 'c-tron-idx', ip: '172.20.0.11', project: 'hubtest', service: 'tron-indexer', state: 'running', env: [] });
  await p.hub.poll();
  return { ...p, pw };
}

const XFF = (ip: string) => ({ 'X-Forwarded-For': ip });

// ── 1. login limiter ──
test('limiter: refund, LRU size cap', () => {
  const l = new FailureLimiter(3, 60_000, 2);
  l.fail('a', 1);
  l.fail('a', 2);
  l.refund('a');
  assert.equal(l.count('a', 3), 1);
  l.fail('b', 3);
  l.fail('c', 4); // evicts the least recently used key ('a')
  assert.equal(l.size, 2);
  assert.equal(l.count('a', 5), 0);
  assert.equal(l.count('c', 5), 1);
});

test('gate: 2 at once, a small queue, then null', async () => {
  const g = new Gate(2, 1);
  let release!: () => void;
  const hold = new Promise<void>((r) => (release = r));
  const a = g.run(() => hold);
  const b = g.run(() => hold);
  const c = g.run(async () => 'queued');
  assert.equal(await g.run(async () => 'x'), null); // 2 running + 1 queued = full
  release();
  assert.deepEqual(await c, { value: 'queued' });
  await a;
  await b;
  assert.deepEqual(await g.run(async () => 1), { value: 1 });
});

test('IPv6 buckets by /64', () => {
  assert.equal(ipBucket('2001:db8:1:2:3:4:5:6'), '2001:db8:1:2::/64');
  assert.equal(ipBucket('2001:db8:1:2::ff'), '2001:db8:1:2::/64');
  assert.equal(ipBucket('::ffff:1.2.3.4'), '1.2.3.4');
  assert.equal(ipBucket('5.6.7.8'), '5.6.7.8');
});

test('a stranger cannot lock the owner out; the IP that failed is limited', async () => {
  const p = await setup();
  const proxy = { incoming: { socket: { remoteAddress: '172.18.0.2', remotePort: 1, remoteFamily: 'IPv4' } } };
  const attempt = (password: string, ip: string) =>
    p.app.request(
      '/api/login',
      { method: 'POST', headers: { 'Content-Type': 'application/json', 'X-Requested-With': 'hub', ...XFF(ip) }, body: JSON.stringify({ login: 'admin', password }) },
      proxy,
    );
  for (let i = 0; i < 10; i++) assert.equal((await attempt('wrong', '6.6.6.6')).status, 401);
  assert.equal((await attempt(p.pw, '6.6.6.6')).status, 429); // the attacker's address is locked
  assert.equal((await attempt(p.pw, '1.1.1.1')).status, 200); // the owner from elsewhere is not
});

test('the attempt is counted before the password check (parallel guesses do not slip through)', async () => {
  const p = await setup();
  const tries = await Promise.all(Array.from({ length: 14 }, () => login(p.app, 'admin', 'wrong')));
  const codes = tries.map((t) => t.res.status);
  assert.equal(codes.filter((c) => c === 401).length, 10);
  assert.equal(codes.filter((c) => c === 429).length, 4);
});

test('a login that is not a valid name shares one bucket', async () => {
  const p = await setup();
  for (let i = 0; i < 10; i++) await login(p.app, `Bad Name ${i}`, 'x');
  assert.equal((await login(p.app, 'Other Bad', 'x')).res.status, 429);
});

test('audit pruning: 180 days, newest 1000 failed logins', () => {
  const db = openDb(':memory:');
  for (let i = 0; i < 1005; i++) audit(db, { actor: null, ip: null, action: 'login.failed', target: `u${i}` });
  audit(db, { actor: 'a', ip: null, action: 'login', target: 'a' });
  db.prepare("UPDATE audit SET at = '2020-01-01T00:00:00Z' WHERE target = 'a'").run();
  assert.equal(pruneAudit(db), 6);
  const left = db.prepare("SELECT MIN(target) AS t, COUNT(*) AS n FROM audit WHERE action = 'login.failed'").get() as { n: number };
  assert.equal(left.n, 1000);
  assert.equal((db.prepare("SELECT COUNT(*) AS n FROM audit WHERE action = 'login'").get() as { n: number }).n, 0);
});

// ── 2. PRUNE settings and the prune guard ──
test('PRUNE_* values are checked on tron-node', () => {
  assert.equal(validateSetting('tron-node', 'PRUNE_AT_GB', '400'), null);
  assert.ok(validateSetting('tron-node', 'PRUNE_AT_GB', '-1'));
  assert.ok(validateSetting('tron-node', 'PRUNE_AT_GB', '4 00'));
  assert.equal(validateSetting('tron-node', 'PRUNE_HOUR', '23'), null);
  assert.ok(validateSetting('tron-node', 'PRUNE_HOUR', '24'));
  assert.equal(validateSetting('tron-node', 'PRUNE_HEAP', '8g'), null);
  assert.equal(validateSetting('tron-node', 'PRUNE_HEAP', '4096M'), null);
  assert.ok(validateSetting('tron-node', 'PRUNE_HEAP', '8g; rm -rf /'));
  assert.equal(validateSetting('tron-node', 'PRUNE_HEAP', ''), null); // unset is fine
  assert.equal(validateSetting('tron-indexer', 'PRUNE_HOUR', 'x'), null);
});

test('tron-node stop/restart/disable and apply=restart are refused while a prune is in progress', async () => {
  const p = await setup();
  const s = await login(p.app, 'admin', p.pw);
  p.docker.execAnswer = (cmd) => ({ stdout: cmd[0] === 'sh' ? '. .. .prune-running\n#--pending--#\n' : '', stderr: '', exitCode: 0 });
  const err = async (r: Response) => [r.status, ((await r.json()) as any).error];
  assert.deepEqual(await err(await s.call('POST', '/api/components/tron-node/stop')), [409, 'prune_in_progress']);
  assert.deepEqual(await err(await s.call('POST', '/api/components/tron-node/restart')), [409, 'prune_in_progress']);
  assert.deepEqual(await err(await s.call('PUT', '/api/components/tron-node/enabled', { enabled: false })), [409, 'prune_in_progress']);
  assert.deepEqual(await err(await s.call('PUT', '/api/components/tron-node/env?apply=restart', { set: { PRUNE_AT_GB: '500' } })), [409, 'prune_in_progress']);
  assert.equal((await s.call('PUT', '/api/components/tron-node/env', { set: { PRUNE_AT_GB: '500' } })).status, 200); // saving alone is fine
  assert.equal((await s.call('PUT', '/api/components/tron-node/env', { set: { PRUNE_HOUR: '25' } })).status, 400);
  assert.equal((await s.call('POST', '/api/components/tron-node/restart?force=1')).status, 200);
  assert.equal((await s.call('POST', '/api/components/tron-node/stop', { force: true })).status, 200);
  assert.deepEqual(p.docker.calls, ['restart c-node 180', 'stop c-node 180']);
  assert.equal((await s.call('POST', '/api/components/tron-indexer/restart')).status, 200); // other components unaffected
});

// ── 3. undecryptable secrets ──
test('master key check: created, ok, mismatch', () => {
  const db = openDb(':memory:');
  const k = randomBytes(32);
  assert.equal(checkMasterKey(db, k), 'created');
  assert.equal(checkMasterKey(db, k), 'ok');
  assert.equal(checkMasterKey(db, randomBytes(32)), 'mismatch');
});

test('a broken stored value degrades to "skipped", never a crash', async () => {
  const p = await setup();
  const other = randomBytes(32);
  p.db.prepare("INSERT INTO env_overrides (component, key, value_enc, updated_at) VALUES ('tron-indexer', 'BROKEN', ?, 'x')").run(encrypt(other, 'v'));
  p.db.prepare("INSERT INTO env_overrides (component, key, value_enc, updated_at) VALUES ('tron-indexer', 'FINE', ?, 'x')").run(encrypt(p.cfg.masterKey, 'ok'));
  p.db.prepare("INSERT INTO component_state (id, enabled, mode, mode_fields_enc, updated_at) VALUES ('tron-indexer', 1, 'trongrid', ?, 'x')").run(encrypt(other, '{}'));
  p.db.prepare("INSERT INTO tokens (id, name, value_enc, created_at) VALUES ('tok_x', 'x', ?, 'x')").run(encrypt(other, 'value-value-value'));
  const body = await (await internalGet(p.internal, 'tron-indexer', '172.20.0.11')).text();
  assert.match(body, /^export FINE='ok'$/m);
  assert.doesNotMatch(body, /BROKEN/);
  const r = await p.edge.apply();
  assert.equal(r.ok, true);
  const st = new StateStore(p.db, p.cfg.masterKey);
  assert.deepEqual(st.get('tron-indexer')?.fields, {});
});

test('apply reports a build failure instead of throwing', async () => {
  const p = await setup();
  p.edge.buildConfig = () => {
    throw new Error('boom');
  };
  const r = await p.edge.apply();
  assert.deepEqual([r.ok, r.error], [false, 'boom']);
});

// ── 4. per-component internal auth ──
test('/internal/env answers only the container of that component', async () => {
  const p = await setup();
  assert.equal((await internalGet(p.internal, 'tron-indexer', '172.20.0.11')).status, 200);
  assert.equal((await internalGet(p.internal, 'tron-indexer', '::ffff:172.20.0.11')).status, 200);
  assert.equal((await internalGet(p.internal, 'tron-indexer', '172.20.0.13')).status, 403); // tron-node asking for the indexer
  // a recreated container with a new address is found again (re-resolve on miss)
  p.docker.containers.find((c) => c.id === 'c-tron-idx')!.ip = '172.20.0.99';
  await new Promise((r) => setTimeout(r, 1100));
  assert.equal((await internalGet(p.internal, 'tron-indexer', '172.20.0.99')).status, 200);
});

// ── 5. dangerous keys ──
test('dangerous and wrapper keys are refused', () => {
  for (const k of ['BASH_ENV', 'ENV', 'LD_PRELOAD', 'LD_LIBRARY_PATH', 'JAVA_TOOL_OPTIONS', '_JAVA_OPTIONS', 'JDK_JAVA_OPTIONS', 'PATH', 'IFS', 'PS4',
    'SHELLOPTS', 'BASHOPTS', 'PROMPT_COMMAND', 'HOME', 'TMPDIR', 'NODE_OPTIONS', 'GODEBUG', 'HUB_DISABLED', 'HUB_COMPONENT', 'HUB_ANYTHING'])
    assert.equal(isReservedKey(k), true, k);
  for (const k of ['TRON_API_KEY', 'ENVIRONMENT', 'PRUNE_HEAP', 'LDAP_URL']) assert.equal(isReservedKey(k), false, k);
});

test('PUT env refuses LD_PRELOAD with reserved_key', async () => {
  const p = await setup();
  const s = await login(p.app, 'admin', p.pw);
  const r = await s.call('PUT', '/api/components/tron-indexer/env', { set: { LD_PRELOAD: '/x.so' } });
  assert.deepEqual([r.status, ((await r.json()) as any).error], [400, 'reserved_key']);
});

// ── 6. trusted proxies ──
test('client IP with configured trusted proxies, rightmost untrusted hop', () => {
  const trusted = cidrSet(['10.0.0.0/8']);
  assert.equal(clientIp('10.0.0.2', '1.1.1.1, 2.2.2.2, 10.0.0.7', trusted), '2.2.2.2');
  assert.equal(clientIp('172.18.0.2', '1.1.1.1', trusted), '172.18.0.2'); // peer not trusted: header ignored
  const cfg: any = buildCaddyConfig([], new Map(), { adminListen: 'x', trustedProxies: ['10.0.0.0/8'] });
  assert.deepEqual(cfg.apps.http.servers.public.trusted_proxies.ranges, ['10.0.0.0/8']);
});

test('HUB_TRUSTED_PROXIES drives the panel and the pushed edge config', async () => {
  const p = await setup({ HUB_TRUSTED_PROXIES: '10.1.0.0/16' });
  assert.deepEqual(p.cfg.trustedProxies, ['10.1.0.0/16']);
  await p.edge.apply();
  assert.deepEqual((p.pushed.at(-1) as any).apps.http.servers.public.trusted_proxies.ranges, ['10.1.0.0/16']);
  assert.throws(() => makePanel({ HUB_TRUSTED_PROXIES: 'nope' }));
});

// ── 7. routes: case, warnings ──
test('route uniqueness ignores case; a host-less longer prefix is warned about', async () => {
  const p = await setup();
  const s = await login(p.app, 'admin', p.pw);
  assert.equal((await s.call('POST', '/api/routes', { host: 'Node.Example.com', path_prefix: '/Wallet/', upstream: 'tron-node:8090' })).status, 200);
  assert.equal((await s.call('POST', '/api/routes', { host: 'node.example.com', path_prefix: '/wallet/', upstream: 'tron-node:8090' })).status, 409);
  const r = (await (await s.call('POST', '/api/routes', { host: '', path_prefix: '/wallet/sub/', upstream: 'tron-node:8091' })).json()) as any;
  assert.equal(r.warnings.length, 1);
  assert.match(r.warnings[0], /node\.example\.com/);
  const list = (await (await s.call('GET', '/api/routes')).json()) as any;
  assert.equal(list.warnings.length, 1);
});

// ── 8. upstream deny list ──
test('custom upstreams that loop or reach host-local services are refused', async () => {
  for (const u of ['http://panel:8080', 'http://edge:8080', 'http://localhost:1', 'http://LOCALHOST.:1', 'http://127.0.0.1:2375', 'http://127.1.2.3',
    'http://[::1]:80', 'http://169.254.169.254', 'http://0.0.0.0:80', 'https://foo.localhost'])
    assert.ok(deniedUpstream(u), u);
  for (const u of ['http://10.0.0.5:9000', 'https://rpc.example.com', 'tron-node:8090']) assert.equal(deniedUpstream(u), null, u);
  const p = await setup();
  const s = await login(p.app, 'admin', p.pw);
  const r = await s.call('POST', '/api/routes', { host: 'a.example.com', path_prefix: '/', upstream: 'http://169.254.169.254' });
  assert.deepEqual([r.status, ((await r.json()) as any).error], [400, 'upstream_not_allowed']);
});

// ── 9. cookie ──
test('insecure mode keeps the plain cookie name', async () => {
  const p = await setup({ HUB_INSECURE_COOKIE: '1' });
  const s = await login(p.app, 'admin', p.pw);
  const sc = s.res.headers.get('set-cookie')!;
  assert.match(sc, /^hub_session=/);
  assert.doesNotMatch(sc, /Secure/);
  assert.equal((await s.call('GET', '/api/me')).status, 200);
});

// ── 12. enabled default without a container ──
test('without an inspectable container the registry default applies and a mode save leaves on/off alone', async () => {
  const p = makePanel();
  await p.users.add('admin');
  await p.hub.poll(); // no containers at all
  assert.equal(p.hub.enabledDefault('pumpfun-observer'), false);
  assert.equal(p.hub.enabledDefault('tron-indexer'), true);
  p.state.setMode(getComponent('pumpfun-observer')!, 'helius', { api_key: 'k-123456789' }, 'admin');
  assert.equal(p.state.get('pumpfun-observer')!.enabled, null);
  assert.equal(p.hub.enabled('pumpfun-observer'), false);
  assert.doesNotMatch(p.hub.wrapperEnv('pumpfun-observer'), /HUB_DISABLED/);
  p.state.setEnabled('pumpfun-observer', true, 'admin');
  assert.match(p.hub.wrapperEnv('pumpfun-observer'), /^unset HUB_DISABLED$/m);
});
