import { test } from 'node:test';
import assert from 'node:assert/strict';
import { INTERNAL_TOKEN, internalGet, login, makePanel } from './helpers.ts';

async function setup(env: Record<string, string> = {}) {
  const p = makePanel(env);
  const pw = await p.users.add('admin');
  p.docker.add({ id: 'c-tron-idx', ip: '172.20.0.11', project: 'hubtest', service: 'tron-indexer', state: 'running', env: ['TRON_API_KEY=compose-key-abcd', 'TRON_NETWORK=mainnet', 'HUB_COMPONENT=tron-indexer'] });
  p.docker.add({ id: 'c-obs', ip: '172.20.0.12', project: 'hubtest', service: 'pumpfun-observer', state: 'running', env: ['HUB_DISABLED=1'] });
  p.docker.add({ id: 'c-node', ip: '172.20.0.13', project: 'hubtest', service: 'tron-node', state: 'running', env: [] });
  p.docker.add({ id: 'c-oneoff', project: 'hubtest', service: 'ton-indexer', state: 'running', env: [], oneoff: true });
  p.docker.add({ id: 'c-foreign', project: 'otherproject', service: 'tron-indexer', state: 'running', env: [] });
  await p.hub.poll();
  return { ...p, pw };
}

test('login: wrong password 401, CSRF header required, session cookie flags, me, logout', async () => {
  const p = await setup();
  const bad = await login(p.app, 'admin', 'nope');
  assert.equal(bad.res.status, 401);
  assert.deepEqual(await bad.res.json(), { error: 'invalid_credentials', message: 'wrong login or password' });
  const noCsrf = await p.app.request('/api/login', { method: 'POST', headers: { 'Content-Type': 'application/json' }, body: '{}' });
  assert.equal(noCsrf.status, 403);
  const s = await login(p.app, 'admin', p.pw);
  assert.equal(s.res.status, 200);
  assert.deepEqual(await s.res.json(), { user: { login: 'admin' } });
  const sc = s.res.headers.get('set-cookie')!;
  assert.match(sc, /^__Host-hub_session=/);
  assert.match(sc, /Path=\//);
  assert.doesNotMatch(sc, /Domain=/);
  assert.match(sc, /HttpOnly/);
  assert.match(sc, /Secure/);
  assert.match(sc, /SameSite=Strict/);
  assert.match(sc, /Max-Age=86400/);
  assert.deepEqual(await (await s.call('GET', '/api/me')).json(), { login: 'admin' });
  assert.equal((await p.app.request('/api/me')).status, 401);
  // a mutation without the header is refused even with a session
  assert.equal((await p.app.request('/api/logout', { method: 'POST', headers: { Cookie: s.cookie } })).status, 403);
  assert.equal((await s.call('POST', '/api/logout')).status, 204);
  assert.equal((await s.call('GET', '/api/me')).status, 401);
});

test('login rate limit: 10 failures per login', async () => {
  const p = await setup();
  for (let i = 0; i < 10; i++) assert.equal((await login(p.app, 'admin', 'x')).res.status, 401);
  const r = await login(p.app, 'admin', p.pw);
  assert.equal(r.res.status, 429);
  assert.ok(Number(r.res.headers.get('retry-after')) > 0);
});

test('disabled users and revoked sessions lose access', async () => {
  const p = await setup();
  const s = await login(p.app, 'admin', p.pw);
  assert.equal((await s.call('GET', '/api/me')).status, 200);
  const r = await s.call('POST', '/api/users/admin/revoke');
  assert.deepEqual(await r.json(), { ok: true, revoked: 1 });
  assert.equal((await s.call('GET', '/api/me')).status, 401);
  const s2 = await login(p.app, 'admin', p.pw);
  p.users.setDisabled('admin', true);
  assert.equal((await s2.call('GET', '/api/me')).status, 401);
  assert.equal((await login(p.app, 'admin', p.pw)).res.status, 401);
});

test('overview + detail: own project only, compose default off, masked env', async () => {
  const p = await setup();
  const s = await login(p.app, 'admin', p.pw);
  const ov = (await (await s.call('GET', '/api/overview')).json()) as any;
  const byId = Object.fromEntries(ov.components.map((c: any) => [c.id, c]));
  assert.equal(byId['tron-indexer'].container.id, 'c-tron-idx');
  assert.equal(byId['pumpfun-observer'].enabled, false); // HUB_DISABLED=1 in compose
  assert.equal(byId['ton-indexer'].container, null);
  const d = (await (await s.call('GET', '/api/components/tron-indexer')).json()) as any;
  const key = d.env.find((r: any) => r.key === 'TRON_API_KEY');
  assert.equal(key.default, '••••abcd');
  assert.equal(key.secret, true);
  assert.ok(d.modes.find((m: any) => m.id === 'trongrid'));
  assert.equal((await s.call('GET', '/api/components/nope')).status, 404);
  assert.deepEqual(await (await s.call('GET', '/api/components/nope')).json(), { error: 'unknown_component', message: 'unknown component "nope"' });
});

test('mode + env overrides reach /internal/env; secrets masked in the detail; reveal is audited', async () => {
  const p = await setup();
  const s = await login(p.app, 'admin', p.pw);
  let r = await s.call('PUT', '/api/components/tron-indexer/mode', { mode: 'trongrid', fields: { api_key: "grid'key-0000-9999" } });
  assert.equal(r.status, 200);
  r = await s.call('PUT', '/api/components/tron-indexer/env?apply=restart', { set: { TRON_CONFIRMATIONS: '25', TRON_NETWORK: '' } });
  assert.deepEqual(await r.json(), { ok: true, restarted: true });
  assert.ok(p.docker.calls.includes('restart c-tron-idx 30'));
  // the masked value sent back keeps the secret
  r = await s.call('PUT', '/api/components/tron-indexer/mode', { mode: 'trongrid', fields: { api_key: '••••9999' } });
  assert.equal(r.status, 200);
  const d = (await (await s.call('GET', '/api/components/tron-indexer')).json()) as any;
  assert.equal(d.mode, 'trongrid');
  assert.deepEqual(d.modeFields, { api_key: '••••9999' });
  assert.equal(d.env.find((x: any) => x.key === 'TRON_API_KEY').effective, '••••9999');
  assert.equal(d.env.find((x: any) => x.key === 'TRON_API_KEY').source, 'mode');
  assert.equal(d.env.find((x: any) => x.key === 'TRON_NETWORK').effective, null);

  const env = await internalGet(p.internal, 'tron-indexer', '172.20.0.11');
  assert.equal(env.status, 200);
  // without projects the tenants layer only unsets (TENANT_IDS and every TENANT_<n>_*): see projects.test.ts
  const text = (await env.text()).split('\n').filter((l) => !/^unset TENANT_/.test(l)).join('\n');
  assert.equal(
    text,
    [
      '# indexer-hub overlay for tron-indexer (mode trongrid)',
      "export TRON_API_KEY='grid'\\''key-0000-9999'",
      "export TRON_CONFIRMATIONS='25'",
      "export TRON_HTTP_ENDPOINTS='https://api.trongrid.io'",
      'unset TRON_NETWORK',
      '', // a mode save does not decide on/off: no HUB_DISABLED line until switched in the panel
    ].join('\n'),
  );
  assert.equal((await internalGet(p.internal, 'tron-indexer', '172.20.0.11', 'wrong')).status, 401);
  assert.equal((await internalGet(p.internal, 'nope', '172.20.0.11')).status, 404);
  // another component's container (or anyone else) does not get this overlay
  assert.equal((await internalGet(p.internal, 'tron-indexer', '172.20.0.12')).status, 403);
  assert.equal((await internalGet(p.internal, 'tron-indexer', '10.9.9.9')).status, 403);
  assert.equal((await p.internal.request('/internal/health')).status, 200);

  const rev = (await (await s.call('POST', '/api/components/tron-indexer/reveal', { key: 'TRON_API_KEY' })).json()) as any;
  assert.equal(rev.value, "grid'key-0000-9999");
  const audit = (await (await s.call('GET', '/api/audit?limit=50')).json()) as any;
  const actions = audit.entries.map((e: any) => e.action);
  assert.ok(actions.includes('component.reveal'));
  assert.ok(actions.includes('component.env'));
  assert.ok(actions.includes('component.mode'));
  assert.ok(!JSON.stringify(audit).includes('key-0000'), 'no secret value in the audit log');
});

test('env validation: bad key, reserved key, newline, unknown mode, missing required field', async () => {
  const p = await setup();
  const s = await login(p.app, 'admin', p.pw);
  const code = async (r: Response) => ((await r.json()) as any).error;
  assert.equal(await code(await s.call('PUT', '/api/components/tron-indexer/env', { set: { 'bad-key': 'x' } })), 'bad_key');
  assert.equal(await code(await s.call('PUT', '/api/components/tron-indexer/env', { set: { HUB_DISABLED: '0' } })), 'reserved_key');
  assert.equal(await code(await s.call('PUT', '/api/components/tron-indexer/env', { set: { A: 'x\ny' } })), 'bad_value');
  assert.equal(await code(await s.call('PUT', '/api/components/tron-indexer/mode', { mode: 'nope' })), 'unknown_mode');
  assert.equal(await code(await s.call('PUT', '/api/components/ethereum-indexer/mode', { mode: 'quicknode', fields: {} })), 'missing_field');
});

test('enable/disable: compose default off → explicit flag; disabling stops the container', async () => {
  const p = await setup();
  const s = await login(p.app, 'admin', p.pw);
  const get = async () => (await internalGet(p.internal, 'pumpfun-observer', '172.20.0.12')).text();
  assert.doesNotMatch(await get(), /HUB_DISABLED/);
  assert.equal((await s.call('PUT', '/api/components/pumpfun-observer/enabled', { enabled: true })).status, 200);
  assert.match(await get(), /^unset HUB_DISABLED$/m);
  assert.equal((await s.call('PUT', '/api/components/pumpfun-observer/enabled', { enabled: false })).status, 200);
  assert.match(await get(), /^export HUB_DISABLED='1'$/m);
  assert.ok(p.docker.calls.includes('stop c-obs 30'));
  // start of a switched-off wrapped component is refused
  assert.equal((await s.call('POST', '/api/components/pumpfun-observer/start')).status, 409);
});

test('actions only touch containers of the own project', async () => {
  const p = await setup();
  const s = await login(p.app, 'admin', p.pw);
  assert.equal((await s.call('POST', '/api/components/tron-indexer/restart')).status, 200);
  assert.equal((await s.call('POST', '/api/components/tron-node/stop')).status, 200);
  assert.deepEqual(p.docker.calls, ['restart c-tron-idx 30', 'stop c-node 180']);
  assert.equal((await s.call('POST', '/api/components/ton-indexer/restart')).status, 409); // no container
  const logs = (await (await s.call('GET', '/api/components/tron-indexer/logs?tail=5')).json()) as any;
  assert.deepEqual(logs, { lines: ['log of c-tron-idx tail 5'] });
});

test('prune: refused when one is already requested, else touches the flag', async () => {
  const p = await setup();
  const s = await login(p.app, 'admin', p.pw);
  let ls = '. .. config.conf';
  p.docker.execAnswer = (cmd) => ({ stdout: cmd[0] === 'sh' ? `${ls}\n#--pending--#\n` : '', stderr: '', exitCode: 0 });
  assert.equal((await s.call('POST', '/api/nodes/tron/prune')).status, 200);
  assert.deepEqual(p.docker.execs.at(-1), { id: 'c-node', cmd: ['touch', '/snapshot/.prune-requested'] });
  ls = '. .. .prune-requested';
  const r = await s.call('POST', '/api/nodes/tron/prune');
  assert.equal(r.status, 409);
  assert.equal(((await r.json()) as any).error, 'prune_busy');
});

test('routes + tokens: validation, seeding, apply pushes the Caddy config', async () => {
  const p = await setup({ HUB_NODE_HOST: 'node.example.com', HUB_HOOKS_HOST: 'hooks.example.com', NODE_TOKEN: 'node-token-value-0001' });
  assert.equal(p.edge.seedDefaults(), 4);
  assert.equal(p.edge.seedDefaults(), 0);
  const s = await login(p.app, 'admin', p.pw);
  const list = (await (await s.call('GET', '/api/routes')).json()) as any;
  assert.equal(list.routes.length, 4);
  const wallet = list.routes.find((r: any) => r.path_prefix === '/wallet/');
  assert.deepEqual([wallet.auth, wallet.auth_header, wallet.token_ids, wallet.enabled], ['token', 'X-Node-Token', ['env:NODE_TOKEN'], true]);
  const toks = (await (await s.call('GET', '/api/tokens')).json()) as any;
  assert.deepEqual(toks.tokens.map((t: any) => [t.id, t.name, t.source, t.last4]), [['env:NODE_TOKEN', 'node', 'env', '0001']]);
  assert.equal((await s.call('DELETE', '/api/tokens/env:NODE_TOKEN')).status, 403);

  const created = (await (await s.call('POST', '/api/tokens', { name: 'Payments' })).json()) as any;
  assert.equal(created.token.name, 'payments');
  assert.equal(created.value.length, 43);
  const bad = await s.call('POST', '/api/routes', { host: 'x y', path_prefix: '/a/', upstream: 'tron-node:8090' });
  assert.equal(bad.status, 400);
  assert.equal((await s.call('POST', '/api/routes', { host: 'node.example.com', path_prefix: '/wallet/', upstream: 'tron-node:8090' })).status, 409);
  const r = await s.call('POST', '/api/routes', {
    host: 'api.example.com',
    path_prefix: '/tron/',
    strip_prefix: true,
    upstream: 'tron-indexer:21040',
    auth: 'token',
    token_ids: [created.token.id],
    allow_ips: ['1.2.3.0/24'],
  });
  assert.equal(r.status, 200);
  const rb = (await r.json()) as any;
  assert.equal(rb.apply.ok, true);
  const cfg = p.pushed.at(-1) as any;
  const routes = cfg.apps.http.servers.public.routes;
  assert.equal(routes.length, 22); // healthz + 5 user (all host-bound) + 13 system + reserved 404 + panel + 404
  assert.equal(cfg.apps.http.servers.private.routes.length, 21); // no panel catch-all
  assert.ok(JSON.stringify(cfg).includes(created.value));
  assert.equal((await s.call('DELETE', `/api/tokens/${created.token.id}`)).status, 409); // in use
  const ap = (await (await s.call('POST', '/api/routes/apply')).json()) as any;
  assert.equal(ap.ok, true);
  const after = (await (await s.call('GET', '/api/routes')).json()) as any;
  assert.equal(after.lastApply.ok, true);
  assert.equal(after.lastApply.dirty, false);
  assert.equal((await s.call('DELETE', `/api/routes/${rb.route.id}`)).status, 200);
});

test('static: SPA fallback and API 404 as JSON', async () => {
  const p = await setup();
  const s = await login(p.app, 'admin', p.pw);
  const r = await s.call('GET', '/api/nope');
  assert.equal(r.status, 404);
  assert.equal(((await r.json()) as any).error, 'not_found');
  assert.equal((await p.app.request('/some/route')).status, 503); // web dir missing in tests
});
