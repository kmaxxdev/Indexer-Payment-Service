import { test } from 'node:test';
import assert from 'node:assert/strict';
import { readFileSync } from 'node:fs';
import path from 'node:path';
import { fileURLToPath } from 'node:url';
import { login, makePanel } from './helpers.ts';
import { dockerSkip, freePort, run, stop, waitFor } from './docker.ts';

const NODE_TOKEN = 'node-token-from-env-0001';

async function setup(env: Record<string, string> = {}) {
  const p = makePanel({ NODE_TOKEN, ...env });
  const pw = await p.users.add('admin');
  const s = await login(p.app, 'admin', pw);
  return { ...p, s };
}

const pathOf = (r: any) => r.match?.[0]?.path?.[0] ?? '(all)';
const hostOf = (r: any) => r.match?.[0]?.host?.[0] ?? '*';

test('system routes: generated for both servers, after host-bound user routes, before host-less ones; panel last on public only', async () => {
  const p = await setup();
  const panelTok = p.edge.createToken('node-payments', undefined, 'admin');
  p.edge.createToken('other', undefined, 'admin'); // not node-*: not accepted by the node routes
  p.edge.createRoute({ host: 'node.example.com', path_prefix: '/wallet/', upstream: 'tron-node:8090' });
  p.edge.createRoute({ host: '', path_prefix: '/extra/', upstream: 'tron-indexer:21040' });
  const cfg: any = p.edge.buildConfig();
  const pub = cfg.apps.http.servers.public.routes;
  const priv = cfg.apps.http.servers.private.routes;
  const order = (routes: any[]) => routes.map((r) => `${hostOf(r)} ${pathOf(r)}`);
  const sys = [
    '* /tron-node/walletsolidity/*',
    '* /tron-node/wallet/*',
    '* /v1/arbitrum/watch*',
    '* /v1/ethereum/watch*',
    '* /v1/optimism/watch*',
    '* /v1/polygon/watch*',
    '* /v1/solana/watch*',
    '* /v1/base/watch*',
    '* /v1/tron/watch*',
    '* /v1/bsc/watch*',
    '* /v1/ton/watch*',
    '* /hooks/sol/*',
    '* /hooks/ton/*',
  ]; // longest prefix first
  // then a 404 for the rest of the reserved prefixes (/v1/*, /hooks/*, /tron-node/*), before host-less user routes
  assert.deepEqual(order(pub), ['* /healthz', 'node.example.com /wallet/*', ...sys, '* /v1/*', '* /extra/*', '* (all)', '* (all)']);
  assert.deepEqual(order(priv), ['* /healthz', 'node.example.com /wallet/*', ...sys, '* /v1/*', '* /extra/*', '* (all)']);
  const reserved = pub.find((r: any) => pathOf(r) === '/v1/*');
  assert.deepEqual(reserved.match[0].path, ['/v1/*', '/hooks/*', '/tron-node/*']);
  assert.equal(reserved.handle[0].status_code, 404);
  assert.deepEqual(pub.at(-2).handle, [{ handler: 'reverse_proxy', upstreams: [{ dial: 'panel:8080' }] }]);
  assert.equal(pub.at(-1).handle[0].status_code, 404);
  assert.equal(priv.at(-1).handle[0].status_code, 404);
  assert.ok(!JSON.stringify(priv).includes('panel:8080'));

  const find = (prefix: string) => pub.find((r: any) => pathOf(r) === prefix);
  // /v1/<chain>/watch* → the indexer, /v1/<chain> stripped, no edge auth (the indexer checks the token)
  assert.deepEqual(find('/v1/tron/watch*').handle[0].routes, [
    { handle: [{ handler: 'rewrite', strip_path_prefix: '/v1/tron' }, { handler: 'reverse_proxy', upstreams: [{ dial: 'tron-indexer:21040' }] }] },
  ]);
  assert.equal(find('/v1/optimism/watch*').handle[0].routes[0].handle[1].upstreams[0].dial, 'optimism-indexer:21048');
  assert.deepEqual(find('/hooks/ton/*').handle[0].routes[0].handle, [
    { handler: 'rewrite', strip_path_prefix: '/hooks' },
    { handler: 'reverse_proxy', upstreams: [{ dial: 'ton-indexer:21042' }] },
  ]);
  // node routes: X-Node-Token with NODE_TOKEN + node-* panel tokens, 401 otherwise; header dropped; /tron-node stripped
  const node = find('/tron-node/walletsolidity/*').handle[0].routes;
  assert.deepEqual(node[0].match, [{ not: [{ header: { 'X-Node-Token': [NODE_TOKEN, panelTok.value] } }] }]);
  assert.deepEqual(node[0].handle, [{ handler: 'static_response', status_code: 401, body: 'unauthorized' }]);
  assert.deepEqual(node[1].handle, [
    { handler: 'headers', request: { delete: ['X-Node-Token'] } },
    { handler: 'rewrite', strip_path_prefix: '/tron-node' },
    { handler: 'reverse_proxy', upstreams: [{ dial: 'tron-node:8091' }] },
  ]);
});

test('node routes fail closed without any node token', async () => {
  const p = makePanel({});
  const cfg: any = p.edge.buildConfig();
  const r = cfg.apps.http.servers.private.routes.find((x: any) => pathOf(x) === '/tron-node/wallet/*');
  assert.deepEqual(r.handle[0].routes[0], { handle: [{ handler: 'static_response', status_code: 401, body: 'unauthorized' }], terminal: true });
});

test('GET /api/routes lists the system routes read-only; seeding from HUB_NODE_HOST / HUB_HOOKS_HOST still works', async () => {
  const p = await setup({ HUB_NODE_HOST: 'node.example.com', HUB_HOOKS_HOST: 'hooks.example.com', HUB_PUBLIC_HOST: 'hub.example.com' });
  assert.equal(p.edge.seedDefaults(), 4);
  const body = (await (await p.s.call('GET', '/api/routes')).json()) as any;
  assert.equal(body.routes.length, 4);
  assert.equal(body.system.length, 14);
  const ids = body.system.map((r: any) => r.id);
  assert.deepEqual(ids.slice(0, 9), ['tron', 'solana', 'ton', 'ethereum', 'bsc', 'polygon', 'base', 'arbitrum', 'optimism'].map((c) => `sys:v1-${c}`));
  assert.deepEqual(ids.slice(9), ['sys:hooks-sol', 'sys:hooks-ton', 'sys:tron-node-walletsolidity', 'sys:tron-node-wallet', 'sys:panel']);
  const wallet = body.system.find((r: any) => r.id === 'sys:tron-node-wallet');
  assert.deepEqual([wallet.path_prefix, wallet.upstream, wallet.auth, wallet.auth_header, wallet.token_ids], ['/tron-node/wallet/', 'tron-node:8090', 'token', 'X-Node-Token', ['env:NODE_TOKEN']]);
  assert.ok(!JSON.stringify(body).includes(NODE_TOKEN));
  // a system id is not a stored route
  assert.equal((await p.s.call('DELETE', '/api/routes/sys:panel')).status, 404);
  // warnings: a host-less "/" hides the panel
  await p.s.call('POST', '/api/routes', { host: '', path_prefix: '/', upstream: 'tron-indexer:21040' });
  const w = ((await (await p.s.call('GET', '/api/routes')).json()) as any).warnings;
  assert.ok(w.some((x: string) => x.includes('hides the panel')), JSON.stringify(w));
});

test('base.json: both listeners with /healthz', () => {
  const file = path.resolve(path.dirname(fileURLToPath(import.meta.url)), '..', '..', 'edge', 'base.json');
  const base = JSON.parse(readFileSync(file, 'utf8'));
  assert.equal(base.admin.listen, 'unix//run/edge/admin.sock');
  for (const [name, listen] of [
    ['public', ':8080'],
    ['private', ':8081'],
  ] as const) {
    const srv = base.apps.http.servers[name];
    assert.deepEqual(srv.listen, [listen]);
    assert.deepEqual(srv.routes[0].match, [{ path: ['/healthz'] }]);
  }
});

// ── against a real Caddy (the edge image's base) ──
const CADDY = 'caddy:2.10-alpine';

test('real Caddy: healthz on both, 401 on the node routes without the token, strip + header drop, panel only on public', { skip: dockerSkip(CADDY) }, async () => {
  const [pubPort, privPort, adminPort] = [await freePort(), await freePort(), await freePort()];
  // tron-node, tron-indexer and the panel resolve to the Caddy container itself, where extra
  // servers echo what they receive
  const boot = JSON.stringify({ admin: { listen: '0.0.0.0:2019' } });
  const id = run([
    '-p', `127.0.0.1:${pubPort}:8080`, '-p', `127.0.0.1:${privPort}:8081`, '-p', `127.0.0.1:${adminPort}:2019`,
    '--add-host', 'tron-node:127.0.0.1', '--add-host', 'tron-indexer:127.0.0.1', '--add-host', 'panel:127.0.0.1',
    CADDY, 'sh', '-c', `echo '${boot}' > /tmp/boot.json && exec caddy run --config /tmp/boot.json`,
  ]);
  try {
    await waitFor(async () => (await fetch(`http://127.0.0.1:${adminPort}/config/`)).ok);
    const p = makePanel({ NODE_TOKEN, HUB_PANEL_UPSTREAM: 'panel:9080', HUB_EDGE_ADMIN_LISTEN: '0.0.0.0:2019' });
    const echo = (port: number, who: string) => ({
      listen: [`:${port}`],
      routes: [{ handle: [{ handler: 'static_response', status_code: 200, body: `${who} {http.request.uri} token=[{http.request.header.X-Node-Token}]` }] }],
    });
    const cfg: any = p.edge.buildConfig();
    Object.assign(cfg.apps.http.servers, { node8090: echo(8090, 'node'), node8091: echo(8091, 'solidity'), indexer: echo(21040, 'tron-indexer'), panel: echo(9080, 'panel') });
    const load = await fetch(`http://127.0.0.1:${adminPort}/load`, { method: 'POST', headers: { 'Content-Type': 'application/json' }, body: JSON.stringify(cfg) });
    assert.equal(load.status, 200, await load.text());
    const get = async (port: number, p_: string, headers: Record<string, string> = {}) => {
      const r = await fetch(`http://127.0.0.1:${port}${p_}`, { headers });
      return `${r.status} ${(await r.text()).trim()}`;
    };
    for (const port of [pubPort, privPort]) {
      assert.equal(await get(port, '/healthz'), '200 ok');
      assert.equal(await get(port, '/tron-node/wallet/getnowblock'), '401 unauthorized');
      assert.equal(await get(port, '/tron-node/wallet/getnowblock', { 'X-Node-Token': 'wrong-token-value' }), '401 unauthorized');
      assert.equal(await get(port, '/tron-node/wallet/getnowblock', { 'X-Node-Token': NODE_TOKEN }), '200 node /wallet/getnowblock token=[]');
      assert.equal(await get(port, '/tron-node/walletsolidity/x', { 'X-Node-Token': NODE_TOKEN }), '200 solidity /walletsolidity/x token=[]');
      assert.equal(await get(port, '/v1/tron/watch/count?name=zenith'), '200 tron-indexer /watch/count?name=zenith token=[]');
    }
    assert.equal(await get(pubPort, '/api/me'), '200 panel /api/me token=[]');
    assert.equal(await get(privPort, '/api/me'), '404 not found');
    assert.equal(await get(privPort, '/v1/tron/status'), '404 not found'); // only /watch* is routed
  } finally {
    stop(id);
  }
});
