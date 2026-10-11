import { test } from 'node:test';
import assert from 'node:assert/strict';
import { readFileSync } from 'node:fs';
import path from 'node:path';
import { fileURLToPath } from 'node:url';
import { login, makePanel } from './helpers.ts';
import { dockerSkip, exec, freePort, run, stop, waitFor } from './docker.ts';

const NODE_TOKEN = 'node-token-from-env-0001';
const MASK = 'Adm1n_mask-0f3c9a';

async function setup(env: Record<string, string> = {}) {
  const p = makePanel({ NODE_TOKEN, ...env });
  const pw = await p.users.add('admin');
  const s = await login(p.app, 'admin', pw);
  return { ...p, s };
}

const matchOf = (r: any) => r.match?.[0] ?? {};
const pathOf = (r: any) => matchOf(r).path?.[0] ?? matchOf(r).path_regexp?.pattern ?? '(all)';
const hostOf = (r: any) => matchOf(r).host?.[0] ?? '*';
const order = (routes: any[]) => routes.map((r) => `${hostOf(r)} ${pathOf(r)}`);

// longest prefix first (ties: by path)
const SYS = [
  '* /node/tron/walletsolidity/*',
  '* /node/tron/wallet/*',
  '* /v1/arbitrum/watch*',
  '* /v1/ethereum/watch*',
  '* /v1/optimism/watch*',
  '* /v1/polygon/watch*',
  '* /v1/solana/watch*',
  '* /hooks/solana/*',
  '* /v1/base/watch*',
  '* /v1/tron/watch*',
  '* /v1/bsc/watch*',
  '* /v1/ton/watch*',
  '* /hooks/ton/*',
];

test('system routes: generated for both servers, after host-bound user routes, before host-less ones; panel last on public only', async () => {
  const p = await setup();
  const panelTok = p.edge.createToken('node-payments', undefined, 'admin');
  p.edge.createToken('other', undefined, 'admin'); // not node-*: not accepted by the node routes
  p.edge.createRoute({ host: 'node.example.com', path_prefix: '/wallet/', upstream: 'tron-node:8090' });
  p.edge.createRoute({ host: '', path_prefix: '/extra/', upstream: 'tron-indexer:21040' });
  const cfg: any = p.edge.buildConfig();
  const pub = cfg.apps.http.servers.public.routes;
  const priv = cfg.apps.http.servers.private.routes;
  // then "no route" for the rest of the reserved prefixes (/v1/*, /hooks/*, /node/*), before host-less user routes
  assert.deepEqual(order(pub), ['* /healthz', 'node.example.com /wallet/*', ...SYS, '* /v1/*', '* /extra/*', '* (all)', '* (all)']);
  assert.deepEqual(order(priv), ['* /healthz', 'node.example.com /wallet/*', ...SYS, '* /v1/*', '* /extra/*', '* (all)']);
  const reserved = pub.find((r: any) => pathOf(r) === '/v1/*');
  assert.deepEqual(reserved.match[0].path, ['/v1/*', '/hooks/*', '/node/*']);
  assert.equal(reserved.handle[0].status_code, 404);
  assert.deepEqual(pub.at(-2).handle, [{ handler: 'reverse_proxy', upstreams: [{ dial: 'panel:8080' }] }]);
  assert.equal(pub.at(-1).handle[0].status_code, 404);
  assert.equal(priv.at(-1).handle[0].status_code, 404);
  assert.ok(!JSON.stringify(priv).includes('panel:8080'));
  // /healthz: loopback only on public (the edge's own HEALTHCHECK, by the immediate peer), anyone on private
  assert.deepEqual(pub[0].match, [{ path: ['/healthz'], remote_ip: { ranges: ['127.0.0.0/8', '::1/128'] } }]);
  assert.deepEqual(priv[0].match, [{ path: ['/healthz'] }]);

  const find = (prefix: string) => pub.find((r: any) => pathOf(r) === prefix);
  // /v1/<chain>/watch* → the indexer, /v1/<chain> stripped, no edge auth (the indexer checks the token)
  assert.deepEqual(find('/v1/tron/watch*').handle[0].routes, [
    { handle: [{ handler: 'rewrite', strip_path_prefix: '/v1/tron' }, { handler: 'reverse_proxy', upstreams: [{ dial: 'tron-indexer:21040' }] }] },
  ]);
  assert.equal(find('/v1/optimism/watch*').handle[0].routes[0].handle[1].upstreams[0].dial, 'optimism-indexer:21048');
  // webhooks by network name → the indexer's own receiver path
  assert.deepEqual(find('/hooks/solana/*').handle[0].routes[0].handle, [
    { handler: 'rewrite', path_regexp: [{ find: '^/hooks/solana', replace: '/sol' }] },
    { handler: 'reverse_proxy', upstreams: [{ dial: 'sol-indexer:21041' }] },
  ]);
  assert.deepEqual(find('/hooks/ton/*').handle[0].routes[0].handle, [
    { handler: 'rewrite', path_regexp: [{ find: '^/hooks/ton', replace: '/ton' }] },
    { handler: 'reverse_proxy', upstreams: [{ dial: 'ton-indexer:21042' }] },
  ]);
  assert.equal(find('/hooks/sol/*'), undefined);
  assert.ok(!JSON.stringify(cfg).includes('/tron-node'));
  // node routes: X-Node-Token with NODE_TOKEN + node-* panel tokens, 401 otherwise; header dropped; /node/tron stripped
  const node = find('/node/tron/walletsolidity/*').handle[0].routes;
  assert.deepEqual(node[0].match, [{ not: [{ header: { 'X-Node-Token': [NODE_TOKEN, panelTok.value] } }] }]);
  assert.deepEqual(node[0].handle, [{ handler: 'static_response', status_code: 401, body: 'unauthorized' }]);
  assert.deepEqual(node[1].handle, [
    { handler: 'headers', request: { delete: ['X-Node-Token'] } },
    { handler: 'rewrite', strip_path_prefix: '/node/tron' },
    { handler: 'reverse_proxy', upstreams: [{ dial: 'tron-node:8091' }] },
  ]);
  assert.equal(find('/node/tron/wallet/*').handle[0].routes[1].handle[2].upstreams[0].dial, 'tron-node:8090');
});

test('admin mask: the panel only under /<mask>/ (before host-less user routes), 308 for /<mask>, decoy for every miss; private untouched', async () => {
  const p = await setup({ HUB_PANEL_MASK: MASK });
  p.edge.createRoute({ host: 'node.example.com', path_prefix: '/wallet/', upstream: 'tron-node:8090' });
  p.edge.createRoute({ host: '', path_prefix: '/extra/', upstream: 'tron-indexer:21040' });
  const cfg: any = p.edge.buildConfig();
  const pub = cfg.apps.http.servers.public.routes;
  const priv = cfg.apps.http.servers.private.routes;
  assert.deepEqual(order(pub), [
    '* (all)', // drops `Server: Caddy`
    '* /healthz',
    'node.example.com /wallet/*',
    ...SYS,
    '* /v1/*',
    `* ^/${MASK}$`,
    `* ^/${MASK}/`,
    '* /extra/*',
    '* (all)',
  ]);
  assert.deepEqual(pub[0], { handle: [{ handler: 'headers', response: { delete: ['Server'], deferred: true } }] });
  assert.deepEqual(pub[1].match[0].remote_ip, { ranges: ['127.0.0.0/8', '::1/128'] });
  const decoy = {
    handle: [
      {
        handler: 'static_response',
        status_code: 503,
        headers: { 'Content-Type': ['text/plain; charset=utf-8'], 'X-Content-Type-Options': ['nosniff'] },
        body: 'no available server\n',
      },
    ],
    terminal: true,
  };
  const reserved = pub.find((r: any) => pathOf(r) === '/v1/*');
  assert.deepEqual(reserved, { match: [{ path: ['/v1/*', '/hooks/*', '/node/*'] }], ...decoy });
  assert.deepEqual(pub.at(-1), decoy);
  assert.deepEqual(pub.find((r: any) => pathOf(r) === `^/${MASK}$`), {
    match: [{ path_regexp: { pattern: `^/${MASK}$` } }],
    handle: [{ handler: 'static_response', status_code: 308, headers: { Location: [`/${MASK}/`] } }],
    terminal: true,
  });
  assert.deepEqual(pub.find((r: any) => pathOf(r) === `^/${MASK}/`).handle, [
    { handler: 'rewrite', strip_path_prefix: `/${MASK}` },
    { handler: 'reverse_proxy', upstreams: [{ dial: 'panel:8080' }] },
  ]);
  // no catch-all panel anywhere
  assert.equal(pub.filter((r: any) => JSON.stringify(r).includes('panel:8080')).length, 1);
  // the private server: same system routes, no panel, no decoy, no mask
  assert.deepEqual(order(priv), ['* /healthz', 'node.example.com /wallet/*', ...SYS, '* /v1/*', '* /extra/*', '* (all)']);
  assert.deepEqual(priv[0].match, [{ path: ['/healthz'] }]);
  const privText = JSON.stringify(priv);
  for (const s of ['panel:8080', MASK, 'no available server', 'remote_ip', 'Server']) assert.ok(!privText.includes(s), s);
  assert.equal(priv.at(-1).handle[0].body, 'not found');

  // HUB_MASK_DECOY=404: Traefik's "no router" answer instead
  const p404 = makePanel({ HUB_PANEL_MASK: MASK, HUB_MASK_DECOY: '404' });
  const pub404 = (p404.edge.buildConfig() as any).apps.http.servers.public.routes;
  for (const r of [pub404.at(-1), pub404.find((x: any) => pathOf(x) === '/v1/*')]) {
    assert.equal(r.handle[0].status_code, 404);
    assert.equal(r.handle[0].body, '404 page not found\n');
  }
});

test('node routes fail closed without any node token', async () => {
  const p = makePanel({});
  const cfg: any = p.edge.buildConfig();
  const r = cfg.apps.http.servers.private.routes.find((x: any) => pathOf(x) === '/node/tron/wallet/*');
  assert.deepEqual(r.handle[0].routes[0], { handle: [{ handler: 'static_response', status_code: 401, body: 'unauthorized' }], terminal: true });
});

test('GET /api/routes lists the system routes read-only; seeding from HUB_NODE_HOST / HUB_HOOKS_HOST still works', async () => {
  const p = await setup({ HUB_NODE_HOST: 'node.example.com', HUB_HOOKS_HOST: 'hooks.example.com', HUB_PUBLIC_HOST: 'hub.example.com' });
  assert.equal(p.edge.seedDefaults(), 4);
  const body = (await (await p.s.call('GET', '/api/routes')).json()) as any;
  assert.equal(body.routes.length, 4);
  assert.deepEqual(body.routes.map((r: any) => `${r.host}${r.path_prefix}`).sort(), [
    'hooks.example.com/sol/',
    'hooks.example.com/ton/',
    'node.example.com/wallet/',
    'node.example.com/walletsolidity/',
  ]);
  assert.equal(body.system.length, 14);
  const ids = body.system.map((r: any) => r.id);
  assert.deepEqual(ids.slice(0, 9), ['tron', 'solana', 'ton', 'ethereum', 'bsc', 'polygon', 'base', 'arbitrum', 'optimism'].map((c) => `sys:v1-${c}`));
  assert.deepEqual(ids.slice(9), ['sys:hooks-solana', 'sys:hooks-ton', 'sys:node-tron-walletsolidity', 'sys:node-tron-wallet', 'sys:panel']);
  const wallet = body.system.find((r: any) => r.id === 'sys:node-tron-wallet');
  assert.deepEqual([wallet.path_prefix, wallet.upstream, wallet.auth, wallet.auth_header, wallet.token_ids], ['/node/tron/wallet/', 'tron-node:8090', 'token', 'X-Node-Token', ['env:NODE_TOKEN']]);
  const sol = body.system.find((r: any) => r.id === 'sys:hooks-solana');
  assert.deepEqual([sol.path_prefix, sol.upstream], ['/hooks/solana/', 'sol-indexer:21041']);
  assert.match(sol.note, /\/sol\/helius/);
  const panel = body.system.find((r: any) => r.id === 'sys:panel');
  assert.deepEqual([panel.path_prefix, panel.strip_prefix], ['/', false]);
  assert.ok(!JSON.stringify(body).includes(NODE_TOKEN));
  // a system id is not a stored route
  assert.equal((await p.s.call('DELETE', '/api/routes/sys:panel')).status, 404);
  // warnings: a host-less "/" hides the panel
  await p.s.call('POST', '/api/routes', { host: '', path_prefix: '/', upstream: 'tron-indexer:21040' });
  const w = ((await (await p.s.call('GET', '/api/routes')).json()) as any).warnings;
  assert.ok(w.some((x: string) => x.includes('hides the panel')), JSON.stringify(w));
});

test('GET /api/routes under the mask: sys:panel at /<mask>/ with the decoy noted; a host-less "/" takes the decoy, not the panel', async () => {
  const p = await setup({ HUB_PANEL_MASK: MASK, HUB_PUBLIC_HOST: 'hub.example.com' });
  const body = (await (await p.s.call('GET', '/api/routes')).json()) as any;
  const panel = body.system.find((r: any) => r.id === 'sys:panel');
  assert.deepEqual([panel.path_prefix, panel.strip_prefix, panel.upstream], [`/${MASK}/`, true, 'panel:8080']);
  assert.match(panel.note, /503 "no available server"/);
  await p.s.call('POST', '/api/routes', { host: '', path_prefix: '/', upstream: 'tron-indexer:21040' });
  await p.s.call('POST', '/api/routes', { host: 'hub.example.com', path_prefix: `/${MASK}/`, upstream: 'tron-indexer:21040' });
  const w = ((await (await p.s.call('GET', '/api/routes')).json()) as any).warnings as string[];
  assert.ok(w.some((x) => x.includes('instead of the decoy')), JSON.stringify(w));
  assert.ok(w.some((x) => x.includes('hides the panel on hub.example.com')), JSON.stringify(w));
  assert.ok(!w.some((x) => x.includes('hides the panel on the public server')), JSON.stringify(w));
});

test('base.json: both listeners with /healthz, the public one loopback only and an empty-proxy answer until the first push', () => {
  const file = path.resolve(path.dirname(fileURLToPath(import.meta.url)), '..', '..', 'edge', 'base.json');
  const base = JSON.parse(readFileSync(file, 'utf8'));
  assert.equal(base.admin.listen, 'unix//run/edge/admin.sock');
  const pub = base.apps.http.servers.public;
  assert.deepEqual(pub.listen, [':8080']);
  assert.deepEqual(pub.routes[1].match, [{ path: ['/healthz'], remote_ip: { ranges: ['127.0.0.0/8', '::1/128'] } }]);
  assert.deepEqual([pub.routes.at(-1).handle[0].status_code, pub.routes.at(-1).handle[0].body], [503, 'no available server\n']);
  const priv = base.apps.http.servers.private;
  assert.deepEqual(priv.listen, [':8081']);
  assert.deepEqual(priv.routes[0].match, [{ path: ['/healthz'] }]);
});

// ── against a real Caddy (the edge image's base) ──
const CADDY = 'caddy:2.10-alpine';

test('real Caddy: admin mask + decoy, healthz loopback only, webhooks by network, node routes, private server unaffected', { skip: dockerSkip(CADDY) }, async () => {
  const [pubPort, privPort, adminPort] = [await freePort(), await freePort(), await freePort()];
  // the upstreams resolve to the Caddy container itself, where extra servers echo what they receive
  const boot = JSON.stringify({ admin: { listen: '0.0.0.0:2019' } });
  const hosts = ['tron-node', 'tron-indexer', 'sol-indexer', 'ton-indexer', 'panel'].flatMap((h) => ['--add-host', `${h}:127.0.0.1`]);
  const id = run([
    '-p', `127.0.0.1:${pubPort}:8080`, '-p', `127.0.0.1:${privPort}:8081`, '-p', `127.0.0.1:${adminPort}:2019`,
    ...hosts,
    CADDY, 'sh', '-c', `echo '${boot}' > /tmp/boot.json && exec caddy run --config /tmp/boot.json`,
  ]);
  try {
    await waitFor(async () => (await fetch(`http://127.0.0.1:${adminPort}/config/`)).ok);
    const echo = (port: number, who: string) => ({
      listen: [`:${port}`],
      routes: [{ handle: [{ handler: 'static_response', status_code: 200, body: `${who} {http.request.uri} token=[{http.request.header.X-Node-Token}]` }] }],
    });
    const load = async (env: Record<string, string>) => {
      const p = makePanel({ NODE_TOKEN, HUB_PANEL_UPSTREAM: 'panel:9080', HUB_EDGE_ADMIN_LISTEN: '0.0.0.0:2019', ...env });
      const cfg: any = p.edge.buildConfig();
      Object.assign(cfg.apps.http.servers, {
        node8090: echo(8090, 'node'),
        node8091: echo(8091, 'solidity'),
        tronIndexer: echo(21040, 'tron-indexer'),
        solIndexer: echo(21041, 'sol-indexer'),
        tonIndexer: echo(21042, 'ton-indexer'),
        panel: echo(9080, 'panel'),
      });
      const r = await fetch(`http://127.0.0.1:${adminPort}/load`, { method: 'POST', headers: { 'Content-Type': 'application/json' }, body: JSON.stringify(cfg) });
      assert.equal(r.status, 200, await r.text());
    };
    const req = async (port: number, p_: string, headers: Record<string, string> = {}) => fetch(`http://127.0.0.1:${port}${p_}`, { headers, redirect: 'manual' });
    const get = async (port: number, p_: string, headers: Record<string, string> = {}) => {
      const r = await req(port, p_, headers);
      return `${r.status} ${(await r.text()).trim()}`;
    };

    await load({ HUB_PANEL_MASK: MASK });
    // the decoy: exactly Traefik's empty-proxy answer, no trace of Caddy
    for (const miss of ['/', '/api/me', '/index.html', '/healthz', '/v1/tron/status', '/v1', '/hooks/sol/helius', '/tron-node/wallet/x', '/node/other', `/${MASK.toUpperCase()}/api/me`, `/${MASK}x/api/me`]) {
      const r = await req(pubPort, miss);
      assert.equal(r.status, 503, miss);
      assert.equal(await r.text(), 'no available server\n', miss);
      assert.equal(r.headers.get('content-type'), 'text/plain; charset=utf-8', miss);
      assert.equal(r.headers.get('x-content-type-options'), 'nosniff', miss);
      assert.equal(r.headers.get('server'), null, miss);
    }
    // /healthz from inside the container (the HEALTHCHECK) still answers
    assert.equal(exec(id, ['wget', '-qO-', 'http://127.0.0.1:8080/healthz']).trim(), 'ok');
    // the panel under the mask, prefix stripped
    assert.equal(await get(pubPort, `/${MASK}/api/me`), '200 panel /api/me token=[]');
    assert.equal(await get(pubPort, `/${MASK}/`), '200 panel / token=[]');
    assert.equal(await get(pubPort, `/${MASK}/projects/zenith?tab=chains`), '200 panel /projects/zenith?tab=chains token=[]');
    const redir = await req(pubPort, `/${MASK}`);
    assert.equal(redir.status, 308);
    assert.equal(redir.headers.get('location'), `/${MASK}/`);
    for (const port of [pubPort, privPort]) {
      // webhooks by network name → the indexers' receiver paths
      assert.equal(await get(port, '/hooks/solana/helius'), '200 sol-indexer /sol/helius token=[]');
      assert.equal(await get(port, '/hooks/solana/helius/2'), '200 sol-indexer /sol/helius/2 token=[]');
      assert.equal(await get(port, '/hooks/ton/tonapi/s3cret?x=1'), '200 ton-indexer /ton/tonapi/s3cret?x=1 token=[]');
      // the TRON node: X-Node-Token only (header), dropped before proxying, /node/tron stripped
      assert.equal(await get(port, '/node/tron/wallet/getnowblock'), '401 unauthorized');
      assert.equal(await get(port, '/node/tron/wallet/getnowblock', { 'X-Node-Token': 'wrong-token-value' }), '401 unauthorized');
      assert.equal(await get(port, `/node/tron/wallet/getnowblock?X-Node-Token=${NODE_TOKEN}`), '401 unauthorized');
      assert.equal(await get(port, '/node/tron/wallet/getnowblock', { 'X-Node-Token': NODE_TOKEN }), '200 node /wallet/getnowblock token=[]');
      assert.equal(await get(port, '/node/tron/walletsolidity/x', { 'X-Node-Token': NODE_TOKEN }), '200 solidity /walletsolidity/x token=[]');
      assert.equal(await get(port, '/v1/tron/watch/count?name=zenith'), '200 tron-indexer /watch/count?name=zenith token=[]');
    }
    // the private server: no panel, no mask, no decoy; /healthz for anyone
    assert.equal(await get(privPort, '/healthz'), '200 ok');
    for (const miss of ['/', '/api/me', `/${MASK}/api/me`, '/v1/tron/status', '/hooks/sol/helius']) assert.equal(await get(privPort, miss), '404 not found', miss);

    // HUB_MASK_DECOY=404: Traefik's "no router" answer
    await load({ HUB_PANEL_MASK: MASK, HUB_MASK_DECOY: '404' });
    for (const miss of ['/', '/healthz', '/v1/tron/status']) {
      const r = await req(pubPort, miss);
      assert.deepEqual([r.status, await r.text(), r.headers.get('server')], [404, '404 page not found\n', null], miss);
    }
    assert.equal(await get(pubPort, `/${MASK}/api/me`), '200 panel /api/me token=[]');

    // no mask: the panel is the public catch-all (as before), /healthz from outside goes to it too
    await load({});
    assert.equal(await get(pubPort, '/api/me'), '200 panel /api/me token=[]');
    assert.equal(await get(pubPort, '/healthz'), '200 panel /healthz token=[]');
    assert.equal(await get(pubPort, '/v1/tron/status'), '404 not found');
    assert.equal(await get(privPort, '/api/me'), '404 not found');
  } finally {
    stop(id);
  }
});
