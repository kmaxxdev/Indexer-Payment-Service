import { test } from 'node:test';
import assert from 'node:assert/strict';
import { buildCaddyConfig, parseUpstream, type EdgeRoute } from '../src/server/edge.ts';

const base: Omit<EdgeRoute, 'id' | 'path_prefix' | 'upstream'> = {
  host: 'node.example.com',
  strip_prefix: false,
  auth: 'none',
  auth_header: 'X-Hub-Token',
  token_ids: [],
  allow_ips: [],
  enabled: true,
};

function routesOf(cfg: any): any[] {
  return cfg.apps.http.servers.public.routes;
}

test('server skeleton: admin socket, public :8080 + private :8081, trusted proxies, no auto https, healthz first, 404 last', () => {
  const cfg: any = buildCaddyConfig([], new Map(), { adminListen: 'unix//run/edge/admin.sock' });
  assert.equal(cfg.admin.listen, 'unix//run/edge/admin.sock');
  assert.deepEqual(Object.keys(cfg.apps.http.servers).sort(), ['private', 'public']);
  for (const [name, listen] of [
    ['public', ':8080'],
    ['private', ':8081'],
  ] as const) {
    const srv = cfg.apps.http.servers[name];
    assert.deepEqual(srv.listen, [listen]);
    assert.deepEqual(srv.automatic_https, { disable: true });
    assert.equal(srv.trusted_proxies.source, 'static');
    assert.ok(srv.trusted_proxies.ranges.includes('172.16.0.0/12'));
    const r = srv.routes;
    assert.equal(r.length, 2);
    // the public /healthz answers only the edge's own HEALTHCHECK (loopback, the immediate peer)
    assert.deepEqual(r[0].match, name === 'public' ? [{ path: ['/healthz'], remote_ip: { ranges: ['127.0.0.0/8', '::1/128'] } }] : [{ path: ['/healthz'] }]);
    assert.equal(r[0].handle[0].status_code, 200);
    assert.equal(r[1].match, undefined);
    assert.equal(r[1].handle[0].status_code, 404);
  }
});

test('longest prefix first, disabled routes left out', () => {
  const routes: EdgeRoute[] = [
    { ...base, id: 'a', path_prefix: '/', upstream: 'tron-node:8090' },
    { ...base, id: 'b', path_prefix: '/walletsolidity/', upstream: 'tron-node:8091' },
    { ...base, id: 'c', path_prefix: '/wallet/', upstream: 'tron-node:8090' },
    { ...base, id: 'd', path_prefix: '/wallet/x/', upstream: 'tron-node:8090', enabled: false },
    { ...base, id: 'e', host: '', path_prefix: '/walletsolidity/', upstream: 'tron-node:8091' },
  ];
  const r = routesOf(buildCaddyConfig(routes, new Map(), { adminListen: 'x' })).slice(1, -1);
  assert.deepEqual(
    r.map((x: any) => [x.match?.[0]?.host?.[0] ?? '*', x.match?.[0]?.path?.[0] ?? '(all)']),
    [
      ['node.example.com', '/walletsolidity/*'],
      ['node.example.com', '/wallet/*'],
      ['node.example.com', '(all)'],
      ['*', '/walletsolidity/*'], // host-less user routes go after the (here: no) system routes
    ],
  );
  for (const x of r) assert.equal(x.terminal, true);
});

test('IP allowlist → 403, token → 401, header dropped, prefix stripped, proxied', () => {
  const route: EdgeRoute = {
    ...base,
    id: 'r',
    path_prefix: '/api/',
    strip_prefix: true,
    upstream: 'tron-indexer:21040',
    auth: 'token',
    auth_header: 'X-Node-Token',
    token_ids: ['env:NODE_TOKEN', 'tok_1', 'tok_missing'],
    allow_ips: ['1.2.3.4', '10.0.0.0/8'],
  };
  const tokens = new Map([
    ['env:NODE_TOKEN', 'node-token-value-123'],
    ['tok_1', 'panel-token-value-456'],
  ]);
  const [, r] = routesOf(buildCaddyConfig([route], tokens, { adminListen: 'x' }));
  assert.deepEqual(r.match, [{ host: ['node.example.com'], path: ['/api/*'] }]);
  const sub = r.handle[0];
  assert.equal(sub.handler, 'subroute');
  const [ip, tok, proxy] = sub.routes;
  assert.deepEqual(ip.match, [{ not: [{ client_ip: { ranges: ['1.2.3.4', '10.0.0.0/8'] } }] }]);
  assert.equal(ip.handle[0].status_code, 403);
  assert.deepEqual(tok.match, [{ not: [{ header: { 'X-Node-Token': ['node-token-value-123', 'panel-token-value-456'] } }] }]);
  assert.equal(tok.handle[0].status_code, 401);
  assert.deepEqual(proxy.handle, [
    { handler: 'headers', request: { delete: ['X-Node-Token'] } },
    { handler: 'rewrite', strip_path_prefix: '/api' },
    { handler: 'reverse_proxy', upstreams: [{ dial: 'tron-indexer:21040' }] },
  ]);
});

test('a token route without any known token fails closed', () => {
  const route: EdgeRoute = { ...base, id: 'r', path_prefix: '/x/', upstream: 'tron-node:8090', auth: 'token', token_ids: ['gone'] };
  const [, r] = routesOf(buildCaddyConfig([route], new Map(), { adminListen: 'x' }));
  const first = r.handle[0].routes[0];
  assert.equal(first.match, undefined);
  assert.equal(first.handle[0].status_code, 401);
});

test('upstreams: service:port, http and https URLs', () => {
  assert.deepEqual(parseUpstream('tron-node:8090'), { dial: 'tron-node:8090', tls: false });
  assert.deepEqual(parseUpstream('http://10.0.0.5:9000'), { dial: '10.0.0.5:9000', tls: false });
  assert.deepEqual(parseUpstream('https://rpc.example.com'), { dial: 'rpc.example.com:443', tls: true });
  const route: EdgeRoute = { ...base, id: 'r', path_prefix: '/', upstream: 'https://rpc.example.com/' };
  const [, r] = routesOf(buildCaddyConfig([route], new Map(), { adminListen: 'x' }));
  const proxy = r.handle[0].routes.at(-1).handle.at(-1);
  assert.deepEqual(proxy.transport, { protocol: 'http', tls: {} });
  assert.equal(r.match[0].path, undefined);
});

test('tokens Caddy would read as wildcards or placeholders are never used', async () => {
  const { usableToken } = await import('../src/server/edge.ts');
  assert.equal(usableToken('abcdefgh123'), true);
  for (const v of ['*abcdefgh', 'abcdefgh*', 'abc{env.X}def', 'short']) assert.equal(usableToken(v), false, v);
});
