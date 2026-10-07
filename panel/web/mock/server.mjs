// Throwaway mock of the panel API (docs/PLAN.md shapes) for clicking through the UI without the real
// server. Serves ../dist as an SPA and /api from memory. Login: any login, password "hub".
//   pnpm build && node mock/server.mjs   →  http://127.0.0.1:8099
import { createServer } from 'node:http';
import { readFile } from 'node:fs/promises';
import { extname, join, normalize } from 'node:path';
import { fileURLToPath } from 'node:url';

const PORT = Number(process.env.MOCK_PORT ?? 8099);
const DIST = fileURLToPath(new URL('../dist/', import.meta.url));
const now = () => new Date().toISOString();
const ago = (s) => new Date(Date.now() - s * 1000).toISOString();
const GB = 1024 ** 3;

let session = null;
const mk = (id, label, kind, extra = {}) => ({
  id,
  label,
  kind,
  enabled: true,
  mode: null,
  container: { id: id.slice(0, 12), name: `hub-${id}-1`, state: 'running', health: 'healthy', startedAt: ago(3600 * 30), image: `indexer-hub/${id}:latest`, restartCount: 0, version: '0.4.1' },
  stats: { cpuPct: Math.random() * 40, memBytes: 300e6 + Math.random() * 1e9, memLimit: 4 * GB },
  disk: null,
  health: { ok: true, summary: 'head 81 234 567, lag 2' },
  ...extra,
});

const comps = [
  mk('tron-node', 'TRON node (java-tron Lite)', 'node', {
    container: { id: 'abc', name: 'hub-tron-node-1', state: 'running', health: 'starting', startedAt: ago(600), image: 'indexer-hub/tron-node', restartCount: 2, version: 'GreatVoyage-v4.7.6' },
    disk: { bytes: 381 * GB, measuredAt: ago(7200) },
    health: { ok: true, summary: 'block 76 543 210, 3 behind TronGrid' },
  }),
  mk('tron-indexer', 'TRON indexer', 'indexer', { mode: 'own' }),
  mk('ton-indexer', 'TON indexer', 'indexer', { mode: 'tonapi' }),
  mk('sol-indexer', 'Solana indexer', 'indexer', { mode: 'helius', health: { ok: false, summary: 'helius: 401 unauthorized' } }),
  mk('ethereum-indexer', 'Ethereum indexer', 'indexer', { mode: 'quicknode' }),
  mk('bsc-indexer', 'BNB Chain indexer', 'indexer', { enabled: false, container: { id: 'x', name: 'x', state: 'exited', health: null, startedAt: ago(99999), image: 'indexer-hub/evm', restartCount: 0, version: null }, stats: null, health: null }),
  mk('pumpfun-observer', 'pump.fun trades observer', 'observer', { mode: 'helius' }),
  ...['tron', 'ton', 'sol', 'ethereum', 'bsc'].map((c) => mk(`${c}-dragonfly`, `Dragonfly (${c})`, 'store', { disk: { bytes: Math.random() * 3 * GB, measuredAt: ago(300) }, health: null, container: { id: 'd', name: 'd', state: 'running', health: null, startedAt: ago(86400 * 3), image: 'dragonflydb/dragonfly', restartCount: 0, version: '1.30' } })),
  mk('edge', 'Edge router', 'edge', { health: null, stats: null, container: null }),
];

const modesFor = {
  'tron-indexer': [
    { id: 'own', label: 'Own node', fields: [] },
    { id: 'trongrid', label: 'TronGrid', fields: [{ name: 'api_key', label: 'API key', secret: true, required: true }] },
    { id: 'custom', label: 'Custom', fields: [{ name: 'endpoints', label: 'Endpoints', secret: false }, { name: 'api_key', label: 'API key', secret: true }, { name: 'node_token', label: 'Node token', secret: true }] },
  ],
  'sol-indexer': [{ id: 'helius', label: 'Helius', fields: [{ name: 'api_key', label: 'API key', secret: true }, { name: 'rpc_url', label: 'RPC URL', secret: false }] }],
};
const env = {
  'tron-node': [
    { key: 'PRUNE_AT_GB', default: '0', override: '450', effective: '450', secret: false, source: 'override', description: 'Prune automatically above this size.' },
    { key: 'PRUNE_HOUR', default: '3', override: null, effective: '3', secret: false, source: 'compose', description: null },
    { key: 'PRUNE_MIN_FREE_GB', default: '200', override: null, effective: '200', secret: false, source: 'compose', description: null },
    { key: 'PRUNE_HEAP', default: '8g', override: null, effective: '8g', secret: false, source: 'compose', description: null },
    { key: 'PRUNE_SYNC_TIMEOUT_S', default: '3600', override: null, effective: '3600', secret: false, source: 'compose', description: null },
    { key: 'NODE_TOKEN', default: '••••9f3a', override: null, effective: '••••9f3a', secret: true, source: 'compose', description: null },
  ],
};
const defaultEnv = [
  { key: 'TRON_HTTP_ENDPOINTS', default: 'http://tron-node:8090', override: null, effective: 'http://tron-node:8090', secret: false, source: 'mode', description: 'Comma-separated node URLs.' },
  { key: 'TRON_API_KEY', default: null, override: '••••c0de', effective: '••••c0de', secret: true, source: 'override', description: null },
  { key: 'RUST_LOG', default: 'info', override: null, effective: 'info', secret: false, source: 'compose', description: null },
  { key: 'DRAGONFLY_URL', default: '••••6379', override: null, effective: '••••6379', secret: true, source: 'compose', description: null },
];

let routes = [
  { id: 'r1', host: 'node.example.com', path_prefix: '/wallet/', strip_prefix: false, upstream: 'tron-node:8090', auth: 'token', auth_header: 'X-Node-Token', token_ids: ['env:NODE_TOKEN'], allow_ips: [], enabled: true, note: '', updated_at: now() },
  { id: 'r2', host: 'hooks.example.com', path_prefix: '/sol/', strip_prefix: false, upstream: 'sol-indexer:21041', auth: 'none', auth_header: 'X-Hub-Token', token_ids: [], allow_ips: ['10.0.0.0/8'], enabled: true, note: '', updated_at: now() },
];
let tokens = [
  { id: 'env:NODE_TOKEN', name: 'NODE_TOKEN', source: 'env', createdAt: null, last4: '9f3a', usedBy: ['r1'] },
  { id: 't1', name: 'falcon', source: 'panel', createdAt: ago(86400), last4: 'a1b2', usedBy: [] },
];
const audit = Array.from({ length: 30 }, (_, i) => ({ id: String(i), at: ago(i * 900), user: 'admin', ip: '10.0.0.5', action: ['login', 'component.restart', 'env.set', 'route.update'][i % 4], target: i % 4 ? 'tron-indexer' : null, detail: i % 4 === 2 ? '{"keys":["RUST_LOG"]}' : null }));
let pruneState = 'idle';

const json = (res, code, body) => {
  res.writeHead(code, { 'content-type': 'application/json' });
  res.end(body === undefined ? '' : JSON.stringify(body));
};
const readBody = (req) =>
  new Promise((r) => {
    let b = '';
    req.on('data', (c) => (b += c));
    req.on('end', () => {
      try {
        r(b ? JSON.parse(b) : {});
      } catch {
        r({});
      }
    });
  });

async function api(req, res, path) {
  const m = req.method;
  if (m !== 'GET' && req.headers['x-requested-with'] !== 'hub') return json(res, 403, { error: 'csrf', message: 'missing X-Requested-With' });
  if (path === '/api/login' && m === 'POST') {
    const b = await readBody(req);
    if (b.password !== 'hub') return json(res, 401, { error: 'bad_credentials', message: 'wrong login or password' });
    session = b.login;
    return json(res, 200, { user: { login: b.login } });
  }
  if (path === '/api/logout') {
    session = null;
    return json(res, 204);
  }
  if (!session) return json(res, 401, { error: 'unauthorized', message: 'login required' });
  if (path === '/api/me') return json(res, 200, { login: session });
  if (path === '/api/overview')
    return json(res, 200, {
      components: comps,
      disk: { usedBytes: 395 * GB, freeBytes: 1100 * GB, totalBytes: 1800 * GB, measuredAt: ago(300) },
      versions: { panel: '0.1.0', tronNode: { running: 'GreatVoyage-v4.7.6', latest: 'GreatVoyage-v4.8.0', updateAvailable: true, mandatory: true } },
    });
  let mm = path.match(/^\/api\/components\/([^/]+)(?:\/(\w+))?$/);
  if (mm) {
    const c = comps.find((x) => x.id === mm[1]);
    if (!c) return json(res, 404, { error: 'not_found', message: 'unknown component' });
    const sub = mm[2];
    if (!sub)
      return json(res, 200, {
        ...c,
        modes: modesFor[c.id] ?? [],
        modeFields: c.id === 'tron-indexer' ? { endpoints: 'http://a,http://b', api_key: '••••c0de' } : {},
        env: env[c.id] ?? defaultEnv,
        status: c.kind === 'indexer' ? { head: 81234567, lag: 2, tenants: [{ id: 'app-zenith', addresses: 1234 }], streams: { deposits: { len: 10, pending: 0 } } } : null,
        statusError: c.id === 'sol-indexer' ? 'helius: 401' : null,
        statusAt: ago(5),
      });
    if (['start', 'stop', 'restart'].includes(sub)) {
      if (c.container) c.container.state = sub === 'stop' ? 'exited' : 'running';
      return json(res, 200, { ok: true });
    }
    if (sub === 'enabled') {
      c.enabled = (await readBody(req)).enabled;
      return json(res, 200, { ok: true });
    }
    if (sub === 'mode') {
      const b = await readBody(req);
      console.log('mode', c.id, JSON.stringify(b), req.url);
      c.mode = b.mode;
      return json(res, 200, { ok: true });
    }
    if (sub === 'env') {
      const b = await readBody(req);
      console.log('env', c.id, JSON.stringify(b), req.url);
      const rows = env[c.id] ?? defaultEnv;
      for (const [k, v] of Object.entries(b.set ?? {})) {
        let r = rows.find((x) => x.key === k);
        if (!r) rows.push((r = { key: k, default: null, override: null, effective: null, secret: false, source: 'compose', description: null }));
        r.override = v;
        r.effective = v ?? r.default;
        r.source = v === null ? 'compose' : 'override';
      }
      return json(res, 200, { ok: true });
    }
    if (sub === 'reveal') return json(res, 200, { value: 'super-secret-value-c0de' });
    if (sub === 'logs')
      return json(res, 200, {
        lines: Array.from({ length: 300 }, (_, i) => `${new Date(Date.now() - (300 - i) * 1000).toISOString()} ${i % 37 === 0 ? 'ERROR' : i % 11 === 0 ? 'WARN' : 'INFO'} \x1b[32mblock\x1b[0m ${81234000 + i} processed in ${i % 50}ms`),
      });
  }
  if (path === '/api/nodes/tron')
    return json(res, 200, {
      db: { bytes: 381 * GB, measuredAt: ago(7200), measuring: false },
      fs: { freeBytes: 1100 * GB, totalBytes: 1800 * GB, usedBytes: 700 * GB, measuredAt: ago(60) },
      head: { block: 76543210, tronGrid: 76543213, lag: 3 },
      version: {
        running: 'GreatVoyage-v4.7.6',
        latest: 'GreatVoyage-v4.8.0',
        updateAvailable: true,
        mandatory: true,
        checkedAt: ago(3600),
        error: null,
        releases: [
          { tag: 'GreatVoyage-v4.8.0', version: '4.8.0', name: 'Kant', publishedAt: ago(86400 * 10), mandatory: true, body: '## Mandatory upgrade\n\n- New TVM opcodes\n- Fixes', url: 'https://github.com/tronprotocol/java-tron/releases' },
          { tag: 'GreatVoyage-v4.7.7', version: '4.7.7', name: null, publishedAt: ago(86400 * 60), mandatory: false, body: 'Minor fixes.', url: null },
        ],
      },
      prune: { state: pruneState, pending: pruneState === 'pending' ? { head: '76543000', old: 'database.old-1', attempts: '1' } : null, flags: [], error: null },
      history: [
        { at: ago(86400 * 30), event: 'requested', db_gb: 520, free_gb: 900, detail: 'manual' },
        { at: ago(86400 * 30 - 3600), event: 'swapped', db_gb: 130, free_gb: 1290, detail: 'split in 52 min' },
        { at: ago(86400 * 30 - 7200), event: 'proved', db_gb: 131, free_gb: 1810, detail: 'head past 76000000' },
      ],
      settings: env['tron-node'].filter((r) => r.key.startsWith('PRUNE_')),
    });
  if (path === '/api/nodes/tron/prune') {
    pruneState = 'requested';
    return json(res, 200, { ok: true });
  }
  if (path === '/api/nodes/tron/measure') return json(res, 200, { ok: true });
  if (path === '/api/routes' && m === 'GET') return json(res, 200, { routes, lastApply: { ok: true, at: ago(120), error: null }, upstreams: ['tron-dragonfly:6379'] });
  if (path === '/api/routes' && m === 'POST') {
    const b = await readBody(req);
    console.log('route+', JSON.stringify(b));
    routes.push({ ...b, id: `r${Date.now()}`, updated_at: now() });
    return json(res, 200, { ok: true });
  }
  if (path === '/api/routes/apply') return json(res, 200, { ok: false, at: now(), error: 'dial unix /run/edge/admin.sock: no such file' });
  mm = path.match(/^\/api\/routes\/(.+)$/);
  if (mm) {
    if (m === 'DELETE') routes = routes.filter((r) => r.id !== mm[1]);
    else {
      const b = await readBody(req);
      routes = routes.map((r) => (r.id === mm[1] ? { ...r, ...b } : r));
    }
    return json(res, 200, { ok: true });
  }
  if (path === '/api/tokens' && m === 'GET') return json(res, 200, { tokens });
  if (path === '/api/tokens' && m === 'POST') {
    const b = await readBody(req);
    const value = b.value ?? 'hub_' + Math.random().toString(36).slice(2) + Math.random().toString(36).slice(2);
    const tok = { id: `t${Date.now()}`, name: b.name, source: 'panel', createdAt: now(), last4: value.slice(-4), usedBy: [] };
    tokens.push(tok);
    return json(res, 200, { token: tok, value });
  }
  mm = path.match(/^\/api\/tokens\/(.+)$/);
  if (mm) {
    tokens = tokens.filter((x) => x.id !== decodeURIComponent(mm[1]));
    return json(res, 200, { ok: true });
  }
  if (path === '/api/users')
    return json(res, 200, { users: [{ login: session, createdAt: ago(86400 * 5), lastLoginAt: ago(60), disabled: false, sessions: 1 }, { login: 'ops', createdAt: ago(86400 * 2), lastLoginAt: null, disabled: true, sessions: 0 }] });
  if (/^\/api\/users\/.+\/revoke$/.test(path)) return json(res, 200, { ok: true });
  if (path === '/api/audit') return json(res, 200, { entries: audit });
  return json(res, 404, { error: 'not_found', message: path });
}

const TYPES = { '.html': 'text/html', '.js': 'text/javascript', '.css': 'text/css', '.svg': 'image/svg+xml' };
createServer(async (req, res) => {
  const url = new URL(req.url, 'http://x');
  if (url.pathname.startsWith('/api/')) return api(req, res, url.pathname);
  const p = normalize(join(DIST, url.pathname));
  const file = p.startsWith(DIST) && extname(p) ? p : join(DIST, 'index.html');
  try {
    const body = await readFile(file);
    res.writeHead(200, { 'content-type': TYPES[extname(file)] ?? 'application/octet-stream' });
    res.end(body);
  } catch {
    res.writeHead(404);
    res.end();
  }
}).listen(PORT, '127.0.0.1', () => console.log(`mock panel on http://127.0.0.1:${PORT} (password: hub)`));
