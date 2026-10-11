// Throwaway mock of the panel API (docs/PLAN.md shapes) for clicking through the UI without the real
// server. Serves ../dist as an SPA and /api from memory. Login: any login, password "hub".
//   pnpm build && node mock/server.mjs   →  http://127.0.0.1:8099
//   or, with hot reload: node mock/server.mjs & HUB_API_URL=http://127.0.0.1:8099 pnpm dev  →  http://127.0.0.1:5173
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
  ...[
    ['ethereum', 'Ethereum', 'public'],
    ['bsc', 'BNB Chain', 'quicknode'],
    ['polygon', 'Polygon', 'alchemy'],
    ['base', 'Base', 'alchemy'],
    ['arbitrum', 'Arbitrum', 'alchemy'],
    ['optimism', 'Optimism', null],
  ].map(([c, l, mode]) =>
    c === 'optimism'
      ? mk(`${c}-indexer`, `${l} indexer`, 'indexer', { enabled: false, mode, container: { id: 'x', name: 'x', state: 'exited', health: null, startedAt: ago(99999), image: 'indexer-hub/evm', restartCount: 0, version: null }, stats: null, health: null })
      : mk(`${c}-indexer`, `${l} indexer`, 'indexer', { mode, container: { id: c, name: `hub-${c}-indexer-1`, state: 'running', health: 'healthy', startedAt: ago(3600 * 5), image: 'indexer-hub/evm', restartCount: 0, version: '0.5.0' } }),
  ),
  mk('eth-node', 'Ethereum node (Erigon 3 + Caplin)', 'node', { enabled: false, container: { id: 'e', name: 'hub-eth-node-1', state: 'exited', health: null, startedAt: null, image: 'indexer-hub/eth-node', restartCount: 0, version: null }, stats: null, health: null, disk: { bytes: 0, measuredAt: ago(600) } }),
  mk('bsc-node', 'BSC fast node (bnb-chain geth)', 'node', { enabled: false, container: null, stats: null, health: null }),
  mk('pumpfun-observer', 'pump.fun trades observer', 'observer', { mode: 'helius' }),
  mk('dragonfly', 'Dragonfly', 'store', { disk: { bytes: 2.4 * GB, measuredAt: ago(300) }, health: null, mode: null, container: { id: 'd', name: 'hub-dragonfly-1', state: 'running', health: null, startedAt: ago(86400 * 3), image: 'dragonflydb/dragonfly', restartCount: 0, version: '1.30' } }),
  mk('edge', 'Edge router', 'edge', { health: null, stats: null, container: null }),
];

const modesFor = {
  'tron-indexer': [
    { id: 'own', label: 'Own node', fields: [] },
    { id: 'trongrid', label: 'TronGrid', fields: [{ name: 'api_key', label: 'API key', secret: true, required: true }] },
    { id: 'custom', label: 'Custom', fields: [{ name: 'endpoints', label: 'Endpoints', secret: false }, { name: 'api_key', label: 'API key', secret: true }, { name: 'node_token', label: 'Node token', secret: true }] },
  ],
  ...Object.fromEntries(
    ['ethereum', 'bsc', 'polygon', 'base', 'arbitrum', 'optimism'].map((c) => [
      `${c}-indexer`,
      [
        { id: 'public', label: 'Public RPC (default)', fields: [] },
        { id: 'quicknode', label: 'QuickNode (public as fallback)', fields: [{ name: 'url', label: 'QuickNode URL', secret: true, required: true }] },
        { id: 'own', label: 'Custom RPC URL(s)', fields: [{ name: 'urls', label: 'RPC URLs', secret: true, required: true }] },
        ...(c === 'ethereum' || c === 'bsc' ? [{ id: 'hub-node', label: `Own node (${c === 'ethereum' ? 'eth' : 'bsc'}-node, start it on the Nodes page)`, fields: [] }] : []),
      ],
    ]),
  ),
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
  { key: 'TENANT_IDS', default: null, override: null, effective: '0,1,2', secret: false, source: 'tenants', description: 'Generated from the projects.' },
  { key: 'TENANT_0_NAME', default: null, override: null, effective: 'meridian', secret: false, source: 'tenants', description: null },
  { key: 'TENANT_0_DATABASE_URL', default: null, override: null, effective: '••••/pay', secret: true, source: 'tenants', description: null },
  { key: 'TENANT_0_TOKEN_SHA256', default: null, override: null, effective: '••••9c1e', secret: true, source: 'tenants', description: null },
  { key: 'HUB_DEPOSITS_STREAM', default: 'hub:deposits', override: null, effective: 'hub:deposits', secret: false, source: 'compose', description: null },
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
  return true;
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

async function api(req, res, path, query) {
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
  if (path === '/api/routes' && m === 'GET') return json(res, 200, { routes, lastApply: { ok: true, at: ago(120), error: null }, upstreams: [], system: systemRoutes });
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
  if (path === '/api/health' && m === 'GET') return json(res, 200, mockHealth());
  if (path === '/api/search' && m === 'GET') return json(res, 200, mockSearch(query.get('q') ?? ''));
  mm = path.match(/^\/api\/deposits\/(\w+)\/(.+)$/);
  if (mm && m === 'GET') {
    const t = mockTrace(mm[1], decodeURIComponent(mm[2]));
    return t ? json(res, 200, t) : json(res, 404, { error: 'not_found', message: 'deposit not in the hub' });
  }
  mm = path.match(/^\/api\/projects\/([^/]+)\/delivery$/);
  if (mm && m === 'GET') {
    const p = projects.find((x) => x.slug === decodeURIComponent(mm[1]));
    return p ? json(res, 200, mockDelivery(p)) : json(res, 404, { error: 'not_found', message: 'unknown project' });
  }
  const pr = await projectsApi(req, res, path, query, m);
  if (pr !== undefined) return pr;
  if (path === '/api/users')
    return json(res, 200, { users: [{ login: session, createdAt: ago(86400 * 5), lastLoginAt: ago(60), disabled: false, sessions: 1 }, { login: 'ops', createdAt: ago(86400 * 2), lastLoginAt: null, disabled: true, sessions: 0 }] });
  if (/^\/api\/users\/.+\/revoke$/.test(path)) return json(res, 200, { ok: true });
  if (path === '/api/audit') return json(res, 200, { entries: audit });
  return json(res, 404, { error: 'not_found', message: path });
}

// ---------- v2: projects (docs/PLAN.md, "v2 contract") ----------
const CHAINS = ['tron', 'solana', 'ton', 'ethereum', 'bsc', 'polygon', 'base', 'arbitrum', 'optimism'];
const COMPONENT = { tron: 'tron-indexer', solana: 'sol-indexer', ton: 'ton-indexer' };
const compOf = (c) => COMPONENT[c] ?? `${c}-indexer`;
const PORT_OF = { tron: 21040, solana: 21041, ton: 21042, ethereum: 21043, bsc: 21044, polygon: 21045, base: 21046, arbitrum: 21047, optimism: 21048 };
const defSql = (c) => `SELECT address FROM deposit_address WHERE network='${c}' AND status='ACTIVE'`;
const defWSql = (c) => `SELECT address, "createdAt" AS created_at, label, status FROM deposit_address WHERE network='${c}'`;
const defSvcSql = (c) => `SELECT "type", address FROM service_wallet WHERE network='${c}'`;

// deterministic PRNG so the data stays the same between requests
function rng(seed) {
  let x = 0;
  for (const ch of String(seed)) x = (Math.imul(x ^ ch.charCodeAt(0), 2654435761) + 0x9e3779b9) >>> 0;
  return () => {
    x ^= x << 13;
    x >>>= 0;
    x ^= x >>> 17;
    x ^= x << 5;
    x >>>= 0;
    return x / 4294967296;
  };
}
const B58 = '123456789ABCDEFGHJKLMNPQRSTUVWXYZabcdefghijkmnopqrstuvwxyz';
const B64 = 'ABCDEFGHIJKLMNOPQRSTUVWXYZabcdefghijklmnopqrstuvwxyz0123456789-_';
const HEX = '0123456789abcdef';
const pickN = (r, abc, n) => Array.from({ length: n }, () => abc[Math.floor(r() * abc.length)]).join('');
function addr(chain, r) {
  if (chain === 'tron') return 'T' + pickN(r, B58, 33);
  if (chain === 'solana') return pickN(r, B58, 44);
  if (chain === 'ton') return 'UQ' + pickN(r, B64, 46);
  return '0x' + pickN(r, HEX, 40);
}
const txid = (chain, r) => (chain === 'solana' ? pickN(r, B58, 88) : chain === 'ton' ? pickN(r, HEX, 64) : chain === 'tron' ? pickN(r, HEX, 64) : '0x' + pickN(r, HEX, 64));

const mkChain = (slug, chain, o = {}) => ({
  chain,
  component: compOf(chain),
  enabled: false,
  tenantId: null,
  databaseUrl: null,
  sql: defSql(chain),
  walletsSql: defWSql(chain),
  serviceSql: defSvcSql(chain),
  stream: `${chain}:deposits:${slug}`,
  pending: false,
  ...o,
});
let projects = [
  { slug: 'meridian', name: 'Meridian', enabled: true, createdAt: ago(86400 * 40), tokenLast4: '9c1e', chains: { tron: { enabled: true, tenantId: 0, databaseUrl: 'postgres://••••/pay' } } },
  { slug: 'polaris', name: 'Polaris store', enabled: true, createdAt: ago(86400 * 21), tokenLast4: '4f0a', chains: { tron: { enabled: true, tenantId: 1, databaseUrl: 'postgres://••••ments' }, ethereum: { enabled: true, tenantId: 0, databaseUrl: 'postgres://••••ments', pending: true }, bsc: { enabled: true, tenantId: 0, databaseUrl: 'postgres://••••ments' }, polygon: { enabled: false, tenantId: 0, databaseUrl: 'postgres://••••ments' } } },
  { slug: 'zenith', name: 'App Zenith', enabled: true, createdAt: ago(86400 * 9), tokenLast4: 'b7d2', chains: { tron: { enabled: true, tenantId: 2, databaseUrl: 'postgres://••••oyage' }, solana: { enabled: true, tenantId: 0, databaseUrl: 'postgres://••••oyage', pending: true }, ton: { enabled: true, tenantId: 0, databaseUrl: 'postgres://••••down' } } },
  { slug: 'sandbox', name: 'Sandbox', enabled: false, createdAt: ago(3600 * 5), tokenLast4: '0d11', chains: {} },
].map((p) => ({ ...p, chains: Object.fromEntries(CHAINS.map((c) => [c, mkChain(p.slug, c, p.chains[c] ?? {})])) }));
let applyPending = ['ethereum-indexer', 'sol-indexer'];
const markPending = (comp) => {
  if (!applyPending.includes(comp)) applyPending.push(comp);
};

const walletCache = new Map();
function walletsOf(slug, chain) {
  const k = `${slug}:${chain}`;
  if (!walletCache.has(k)) {
    const r = rng(k);
    const n = 40 + Math.floor(r() * 180);
    const list = Array.from({ length: n }, (_, i) => {
      // a burst of fresh wallets in the last 24 h, the rest spread over 30 days
      const ageS = i < 9 ? r() * 86400 : 86400 + r() * 86400 * 30;
      return { address: addr(chain, r), created_at: ago(ageS), label: r() < 0.6 ? `user #${1000 + Math.floor(r() * 9000)}` : null, status: r() < 0.9 ? 'ACTIVE' : 'DISABLED' };
    }).sort((a, b) => b.created_at.localeCompare(a.created_at));
    walletCache.set(k, list);
  }
  return walletCache.get(k);
}

const ASSETS = {
  tron: [['USDT', 'TR7NHqjeKQxGTCi8q8ZY4pL8otSzgjLj6t', 6, [1, 5000]], ['TRX', '', 6, [10, 20000]]],
  solana: [['SOL', '', 9, [0.05, 30]], ['USDC', 'EPjFWdd5AufqSSqeM2qN1xzybapC8G4wEGGkZwyTDt1v', 6, [5, 3000]]],
  ton: [['TON', '', 9, [1, 500]], ['USDT', 'EQCxE6mUtQJKFnGfaROTKOt1lZbDiiX1kCixRv7Nw2Id_sDs', 6, [1, 2000]]],
  ethereum: [['ETH', '', 18, [0.001, 4]], ['USDT', '0xdac17f958d2ee523a2206206994597c13d831ec7', 6, [10, 10000]]],
  bsc: [['BNB', '', 18, [0.01, 9]], ['USDT', '0x55d398326f99059ff775485246999027b3197955', 18, [5, 5000]]],
  polygon: [['POL', '', 18, [1, 900]]],
};
const toRaw = (r, dec, [lo, hi]) => {
  const v = lo + r() * (hi - lo);
  const whole = Math.floor(v);
  const frac = Math.floor((v - whole) * 1e6)
    .toString()
    .padStart(6, '0');
  const tail = dec > 6 ? pickN(r, '0123456789', dec - 6) : '';
  return (BigInt(whole) * 10n ** BigInt(dec) + BigInt((frac + tail).slice(0, dec) || '0')).toString();
};
const depositCache = new Map();
function depositsOf(slug) {
  if (!depositCache.has(slug)) {
    const p = projects.find((x) => x.slug === slug);
    const chains = Object.values(p?.chains ?? {}).filter((c) => c.tenantId !== null && ASSETS[c.chain]);
    const r = rng('dep:' + slug);
    const out = [];
    if (chains.length) {
      for (let i = 0; i < 260; i++) {
        const pc = chains[Math.floor(r() * chains.length)];
        const [asset, contract, decimals, range] = ASSETS[pc.chain][Math.floor(r() * ASSETS[pc.chain].length)];
        const ws = walletsOf(slug, pc.chain);
        const ageS = Math.pow(r(), 2) * 86400 * 40; // denser recently
        out.push({
          chain: pc.chain,
          tenant: slug,
          txid: txid(pc.chain, r),
          logIndex: contract && pc.chain !== 'tron' ? String(Math.floor(r() * 300)) : '0',
          to: ws[Math.floor(r() * ws.length)].address,
          from: addr(pc.chain, r),
          asset,
          contract,
          amountRaw: toRaw(r, decimals, range),
          decimals,
          block: String(pc.chain === 'tron' ? 76500000 - Math.floor(ageS / 3) : pc.chain === 'solana' ? 370000000 - Math.floor(ageS / 0.4) : 21000000 - Math.floor(ageS / 12)),
          blockTsMs: Math.round(Date.now() - ageS * 1000),
          recordedAt: ago(ageS - 2),
        });
      }
      // precision check: a whale ETH-like amount that floats cannot represent exactly
      if (chains.some((c) => c.chain === 'ethereum'))
        out.push({ chain: 'ethereum', tenant: slug, txid: '0x' + 'ab'.repeat(32), logIndex: '0', to: walletsOf(slug, 'ethereum')[0].address, from: '0x' + '11'.repeat(20), asset: 'ETH', contract: '', amountRaw: '123456789012345678901234567', decimals: 18, block: '21000123', blockTsMs: Date.now() - 3600_000, recordedAt: ago(3590) });
      out.push({ chain: chains[0].chain, tenant: slug, txid: txid(chains[0].chain, r), logIndex: '0', to: walletsOf(slug, chains[0].chain)[0].address, from: addr(chains[0].chain, r), asset: '???', contract: 'unknown', amountRaw: '42000000', decimals: null, block: '1', blockTsMs: null, recordedAt: ago(7200) });
    }
    out.sort((a, b) => (b.blockTsMs ?? 0) - (a.blockTsMs ?? 0));
    out.forEach((d, i) => (d.id = 100000 - i));
    depositCache.set(slug, out);
  }
  return depositCache.get(slug);
}

const summary = (p) => ({
  slug: p.slug,
  name: p.name,
  enabled: p.enabled,
  createdAt: p.createdAt,
  tokenLast4: p.tokenLast4,
  chains: Object.values(p.chains)
    .filter((c) => c.tenantId !== null)
    .map((c) => ({ chain: c.chain, enabled: c.enabled })),
  deposits24h: depositsOf(p.slug).filter((d) => (d.blockTsMs ?? 0) > Date.now() - 86400_000).length,
});
const detail = (p) => ({
  ...summary(p),
  chainsDetail: CHAINS.map((c) => ({ ...p.chains[c], pending: p.chains[c].pending && applyPending.includes(compOf(c)) })),
  dragonflyUser: p.slug,
  pending: [...new Set(Object.values(p.chains).filter((c) => c.pending).map((c) => compOf(c.chain)))].filter((c) => applyPending.includes(c)),
});
const secret = (n = 32) => pickN(Math.random, B64, n);

const systemRoutes = [
  ...CHAINS.map((c) => ({ id: `sys-v1-${c}`, host: '', path_prefix: `/v1/${c}/watch`, strip_prefix: true, upstream: `${compOf(c)}:${PORT_OF[c]}`, auth: 'none', auth_header: '', token_ids: [], allow_ips: [], enabled: true, note: 'project or admin token, checked by the indexer', updated_at: now() })),
  { id: 'sys:hooks-solana', host: '', path_prefix: '/hooks/solana/', strip_prefix: true, upstream: 'sol-indexer:21041', auth: 'none', auth_header: '', token_ids: [], allow_ips: [], enabled: true, note: 'Helius webhooks: /hooks/solana/helius[/n] → /sol/helius[/n] (the indexer checks its secret)', updated_at: now() },
  { id: 'sys:hooks-ton', host: '', path_prefix: '/hooks/ton/', strip_prefix: true, upstream: 'ton-indexer:21042', auth: 'none', auth_header: '', token_ids: [], allow_ips: [], enabled: true, note: 'TonAPI webhooks: /hooks/ton/tonapi/<secret> → /ton/tonapi/<secret>', updated_at: now() },
  { id: 'sys:node-tron-walletsolidity', host: '', path_prefix: '/node/tron/walletsolidity/', strip_prefix: true, upstream: 'tron-node:8091', auth: 'token', auth_header: 'X-Node-Token', token_ids: ['env:NODE_TOKEN'], allow_ips: [], enabled: true, note: 'X-Node-Token: NODE_TOKEN env + panel tokens named node-* (strips /node/tron)', updated_at: now() },
  { id: 'sys:node-tron-wallet', host: '', path_prefix: '/node/tron/wallet/', strip_prefix: true, upstream: 'tron-node:8090', auth: 'token', auth_header: 'X-Node-Token', token_ids: ['env:NODE_TOKEN'], allow_ips: [], enabled: true, note: 'X-Node-Token: NODE_TOKEN env + panel tokens named node-* (strips /node/tron)', updated_at: now() },
  { id: 'sys:panel', host: '', path_prefix: '/0f3c9a1e7b2d4c6a/', strip_prefix: true, upstream: 'panel:8080', auth: 'none', auth_header: '', token_ids: [], allow_ips: [], enabled: true, note: 'public server only: the panel UI and /api (strips /0f3c9a1e7b2d4c6a; /0f3c9a1e7b2d4c6a → 308). Anything that matches no route answers 503 "no available server", like an empty proxy', updated_at: now() },
];

// the shape of buildConnectInfo (src/server/projects.ts)
function connectText(p, pub) {
  const on = Object.values(p.chains).filter((c) => c.enabled);
  const lines = [
    `# indexer-hub: ${p.name} (${p.slug}), ${pub ? 'public (https://hub.example.com)' : 'private network (10.0.5.1)'}`,
    '# <PROJECT_TOKEN> / <DRAGONFLY_PASSWORD> were shown once; rotate them on the project page for new ones',
    'INDEXER_ADMIN_TOKEN=<PROJECT_TOKEN>',
    `INDEXER_TENANT=${p.slug}`,
  ];
  for (const c of on) lines.push(`INDEXER_URL_${c.chain.toUpperCase()}=${pub ? `https://hub.example.com/v1/${c.chain}` : `http://10.0.5.1:${PORT_OF[c.chain] === 21040 ? 20040 : PORT_OF[c.chain]}`}`);
  if (!pub) {
    for (const c of on) lines.push(`DEPOSITS_STREAM_${c.chain.toUpperCase()}=${c.stream}`);
    lines.push(`STREAM_DRAGONFLY_URL=redis://${p.slug}:<DRAGONFLY_PASSWORD>@10.0.5.1:21640`);
  }
  if (on.some((c) => c.chain === 'tron')) lines.push(`TRON_HTTP_ENDPOINTS=${pub ? 'https://hub.example.com' : 'http://10.0.5.1:21000'}/node/tron`, 'TRON_NODE_TOKEN=<NODE_TOKEN>');
  return lines.join('\n') + '\n';
}

async function projectsApi(req, res, path, query, m) {
  if (path === '/api/apply') {
    if (m === 'GET') return json(res, 200, { pending: applyPending });
    const b = await readBody(req);
    const list = b.components ?? applyPending;
    applyPending = applyPending.filter((c) => !list.includes(c));
    for (const p of projects) for (const c of Object.values(p.chains)) if (list.includes(compOf(c.chain))) c.pending = false;
    await new Promise((r) => setTimeout(r, 600));
    return json(res, 200, { restarted: list });
  }
  if (path === '/api/projects' && m === 'GET') return json(res, 200, projects.map(summary));
  if (path === '/api/projects' && m === 'POST') {
    const b = await readBody(req);
    if (!/^[a-z][a-z0-9]{1,31}$/.test(b.slug ?? '')) return json(res, 400, { error: 'bad_slug', message: 'slug must match ^[a-z][a-z0-9]{1,31}$' });
    if (projects.some((p) => p.slug === b.slug)) return json(res, 409, { error: 'exists', message: 'project exists' });
    const token = secret(43);
    const p = { slug: b.slug, name: b.name || b.slug, enabled: true, createdAt: now(), tokenLast4: token.slice(-4), chains: Object.fromEntries(CHAINS.map((c) => [c, mkChain(b.slug, c)])) };
    projects.push(p);
    return json(res, 200, { project: detail(p), credentials: { token, dragonflyPassword: secret(32) } });
  }
  const mm = path.match(/^\/api\/projects\/([^/]+)(?:\/(.+))?$/);
  if (!mm) return undefined;
  const p = projects.find((x) => x.slug === decodeURIComponent(mm[1]));
  if (!p) return json(res, 404, { error: 'not_found', message: 'unknown project' });
  const sub = mm[2] ?? '';
  if (!sub && m === 'GET') return json(res, 200, detail(p));
  if (!sub && m === 'PUT') {
    const b = await readBody(req);
    if (typeof b.name === 'string') p.name = b.name;
    if (typeof b.enabled === 'boolean' && b.enabled !== p.enabled) {
      p.enabled = b.enabled;
      for (const c of Object.values(p.chains)) if (c.enabled) (c.pending = true), markPending(compOf(c.chain));
    }
    return json(res, 200, detail(p));
  }
  if (!sub && m === 'DELETE') {
    projects = projects.filter((x) => x !== p);
    for (const c of Object.values(p.chains)) if (c.enabled) markPending(compOf(c.chain));
    return json(res, 200, { ok: true });
  }
  let cm = sub.match(/^chains\/(\w+)(\/test)?$/);
  if (cm) {
    const c = p.chains[cm[1]];
    if (!c) return json(res, 404, { error: 'not_found', message: 'unknown chain' });
    if (cm[2]) {
      await new Promise((r) => setTimeout(r, 400));
      if (!c.databaseUrl) return json(res, 200, { ok: false, watched: null, wallets: null, error: 'no database URL set', ms: 1, service: null, serviceError: null });
      if (c.databaseUrl.includes('down'))
        return json(res, 200, { ok: false, watched: 0, wallets: null, error: 'connect ECONNREFUSED 10.0.5.7:5432', ms: 5004, service: null, serviceError: 'serviceSql: connect ECONNREFUSED 10.0.5.7:5432' });
      // the service query: off → not run; the polaris database has no service_wallet table (a warning only)
      const svc = !c.serviceSql
        ? { service: null, serviceError: null }
        : p.slug === 'polaris' && c.serviceSql.includes('service_wallet')
          ? { service: null, serviceError: 'serviceSql: relation "service_wallet" does not exist' }
          : { service: 3, serviceError: null };
      return json(res, 200, { ok: true, watched: walletsOf(p.slug, c.chain).length - 3, wallets: walletsOf(p.slug, c.chain).length, error: null, ms: 38, ...svc });
    }
    const b = await readBody(req);
    console.log('chain', p.slug, cm[1], JSON.stringify(b));
    if ('tenantId' in b && c.tenantId !== null && b.tenantId !== c.tenantId) return json(res, 400, { error: 'tenant_fixed', message: 'tenant id cannot change once set' });
    if (b.tenantId != null && projects.some((x) => x !== p && x.chains[c.chain].tenantId === b.tenantId)) return json(res, 409, { error: 'tenant_taken', message: `tenant id ${b.tenantId} is taken on ${c.chain}` });
    if (b.enabled && c.tenantId === null && b.tenantId == null) {
      const used = new Set(projects.map((x) => x.chains[c.chain].tenantId));
      let id = 0;
      while (used.has(id)) id++;
      c.tenantId = id;
    }
    if (b.tenantId != null) c.tenantId = b.tenantId;
    if (typeof b.enabled === 'boolean') c.enabled = b.enabled;
    if (typeof b.databaseUrl === 'string') c.databaseUrl = b.databaseUrl === '' ? null : `${b.databaseUrl.split(':')[0]}://••••${b.databaseUrl.slice(-4)}`;
    for (const k of ['sql', 'walletsSql', 'stream']) if (typeof b[k] === 'string') c[k] = b[k];
    // serviceSql: null = the default, '' (or blanks) = off
    if (b.serviceSql === null) c.serviceSql = defSvcSql(c.chain);
    else if (typeof b.serviceSql === 'string') c.serviceSql = b.serviceSql.trim() === '' ? '' : b.serviceSql.trim();
    c.pending = true;
    markPending(compOf(c.chain));
    return json(res, 200, detail(p));
  }
  if (sub === 'rotate') {
    const b = await readBody(req);
    const value = secret(b.what === 'token' ? 43 : 32);
    if (b.what === 'token') {
      p.tokenLast4 = value.slice(-4);
      for (const c of Object.values(p.chains)) if (c.enabled) (c.pending = true), markPending(compOf(c.chain));
    }
    return json(res, 200, { value });
  }
  if (sub === 'connect')
    return json(res, 200, {
      private: connectText(p, false),
      public: p.slug === 'sandbox' ? null : connectText(p, true),
      notes: ['POST /watch with {"address": "…"} registers a new deposit address right away; the indexer also cold-loads them from your database on start.', 'Read deposits with XREADGROUP on the stream(s) above and XACK them after processing; entries are trimmed at about 1 000 000.'],
    });
  if (sub === 'wallets') {
    const chain = query.get('chain');
    const c = p.chains[chain];
    if (!c) return json(res, 400, { error: 'bad_chain', message: 'chain required' });
    if (c.databaseUrl?.includes('down')) return json(res, 200, { chain, total: null, items: [], error: 'connect ECONNREFUSED 10.0.5.7:5432\n(statement_timeout 5s, read-only)' });
    const q = (query.get('q') ?? '').toLowerCase();
    const since = query.get('since');
    let list = walletsOf(p.slug, chain).filter((w) => (!q || w.address.toLowerCase().includes(q) || (w.label ?? '').toLowerCase().includes(q)) && (!since || w.created_at >= since));
    const limit = Math.min(200, Number(query.get('limit') ?? 50));
    const offset = Number(query.get('offset') ?? 0);
    await new Promise((r) => setTimeout(r, 150));
    return json(res, 200, { chain, total: list.length, items: list.slice(offset, offset + limit).map((w) => ({ address: w.address, createdAt: w.created_at, label: w.label, status: w.status })), error: null });
  }
  if (sub === 'deposits') {
    const chain = query.get('chain');
    const since = query.get('since');
    const before = query.get('before') ? Number(query.get('before')) : null;
    const limit = Math.min(200, Number(query.get('limit') ?? 50));
    const sinceMs = since ? Date.parse(since) : null;
    const list = depositsOf(p.slug).filter((d) => (!chain || d.chain === chain) && (sinceMs === null || (d.blockTsMs ?? Date.parse(d.recordedAt)) >= sinceMs) && (before === null || d.id < before));
    const items = list.slice(0, limit);
    return json(res, 200, { items, nextBefore: list.length > limit ? items[items.length - 1].id : null });
  }
  if (sub === 'stats') {
    const deps = depositsOf(p.slug);
    const dayAgo = Date.now() - 86400_000;
    return json(res, 200, {
      chains: Object.values(p.chains)
        .filter((c) => c.tenantId !== null)
        .map((c) => {
          const down = c.databaseUrl?.includes('down');
          const ws = walletsOf(p.slug, c.chain);
          const cd = deps.filter((d) => d.chain === c.chain);
          return {
            chain: c.chain,
            wallets: down ? null : ws.length,
            wallets24h: down ? null : ws.filter((w) => Date.parse(w.created_at) > dayAgo).length,
            deposits24h: cd.filter((d) => (d.blockTsMs ?? 0) > dayAgo).length,
            deposits7d: cd.filter((d) => (d.blockTsMs ?? 0) > Date.now() - 7 * 86400_000).length,
            watched: c.enabled ? (c.chain === 'tron' ? { addresses: ws.length - 2 } : c.chain === 'solana' ? { addresses: ws.length, ata: ws.length * 2 } : { addresses: ws.length }) : null,
            error: down ? 'connect ECONNREFUSED 10.0.5.7:5432' : null,
          };
        }),
      recorder: { ok: true, lastAt: ago(95), error: null },
    });
  }
  return json(res, 404, { error: 'not_found', message: path });
}

// ── health / delivery / search / trace (shapes: src/shared/types.ts) ──
const DAY = 86400_000;
const onChains = (p) => Object.values(p.chains).filter((c) => c.enabled && c.tenantId !== null);
const readerOf = (p, chain) => (p.slug === 'zenith' && chain === 'solana' ? { state: 'stalled', pending: 37, oldestPendingMs: 14 * 60_000 } : p.slug === 'polaris' && chain === 'bsc' ? { state: 'no_reader', pending: 0, oldestPendingMs: null } : { state: 'ok', pending: 0, oldestPendingMs: null });
const isCredited = (d) => d.asset !== '???' && Number(d.id) % 17 !== 0;
function mockHealth() {
  const pipeline = CHAINS.map((chain) => {
    const comp = comps.find((c) => c.id === compOf(chain));
    const ps = projects.filter((p) => p.enabled && onChains(p).some((c) => c.chain === chain));
    const deps = projects.flatMap((p) => depositsOf(p.slug)).filter((d) => d.chain === chain);
    const st = ps.map((p) => readerOf(p, chain).state);
    return {
      chain,
      component: compOf(chain),
      enabled: comp?.enabled ?? false,
      running: comp?.container?.state === 'running',
      provider: comp?.mode ?? null,
      source: chain === 'tron' && comp?.mode === 'own' ? 'own node (tron-node)' : comp?.mode ? `${comp.mode}` : 'compose default',
      lastEventAt: deps[0]?.recordedAt ?? null,
      behindSec: chain === 'solana' || chain === 'ton' ? null : chain === 'ethereum' ? 96 : 6,
      published24h: deps.filter((d) => (d.blockTsMs ?? 0) > Date.now() - DAY).length,
      readers: { total: st.length, ok: st.filter((x) => x === 'ok').length, stalled: st.filter((x) => x === 'stalled').length },
    };
  });
  const ph = projects.map((p) => {
    const chains = onChains(p).map((c) => c.chain);
    const rs = chains.map((c) => readerOf(p, c));
    const worst = rs.find((r) => r.state === 'stalled') ?? rs.find((r) => r.state === 'no_reader') ?? rs[0] ?? { state: 'unknown', pending: 0, oldestPendingMs: null };
    const d24 = depositsOf(p.slug).filter((d) => (d.blockTsMs ?? 0) > Date.now() - DAY);
    return {
      slug: p.slug,
      name: p.name,
      enabled: p.enabled,
      chains,
      readers: { ...worst, detail: worst.state === 'stalled' ? 'solana: 37 unread, consumer idle 14 min' : worst.state === 'no_reader' ? 'bsc: no consumer group' : 'all streams read' },
      detected24h: d24.length,
      credited24h: p.slug === 'zenith' ? null : d24.filter(isCredited).length,
      notCredited: p.slug === 'zenith' ? null : d24.filter((d) => !isCredited(d) && (d.blockTsMs ?? 0) < Date.now() - 600_000).length,
      lastDepositAt: depositsOf(p.slug)[0]?.recordedAt ?? null,
    };
  });
  const problems = [
    { id: 'stalled:zenith:solana', severity: 'risk', title: 'App Zenith: solana reader stalled', detail: '37 unread on solana:deposits:zenith, oldest 14 min', since: ago(840), href: '/projects/zenith' },
    { id: 'noreader:polaris:bsc', severity: 'delay', title: 'Polaris store: nobody reads bsc', detail: 'no consumer group on bsc:deposits:polaris', since: null, href: '/projects/polaris' },
    { id: 'unhealthy:sol-indexer', severity: 'delay', title: 'sol-indexer reports a problem', detail: 'helius: 401 unauthorized', since: null, href: '/c/sol-indexer' },
    { id: 'chainoff:polaris:optimism', severity: 'info', title: 'optimism-indexer is switched off', detail: 'no project uses it yet', since: null, href: '/c/optimism-indexer' },
  ];
  return {
    verdict: 'at_risk',
    checkedAt: now(),
    problems,
    pipeline,
    projects: ph,
    capacity: [
      { id: 'tron-disk', name: 'TRON node disk', used: 381, total: 450, unit: 'GB', note: 'prunes above 450 GB', level: 'warn' },
      { id: 'dragonfly-mem', name: 'Dragonfly memory', used: 2.4, total: 8, unit: 'GB', note: '', level: 'ok' },
      { id: 'host-disk', name: 'Server disk', used: 395, total: 1800, unit: 'GB', note: '', level: 'ok' },
    ],
  };
}
function mockDelivery(p) {
  const deps = depositsOf(p.slug);
  const chains = onChains(p).map((c) => {
    const cd = deps.filter((d) => d.chain === c.chain);
    const d24 = cd.filter((d) => (d.blockTsMs ?? 0) > Date.now() - DAY);
    const r = readerOf(p, c.chain);
    return {
      chain: c.chain,
      stream: c.stream,
      detected24h: d24.length,
      pending: r.pending,
      oldestPendingMs: r.oldestPendingMs,
      state: r.state,
      readers: r.state === 'no_reader' ? [] : [{ name: `${p.slug}-payments-1`, pending: r.pending, idleMs: r.state === 'stalled' ? 14 * 60_000 : 1200 }],
      credited24h: p.slug === 'zenith' ? null : d24.filter(isCredited).length,
      ignored24h: p.slug === 'zenith' ? null : d24.filter((d) => d.asset === '???').length,
      watched: walletsOf(p.slug, c.chain).length,
      inDb: walletsOf(p.slug, c.chain).length + (c.chain === 'tron' ? 2 : 0),
    };
  });
  const notCredited =
    p.slug === 'zenith'
      ? []
      : deps
          .filter((d) => !isCredited(d) && (d.blockTsMs ?? 0) > Date.now() - DAY && (d.blockTsMs ?? 0) < Date.now() - 600_000)
          .slice(0, 20)
          .map((d) => ({ chain: d.chain, txid: d.txid, logIndex: Number(d.logIndex), to: d.to, asset: d.asset, amountRaw: d.amountRaw, decimals: d.decimals ?? 0, detectedAt: d.recordedAt, reason: d.asset === '???' ? 'unknown token' : 'no CREDITED row in deposit_event' }));
  return { chains, notCredited, creditCheck: p.slug === 'zenith' ? 'no_table' : 'ok', creditError: null };
}
function mockSearch(q) {
  const ql = q.trim().toLowerCase();
  const hits = [];
  if (ql.length >= 2)
    for (const p of projects) if (p.slug.includes(ql) || p.name.toLowerCase().includes(ql)) hits.push({ kind: 'project', project: p.slug, chain: null, title: p.name, detail: p.slug, href: `/projects/${p.slug}` });
  if (ql.length >= 6) {
    const all = projects.flatMap((p) => depositsOf(p.slug));
    for (const d of all.filter((d) => d.txid.toLowerCase().startsWith(ql)).slice(0, 20))
      hits.push({ kind: 'deposit', project: d.tenant, chain: d.chain, title: `${d.chain} ${d.txid}`, detail: `${d.amountRaw} ${d.asset} → ${d.to} (${d.tenant})`, href: `/search?chain=${d.chain}&txid=${encodeURIComponent(d.txid)}`, deposit: d });
    const seen = new Set();
    for (const d of all.filter((d) => d.to.toLowerCase().startsWith(ql))) {
      if (seen.has(d.chain + d.to)) continue;
      seen.add(d.chain + d.to);
      hits.push({ kind: 'wallet', project: d.tenant, chain: d.chain, title: d.to, detail: `${d.tenant} · ${d.chain}`, href: `/projects/${d.tenant}?chain=${d.chain}&q=${encodeURIComponent(d.to)}` });
    }
  }
  return { q, hits };
}
function mockTrace(chain, txid) {
  const d = projects.flatMap((p) => depositsOf(p.slug)).find((x) => x.chain === chain && x.txid.toLowerCase() === txid.toLowerCase());
  if (!d) return null;
  const rec = Date.parse(d.recordedAt);
  const at = (ms) => new Date(rec + ms).toISOString();
  const credited = isCredited(d);
  const stalled = d.tenant === 'zenith' && chain === 'solana';
  const stages = [
    { key: 'block', state: 'done', at: d.blockTsMs ? new Date(d.blockTsMs).toISOString() : null, detail: `block ${d.block}` },
    { key: 'detected', state: 'done', at: d.recordedAt, detail: `${compOf(chain)}` },
    { key: 'published', state: 'done', at: at(40), detail: `${chain}:deposits:${d.tenant}` },
    { key: 'read', state: stalled ? 'pending' : 'done', at: stalled ? null : at(900), detail: stalled ? 'unread: the reader is idle' : `${d.tenant}-payments-1` },
    { key: 'credited', state: d.tenant === 'zenith' ? 'unknown' : credited ? 'done' : 'failed', at: credited && d.tenant !== 'zenith' ? at(2100) : null, detail: d.tenant === 'zenith' ? 'credit check off (no deposit_event table)' : credited ? 'CREDITED in deposit_event' : 'no CREDITED row' },
  ];
  const level = stalled || (!credited && d.tenant !== 'zenith') ? 'risk' : 'ok';
  return { deposit: d, project: d.tenant, stages, verdict: level === 'ok' ? 'Delivered and credited' : stalled ? 'Stuck: the project has not read it' : 'Read, but not credited', verdictLevel: level };
}

const TYPES = { '.html': 'text/html', '.js': 'text/javascript', '.css': 'text/css', '.svg': 'image/svg+xml' };
createServer(async (req, res) => {
  const url = new URL(req.url, 'http://x');
  if (url.pathname.startsWith('/api/')) return api(req, res, url.pathname, url.searchParams);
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
