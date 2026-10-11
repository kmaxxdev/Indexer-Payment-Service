import { test } from 'node:test';
import assert from 'node:assert/strict';
import { sha256 } from '../src/server/crypto.ts';
import { migrate } from '../src/server/db.ts';
import { buildConnectInfo, defaultServiceSql, defaultSql, defaultStream, defaultWalletsSql, maskDbUrl } from '../src/server/projects.ts';
import { internalGet, login, makePanel } from './helpers.ts';

const URL_TRON = 'postgres://zenith_ro:s3cret-pass-XYZ@db.zenith.internal:5432/payments';
const URL_SOL = 'postgresql://sol_ro:other-secret-QQQ@db2.zenith.internal/payments_sol';

async function setup(env: Record<string, string> = {}) {
  const p = makePanel({ HUB_PUBLIC_HOST: 'hub.example.com', ...env });
  const pw = await p.users.add('admin');
  p.docker.add({ id: 'c-tron', ip: '172.20.0.11', project: 'hubtest', service: 'tron-indexer', state: 'running', env: ['INDEXER_ADMIN_TOKEN=admin-token-0001', 'TENANT_IDS=9'] });
  p.docker.add({ id: 'c-sol', ip: '172.20.0.12', project: 'hubtest', service: 'sol-indexer', state: 'running', env: [] });
  p.docker.add({ id: 'c-eth', ip: '172.20.0.13', project: 'hubtest', service: 'ethereum-indexer', state: 'exited', env: [] });
  await p.hub.poll();
  const s = await login(p.app, 'admin', pw);
  const json = async (method: string, path: string, body?: unknown) => {
    const r = await s.call(method, path, body);
    return { status: r.status, body: (await r.json()) as any };
  };
  return { ...p, s, json };
}

async function overlay(p: Awaited<ReturnType<typeof setup>>, id: string, ip: string): Promise<string[]> {
  const r = await internalGet(p.internal, id, ip);
  assert.equal(r.status, 200);
  return (await r.text()).trim().split('\n');
}

test('create: slug rules, duplicate, token + Dragonfly password once, only the token hash stored', async () => {
  const p = await setup();
  for (const slug of ['A', 'x', '1abc', 'ab-c', 'a'.repeat(33), 'default', ''])
    assert.equal((await p.json('POST', '/api/projects', { slug, name: 'X' })).status, 400, slug);
  const r = await p.json('POST', '/api/projects', { slug: 'zenith', name: 'App Zenith' });
  assert.equal(r.status, 200);
  const { token, dragonflyPassword } = r.body.credentials;
  assert.equal(token.length, 43);
  assert.ok(dragonflyPassword.length >= 32);
  assert.equal(r.body.project.slug, 'zenith');
  assert.equal(r.body.project.name, 'App Zenith');
  assert.equal(r.body.project.tokenLast4, token.slice(-4));
  assert.equal(r.body.project.dragonflyUser, 'zenith');
  assert.equal(r.body.project.chainsDetail.length, 9);
  assert.deepEqual(r.body.project.chainsDetail.map((c: any) => c.chain), ['tron', 'solana', 'ton', 'ethereum', 'bsc', 'polygon', 'base', 'arbitrum', 'optimism']);
  assert.deepEqual(r.body.project.chains, []);
  assert.deepEqual(p.acl.calls, ['setUser zenith on']);
  assert.equal(p.acl.passwords.get('zenith'), dragonflyPassword);
  assert.equal((await p.json('POST', '/api/projects', { slug: 'zenith' })).status, 409);

  const row = p.db.prepare('SELECT * FROM projects WHERE slug = ?').get('zenith') as any;
  assert.equal(row.token_hash, sha256(token));
  // neither value is stored or returned again anywhere
  const dump = JSON.stringify(p.db.prepare('SELECT * FROM projects').all()) + JSON.stringify(p.db.prepare('SELECT * FROM kv').all()) + JSON.stringify(p.db.prepare('SELECT * FROM audit').all());
  assert.ok(!dump.includes(token) && !dump.includes(dragonflyPassword));
  for (const path of ['/api/projects', '/api/projects/zenith', '/api/projects/zenith/connect', '/api/projects/zenith/stats']) {
    const text = JSON.stringify((await p.json('GET', path)).body);
    assert.ok(!text.includes(token) && !text.includes(dragonflyPassword), path);
  }
});

test('create fails cleanly when Dragonfly is down; delete keeps a tombstone that reconcile drops', async () => {
  const p = await setup();
  p.acl.fail = 'connect ECONNREFUSED';
  const r = await p.json('POST', '/api/projects', { slug: 'polaris' });
  assert.equal(r.status, 502);
  assert.equal(r.body.error, 'dragonfly_error');
  assert.equal(p.projects.exists('polaris'), false);
  p.acl.fail = null;
  assert.equal((await p.json('POST', '/api/projects', { slug: 'polaris' })).status, 200);
  assert.equal((await p.json('POST', '/api/projects', { slug: 'meridian' })).status, 200);
  assert.equal((await p.json('PUT', '/api/projects/meridian', { enabled: false })).status, 200);
  p.acl.fail = 'down';
  assert.equal((await p.json('DELETE', '/api/projects/polaris')).status, 200); // the rows go anyway
  assert.equal(p.projects.exists('polaris'), false);
  p.acl.fail = null;
  p.acl.calls = [];
  const rec = await p.projects.reconcile();
  assert.deepEqual(rec, { updated: ['meridian'], missing: [], deleted: ['polaris'] });
  assert.deepEqual(p.acl.calls, ['setEnabled meridian off', 'deleteUser polaris']);
  assert.deepEqual((await p.projects.reconcile()).deleted, []); // tombstone cleared
});

test('chains: database URL required to enable, masked, tenant ids lowest-free / explicit / fixed', async () => {
  const p = await setup();
  for (const slug of ['meridian', 'polaris', 'zenith']) await p.json('POST', '/api/projects', { slug });
  let r = await p.json('PUT', '/api/projects/zenith/chains/tron', { enabled: true });
  assert.equal(r.status, 400);
  assert.equal(r.body.error, 'database_url_required');
  assert.equal((await p.json('PUT', '/api/projects/zenith/chains/tron', { databaseUrl: 'mysql://x@y/z' })).body.error, 'bad_database_url');
  assert.equal((await p.json('PUT', '/api/projects/zenith/chains/tron', { databaseUrl: 'postgres://a b@c/d' })).body.error, 'bad_database_url');
  assert.equal((await p.json('PUT', '/api/projects/zenith/chains/nope', {})).status, 404);
  assert.equal((await p.json('PUT', '/api/projects/zenith/chains/tron', { foo: 1 })).body.error, 'bad_field');

  r = await p.json('PUT', '/api/projects/zenith/chains/tron', { tenantId: 2, databaseUrl: URL_TRON, enabled: true });
  assert.equal(r.status, 200);
  const tron = r.body.chainsDetail.find((c: any) => c.chain === 'tron');
  assert.equal(tron.tenantId, 2);
  assert.equal(tron.enabled, true);
  assert.equal(tron.databaseUrl, 'postgres://••••ents');
  assert.equal(tron.component, 'tron-indexer');
  assert.equal(tron.sql, defaultSql('tron'));
  assert.equal(tron.walletsSql, defaultWalletsSql('tron'));
  assert.equal(tron.serviceSql, defaultServiceSql('tron'));
  assert.equal(tron.stream, 'tron:deposits:zenith');
  assert.ok(!JSON.stringify(r.body).includes('s3cret'));
  assert.deepEqual(r.body.chains, [{ chain: 'tron', enabled: true }]);
  // the masked form sent back keeps the URL; another masked form is refused
  assert.equal((await p.json('PUT', '/api/projects/zenith/chains/tron', { databaseUrl: 'postgres://••••ents' })).status, 200);
  assert.equal(p.projects.chainConfig('zenith', 'tron').url, URL_TRON);
  assert.equal((await p.json('PUT', '/api/projects/zenith/chains/tron', { databaseUrl: 'postgres://••••abcd' })).body.error, 'bad_database_url');
  // the id never changes; clearing the URL of an enabled chain is refused
  assert.equal((await p.json('PUT', '/api/projects/zenith/chains/tron', { tenantId: 3 })).body.error, 'tenant_id_fixed');
  assert.equal((await p.json('PUT', '/api/projects/zenith/chains/tron', { tenantId: 2 })).status, 200);
  assert.equal((await p.json('PUT', '/api/projects/zenith/chains/tron', { databaseUrl: '' })).body.error, 'database_url_required');

  // lowest free id: 0, then 1 (2 is zenith's)
  assert.equal((await p.json('PUT', '/api/projects/meridian/chains/tron', { databaseUrl: URL_TRON, enabled: true })).body.chainsDetail[0].tenantId, 0);
  assert.equal((await p.json('PUT', '/api/projects/polaris/chains/tron', {})).body.chainsDetail[0].tenantId, 1);
  // taken explicitly
  r = await p.json('PUT', '/api/projects/zenith/chains/solana', { tenantId: 0 });
  assert.equal(r.body.chainsDetail[1].tenantId, 0); // solana's 0 is free
  r = await p.json('PUT', '/api/projects/polaris/chains/solana', { tenantId: 0 });
  assert.equal(r.status, 409);
  assert.equal(r.body.error, 'tenant_id_taken');
  assert.equal((await p.json('PUT', '/api/projects/polaris/chains/solana', { tenantId: 64 })).body.error, 'bad_tenant_id');
  // a deleted project frees its ids
  await p.json('DELETE', '/api/projects/meridian');
  assert.equal(p.db.prepare("SELECT COUNT(*) AS n FROM project_chains WHERE chain = 'tron'").get()!.n, 2);
});

test('chains: SQL folded to one statement, ; and non-SELECT refused, defaults stored as null; stream rules', async () => {
  const p = await setup();
  await p.json('POST', '/api/projects', { slug: 'zenith' });
  let r = await p.json('PUT', '/api/projects/zenith/chains/ton', { sql: "SELECT address\n  FROM wallets\r\n WHERE chain='ton';\n" });
  assert.equal(r.status, 200);
  assert.equal(r.body.chainsDetail[2].sql, "SELECT address FROM wallets WHERE chain='ton'");
  assert.equal((await p.json('PUT', '/api/projects/zenith/chains/ton', { sql: 'SELECT 1; DROP TABLE x' })).body.error, 'bad_sql');
  assert.equal((await p.json('PUT', '/api/projects/zenith/chains/ton', { walletsSql: 'DELETE FROM x' })).body.error, 'bad_sql');
  r = await p.json('PUT', '/api/projects/zenith/chains/ton', { sql: '', walletsSql: 'WITH a AS (SELECT 1) SELECT * FROM a' });
  assert.equal(r.body.chainsDetail[2].sql, defaultSql('ton'));
  const row = p.db.prepare("SELECT sql, wallets_sql, stream FROM project_chains WHERE chain = 'ton'").get() as any;
  assert.equal(row.sql, null);
  assert.equal(row.wallets_sql, 'WITH a AS (SELECT 1) SELECT * FROM a');
  assert.equal((await p.json('PUT', '/api/projects/zenith/chains/ton', { stream: 'ton:deposits:other' })).body.error, 'bad_stream');
  assert.equal((await p.json('PUT', '/api/projects/zenith/chains/ton', { stream: 'hub:deposits' })).body.error, 'bad_stream');
  r = await p.json('PUT', '/api/projects/zenith/chains/ton', { stream: 'payments:ton:deposits:zenith' });
  assert.equal(r.body.chainsDetail[2].stream, 'payments:ton:deposits:zenith');
  r = await p.json('PUT', '/api/projects/zenith/chains/ton', { stream: '' });
  assert.equal(r.body.chainsDetail[2].stream, defaultStream('ton', 'zenith'));
});

test('overlay: TENANT_* from the enabled chains of enabled projects, unsets for the rest, prefixed variants unset', async () => {
  const p = await setup();
  const created: Record<string, string> = {};
  for (const slug of ['meridian', 'polaris', 'zenith']) created[slug] = (await p.json('POST', '/api/projects', { slug })).body.credentials.token;
  await p.json('PUT', '/api/projects/meridian/chains/tron', { tenantId: 0, databaseUrl: URL_TRON, enabled: true });
  await p.json('PUT', '/api/projects/polaris/chains/tron', { tenantId: 1, databaseUrl: URL_TRON, enabled: false });
  await p.json('PUT', '/api/projects/zenith/chains/tron', { tenantId: 2, databaseUrl: URL_TRON, enabled: true, sql: "SELECT address FROM x WHERE it's = 'ok'".replace("it's", 'its') });
  await p.json('PUT', '/api/projects/zenith/chains/solana', { tenantId: 0, databaseUrl: URL_SOL, enabled: true });

  const lines = await overlay(p, 'tron-indexer', '172.20.0.11');
  const exports = lines.filter((l) => l.startsWith('export '));
  assert.deepEqual(exports, [
    "export TENANT_0_DATABASE_URL='" + URL_TRON + "'",
    "export TENANT_0_NAME='meridian'",
    `export TENANT_0_SERVICE_SQL='${defaultServiceSql('tron').replaceAll("'", `'\\''`)}'`,
    `export TENANT_0_SQL='${defaultSql('tron').replaceAll("'", `'\\''`)}'`,
    "export TENANT_0_STREAM='tron:deposits:meridian'",
    `export TENANT_0_TOKEN_SHA256='${sha256(created.meridian!)}'`,
    "export TENANT_2_DATABASE_URL='" + URL_TRON + "'",
    "export TENANT_2_NAME='zenith'",
    `export TENANT_2_SERVICE_SQL='${defaultServiceSql('tron').replaceAll("'", `'\\''`)}'`,
    "export TENANT_2_SQL='SELECT address FROM x WHERE its = '\\''ok'\\'''",
    "export TENANT_2_STREAM='tron:deposits:zenith'",
    `export TENANT_2_TOKEN_SHA256='${sha256(created.zenith!)}'`,
    "export TENANT_IDS='0,2'",
  ]);
  const unsets = lines.filter((l) => l.startsWith('unset '));
  assert.equal(unsets.length, 62 * 6); // TENANT_<n>_* for the 62 unused ids; tron has no prefixed variant
  assert.ok(unsets.includes('unset TENANT_1_NAME'));
  assert.ok(unsets.includes('unset TENANT_63_TOKEN_SHA256'));
  assert.ok(unsets.includes('unset TENANT_1_SERVICE_SQL'));
  assert.ok(!unsets.some((l) => /TENANT_(0|2)_/.test(l)));

  const sol = await overlay(p, 'sol-indexer', '172.20.0.12');
  assert.ok(sol.includes("export TENANT_IDS='0'"));
  assert.ok(sol.includes("export TENANT_0_DATABASE_URL='" + URL_SOL + "'"));
  assert.ok(sol.includes('unset SOL_TENANT_IDS'));
  assert.ok(sol.includes('unset SOL_TENANT_0_DATABASE_URL'));
  assert.ok(sol.includes('unset SOL_TENANT_0_SERVICE_SQL'));
  assert.equal(sol.filter((l) => l.startsWith('unset SOL_TENANT_')).length, 1 + 64 * 6);

  // a disabled project drops out; no tenant at all → TENANT_IDS unset (the indexer boots with none)
  await p.json('PUT', '/api/projects/zenith', { enabled: false });
  const sol2 = await overlay(p, 'sol-indexer', '172.20.0.12');
  assert.ok(sol2.includes('unset TENANT_IDS'));
  assert.ok(!sol2.some((l) => l.startsWith('export TENANT_')));
  assert.ok((await overlay(p, 'tron-indexer', '172.20.0.11')).includes("export TENANT_IDS='0'"));
});

test('overlay precedence: compose < mode < tenants < overrides; TENANT_* overrides refused; env table source "tenants", URL masked', async () => {
  const p = await setup();
  await p.json('POST', '/api/projects', { slug: 'zenith' });
  await p.json('PUT', '/api/projects/zenith/chains/tron', { tenantId: 0, databaseUrl: URL_TRON, enabled: true });
  for (const key of ['TENANT_IDS', 'TENANT_0_NAME', 'SOL_TENANT_IDS', 'EVM_TENANT_3_SQL']) {
    const r = await p.json('PUT', '/api/components/tron-indexer/env', { set: { [key]: 'x' } });
    assert.equal(r.status, 400, key);
    assert.equal(r.body.error, 'managed_key');
  }
  // dropping a stale one is allowed; a stale one from before v2 is inert on an indexer
  p.db.prepare("INSERT INTO env_overrides (component, key, value_enc, updated_at) VALUES ('tron-indexer', 'TENANT_IDS', ?, 'x')").run(
    (await import('../src/server/crypto.ts')).encrypt(p.cfg.masterKey, '7'),
  );
  assert.ok((await overlay(p, 'tron-indexer', '172.20.0.11')).includes("export TENANT_IDS='0'"));
  assert.equal((await p.json('PUT', '/api/components/tron-indexer/env', { set: { TENANT_IDS: null } })).status, 200);

  const d = (await p.json('GET', '/api/components/tron-indexer')).body;
  const ids = d.env.find((r: any) => r.key === 'TENANT_IDS');
  assert.deepEqual([ids.default, ids.effective, ids.source], ['9', '0', 'tenants']); // compose said 9
  const url = d.env.find((r: any) => r.key === 'TENANT_0_DATABASE_URL');
  assert.equal(url.source, 'tenants');
  assert.equal(url.secret, true);
  assert.equal(url.effective, '••••ents');
  assert.equal(url.description, 'Generated from project zenith (Projects page).');
  assert.ok(!JSON.stringify(d).includes('s3cret'));
  // unsets of keys nobody set are not listed
  assert.equal(d.env.filter((r: any) => /^TENANT_5_/.test(r.key)).length, 0);
});

test('pending apply: per component and chain, cleared by Apply (restart) or a later container start', async () => {
  const p = await setup();
  await p.json('POST', '/api/projects', { slug: 'zenith' });
  assert.deepEqual((await p.json('GET', '/api/apply')).body, { pending: [] });
  // walletsSql is panel-only: nothing pending
  await p.json('PUT', '/api/projects/zenith/chains/tron', { walletsSql: 'SELECT address, now() AS created_at, null AS label, null AS status FROM x' });
  assert.deepEqual((await p.json('GET', '/api/apply')).body.pending, []);
  await p.json('PUT', '/api/projects/zenith/chains/tron', { databaseUrl: URL_TRON, enabled: true });
  await p.json('PUT', '/api/projects/zenith/chains/ethereum', { databaseUrl: URL_TRON, enabled: true });
  assert.deepEqual((await p.json('GET', '/api/apply')).body.pending, ['tron-indexer', 'ethereum-indexer']);
  let d = (await p.json('GET', '/api/projects/zenith')).body;
  assert.deepEqual(d.pending, ['tron-indexer', 'ethereum-indexer']);
  assert.equal(d.chainsDetail[0].pending, true);
  assert.equal(d.chainsDetail[1].pending, false);

  const r = await p.json('POST', '/api/apply', {});
  assert.deepEqual(r.body.restarted, ['tron-indexer']);
  assert.deepEqual(r.body.failed.map((f: any) => f.component), ['ethereum-indexer']); // exited: applies on its next start
  assert.ok(p.docker.calls.includes('restart c-tron 30'));
  assert.deepEqual((await p.json('GET', '/api/apply')).body.pending, ['ethereum-indexer']);
  // the ethereum container starts later (a redeploy): its new start time clears it
  const eth = p.docker.containers.find((c) => c.id === 'c-eth')!;
  eth.state = 'running';
  await new Promise((r) => setTimeout(r, 5));
  eth.startedAt = new Date().toISOString();
  await p.hub.poll();
  assert.deepEqual((await p.json('GET', '/api/apply')).body.pending, []);
  await new Promise((r) => setTimeout(r, 5));
  // a token rotation changes TOKEN_SHA256 → pending again
  const rot = await p.json('POST', '/api/projects/zenith/rotate', { what: 'token' });
  assert.equal(rot.body.value.length, 43);
  assert.deepEqual((await p.json('GET', '/api/apply')).body.pending, ['tron-indexer', 'ethereum-indexer']);
  assert.ok((await overlay(p, 'tron-indexer', '172.20.0.11')).includes(`export TENANT_0_TOKEN_SHA256='${sha256(rot.body.value)}'`));
  assert.equal((await p.json('POST', '/api/apply', { components: ['tron-node'] })).status, 400);
  d = (await p.json('POST', '/api/apply', { components: ['tron-indexer'] })).body;
  assert.deepEqual(d.restarted, ['tron-indexer']);
  assert.deepEqual((await p.json('GET', '/api/apply')).body.pending, ['ethereum-indexer']);
  // the Dragonfly password: a new one through ACL SETUSER, nothing pending
  const df = await p.json('POST', '/api/projects/zenith/rotate', { what: 'dragonfly' });
  assert.equal(p.acl.passwords.get('zenith'), df.body.value);
  assert.equal((await p.json('POST', '/api/projects/zenith/rotate', { what: 'x' })).status, 400);
});

test('connect info: private (published ports, streams, Dragonfly, the node on the edge) and public (/v1/<chain>, /node/tron, no Dragonfly)', async () => {
  const p = await setup({ TRON_INDEXER_PUBLISH_PORT: '20040', HUB_PRIVATE_ADDR: '10.0.5.1' });
  await p.json('POST', '/api/projects', { slug: 'zenith', name: 'Zenith' });
  await p.json('PUT', '/api/projects/zenith/chains/tron', { databaseUrl: URL_TRON, enabled: true });
  await p.json('PUT', '/api/projects/zenith/chains/polygon', { databaseUrl: URL_TRON, enabled: true });
  await p.json('PUT', '/api/projects/zenith/chains/solana', { databaseUrl: URL_SOL }); // configured, off
  const c = (await p.json('GET', '/api/projects/zenith/connect')).body;
  assert.equal(
    c.private,
    [
      '# indexer-hub: Zenith (zenith), private network (10.0.5.1)',
      '# <PROJECT_TOKEN> / <DRAGONFLY_PASSWORD> were shown once; rotate them on the project page for new ones',
      'INDEXER_ADMIN_TOKEN=<PROJECT_TOKEN>',
      'INDEXER_TENANT=zenith',
      'INDEXER_URL_TRON=http://10.0.5.1:20040',
      'INDEXER_URL_POLYGON=http://10.0.5.1:21045',
      'DEPOSITS_STREAM_TRON=tron:deposits:zenith',
      'DEPOSITS_STREAM_POLYGON=polygon:deposits:zenith',
      'STREAM_DRAGONFLY_URL=redis://zenith:<DRAGONFLY_PASSWORD>@10.0.5.1:21640',
      'TRON_HTTP_ENDPOINTS=http://10.0.5.1:21000/node/tron',
      'TRON_NODE_TOKEN=<NODE_TOKEN>',
      '',
    ].join('\n'),
  );
  assert.equal(
    c.public,
    [
      '# indexer-hub: Zenith (zenith), public (https://hub.example.com)',
      '# <PROJECT_TOKEN> / <DRAGONFLY_PASSWORD> were shown once; rotate them on the project page for new ones',
      'INDEXER_ADMIN_TOKEN=<PROJECT_TOKEN>',
      'INDEXER_TENANT=zenith',
      'INDEXER_URL_TRON=https://hub.example.com/v1/tron',
      'INDEXER_URL_POLYGON=https://hub.example.com/v1/polygon',
      'TRON_HTTP_ENDPOINTS=https://hub.example.com/node/tron',
      'TRON_NODE_TOKEN=<NODE_TOKEN>',
      '',
    ].join('\n'),
  );
  assert.ok(c.notes.some((n: string) => n.includes('Apply')));
  assert.ok(c.notes.some((n: string) => n.includes('X-Node-Token') && n.includes('node-*')));
  // no TRON: no node lines
  await p.json('PUT', '/api/projects/zenith/chains/tron', { enabled: false });
  const noTron = (await p.json('GET', '/api/projects/zenith/connect')).body;
  assert.ok(!noTron.private.includes('TRON_') && !noTron.public.includes('TRON_'));
  assert.ok(!noTron.notes.some((n: string) => n.includes('X-Node-Token')));
  // every NET name and the published-port overrides
  const all = buildConnectInfo(
    {
      slug: 'x',
      name: 'X',
      enabled: true,
      pending: [],
      chainsDetail: (['tron', 'solana', 'ton', 'ethereum', 'bsc', 'polygon', 'base', 'arbitrum', 'optimism'] as const).map((chain) => ({
        chain,
        component: '',
        enabled: true,
        tenantId: 0,
        databaseUrl: null,
        sql: '',
        walletsSql: '',
        serviceSql: '',
        stream: `${chain}:deposits:x`,
        pending: false,
      })),
    },
    { ...p.cfg, publicHost: null, publishPorts: { ...p.cfg.publishPorts, bsc: 30044 }, edgePrivatePort: 31000 },
  );
  assert.equal(all.public, null);
  assert.match(all.private, /^TRON_HTTP_ENDPOINTS=http:\/\/10\.0\.5\.1:31000\/node\/tron$/m);
  assert.deepEqual(
    all.private.split('\n').filter((l) => l.startsWith('INDEXER_URL_')),
    [
      'INDEXER_URL_TRON=http://10.0.5.1:20040',
      'INDEXER_URL_SOLANA=http://10.0.5.1:21041',
      'INDEXER_URL_TON=http://10.0.5.1:21042',
      'INDEXER_URL_ETHEREUM=http://10.0.5.1:21043',
      'INDEXER_URL_BSC=http://10.0.5.1:30044',
      'INDEXER_URL_POLYGON=http://10.0.5.1:21045',
      'INDEXER_URL_BASE=http://10.0.5.1:21046',
      'INDEXER_URL_ARBITRUM=http://10.0.5.1:21047',
      'INDEXER_URL_OPTIMISM=http://10.0.5.1:21048',
    ],
  );
});

test('wallets / test / stats: Postgres reads, the indexer watch count with the admin token, URL never leaked', async () => {
  const p = await setup();
  await p.json('POST', '/api/projects', { slug: 'zenith' });
  await p.json('PUT', '/api/projects/zenith/chains/tron', { databaseUrl: URL_TRON, enabled: true });
  p.pg.answer = (text) => {
    if (text.includes('LIMIT $3')) return [{ address: 'TAddr1', created_at: new Date('2026-10-08T10:00:00Z'), label: 'a', status: 'ACTIVE' }];
    if (text.startsWith('SELECT count(*) AS total')) return [{ total: '12', d1: '3' }];
    if (text.startsWith('SELECT count(*) AS n')) return [{ n: '12' }];
    return [];
  };
  const seen: { url: string; token: string | null }[] = [];
  p.hub.fetchFn = (async (url: string, init: RequestInit) => {
    seen.push({ url: String(url), token: new Headers(init?.headers).get('x-indexer-token') });
    return new Response(JSON.stringify({ network: 'tron', tenant: 'zenith', deposits: 12, treasury: 0, hotwallet: 1, gaswallet: 0 }), { status: 200 });
  }) as typeof fetch;

  let r = await p.json('GET', '/api/projects/zenith/wallets?chain=tron&q=TA_d%&since=2026-10-01T00:00:00Z&limit=500&offset=0');
  assert.equal(r.status, 200);
  assert.deepEqual(r.body, { chain: 'tron', total: 12, items: [{ address: 'TAddr1', createdAt: '2026-10-08T10:00:00.000Z', label: 'a', status: 'ACTIVE' }], error: null });
  const q = p.pg.queries.find((x) => x.text.includes('LIMIT $3'))!;
  assert.deepEqual(q.values, ['%TA\\_d\\%%', '2026-10-01T00:00:00.000Z', 200, 0]); // limit capped, LIKE escaped
  assert.match(q.text, /FROM \(SELECT address, "createdAt" AS created_at, label, status FROM deposit_address WHERE network='tron'\) w/);
  assert.equal(p.pg.queries[0]!.text, 'BEGIN READ ONLY');
  assert.equal(p.pg.queries[1]!.text, 'SET LOCAL statement_timeout = 5000');
  assert.equal((await p.json('GET', '/api/projects/zenith/wallets')).status, 400); // chain required
  assert.equal((await p.json('GET', '/api/projects/zenith/wallets?chain=tron&since=yesterday')).status, 400);
  r = await p.json('GET', '/api/projects/zenith/wallets?chain=ton');
  assert.equal(r.body.error, 'no database URL is set for this chain');

  r = await p.json('POST', '/api/projects/zenith/chains/tron/test');
  assert.equal(r.body.ok, true);
  assert.equal(r.body.watched, 12);
  assert.equal(r.body.wallets, 12);
  assert.ok(p.pg.queries.some((x) => x.text === `SELECT count(*) AS n FROM (${defaultSql('tron')}) s`));

  p.db.prepare(
    "INSERT INTO deposits (chain, tenant, txid, log_index, to_addr, recorded_at) VALUES ('tron', 'zenith', 't1', '0', 'TAddr1', ?), ('tron', 'zenith', 't2', '0', 'TAddr1', ?), ('tron', 'other', 't3', '0', 'X', ?)",
  ).run(new Date().toISOString(), new Date(Date.now() - 3 * 86400_000).toISOString(), new Date().toISOString());
  r = await p.json('GET', '/api/projects/zenith/stats');
  assert.deepEqual(r.body, {
    chains: [{ chain: 'tron', wallets: 12, wallets24h: 3, deposits24h: 1, deposits7d: 2, watched: { deposits: 12, treasury: 0, hotwallet: 1, gaswallet: 0 }, error: null }],
    recorder: { ok: true, lastAt: '2026-10-09T00:00:00.000Z', error: null },
  });
  assert.deepEqual(seen.at(-1), { url: 'http://tron-indexer:21040/watch/count?name=zenith', token: 'admin-token-0001' });
  assert.equal((await p.json('GET', '/api/projects')).body[0].deposits24h, 1);

  // a database error comes back as text without the URL or its password
  p.pg.answer = () => {
    throw new Error(`connect failed for ${URL_TRON} (password s3cret-pass-XYZ rejected)`);
  };
  r = await p.json('GET', '/api/projects/zenith/wallets?chain=tron');
  assert.equal(r.status, 200);
  assert.ok(r.body.error.includes('connect failed'));
  assert.ok(!r.body.error.includes('s3cret') && !r.body.error.includes('db.zenith.internal'), r.body.error);
  r = await p.json('POST', '/api/projects/zenith/chains/tron/test');
  assert.equal(r.body.ok, false);
  assert.ok(!JSON.stringify(r.body).includes('s3cret'));
  r = await p.json('GET', '/api/projects/zenith/stats');
  assert.ok(r.body.chains[0].error.startsWith('wallets: '));
  assert.ok(!JSON.stringify(r.body).includes('s3cret'));
});

test('a changed URL or a deleted project closes its Postgres pools', async () => {
  const p = await setup();
  await p.json('POST', '/api/projects', { slug: 'zenith' });
  await p.json('PUT', '/api/projects/zenith/chains/tron', { databaseUrl: URL_TRON });
  await p.json('PUT', '/api/projects/zenith/chains/solana', { databaseUrl: URL_SOL });
  await p.json('GET', '/api/projects/zenith/wallets?chain=tron');
  await p.json('GET', '/api/projects/zenith/wallets?chain=solana');
  assert.equal(p.projectDb.size, 2);
  await p.json('PUT', '/api/projects/zenith/chains/tron', { databaseUrl: URL_TRON.replace('payments', 'payments2') });
  assert.equal(p.projectDb.size, 1);
  assert.deepEqual(p.pg.ended, [URL_TRON]);
  await p.json('DELETE', '/api/projects/zenith');
  assert.equal(p.projectDb.size, 0);
  assert.deepEqual(p.pg.ended, [URL_TRON, URL_SOL]);
});

test('deposits: paging by id, chain and since filters, they stay after the project is deleted', async () => {
  const p = await setup();
  await p.json('POST', '/api/projects', { slug: 'zenith' });
  const ins = p.db.prepare("INSERT INTO deposits (chain, tenant, txid, log_index, to_addr, amount_raw, decimals, block_ts_ms, recorded_at) VALUES (?, 'zenith', ?, '0', 'A', '5', 6, 1, ?)");
  for (let i = 1; i <= 5; i++) ins.run(i % 2 ? 'tron' : 'ton', `tx${i}`, `2026-10-0${i}T00:00:00.000Z`);
  let r = await p.json('GET', '/api/projects/zenith/deposits?limit=2');
  assert.deepEqual(r.body.items.map((d: any) => d.txid), ['tx5', 'tx4']);
  assert.equal(r.body.nextBefore, r.body.items[1].id);
  assert.deepEqual(Object.keys(r.body.items[0]).sort(), ['amountRaw', 'asset', 'block', 'blockTsMs', 'chain', 'contract', 'decimals', 'from', 'id', 'logIndex', 'recordedAt', 'tenant', 'to', 'txid']);
  r = await p.json('GET', `/api/projects/zenith/deposits?limit=2&before=${r.body.nextBefore}`);
  assert.deepEqual(r.body.items.map((d: any) => d.txid), ['tx3', 'tx2']);
  r = await p.json('GET', `/api/projects/zenith/deposits?limit=2&before=${r.body.nextBefore}`);
  assert.deepEqual([r.body.items.map((d: any) => d.txid), r.body.nextBefore], [['tx1'], null]);
  r = await p.json('GET', '/api/projects/zenith/deposits?chain=tron&since=2026-10-02T00:00:00Z');
  assert.deepEqual(r.body.items.map((d: any) => d.txid), ['tx5', 'tx3']);
  assert.equal((await p.json('GET', '/api/projects/zenith/deposits?chain=doge')).status, 400);
  assert.equal((await p.json('GET', '/api/projects/nope/deposits')).status, 404);
  await p.json('DELETE', '/api/projects/zenith');
  assert.equal(p.db.prepare('SELECT COUNT(*) AS n FROM deposits').get()!.n, 5);
});

test('audit: every project mutation recorded, never a token, password, URL or SQL value', async () => {
  const p = await setup();
  const c = (await p.json('POST', '/api/projects', { slug: 'zenith' })).body.credentials;
  await p.json('PUT', '/api/projects/zenith', { name: 'Renamed' });
  await p.json('PUT', '/api/projects/zenith/chains/tron', { databaseUrl: URL_TRON, enabled: true, sql: 'SELECT address FROM secret_table_name' });
  const tok = (await p.json('POST', '/api/projects/zenith/rotate', { what: 'token' })).body.value;
  const pw = (await p.json('POST', '/api/projects/zenith/rotate', { what: 'dragonfly' })).body.value;
  await p.json('PUT', '/api/projects/zenith/chains/tron', { databaseUrl: 'bad' }); // failed: audited too
  await p.json('POST', '/api/apply', {});
  await p.json('DELETE', '/api/projects/zenith');
  const entries = (await p.json('GET', '/api/audit?limit=100')).body.entries;
  const actions = entries.map((e: any) => e.action);
  for (const a of ['project.create', 'project.update', 'project.chain', 'project.rotate', 'projects.apply', 'project.delete']) assert.ok(actions.includes(a), a);
  const chainEntry = entries.find((e: any) => e.action === 'project.chain' && e.detail.includes('changed'));
  assert.deepEqual(JSON.parse(chainEntry.detail).changed.sort(), ['databaseUrl', 'enabled', 'sql', 'tenantId']);
  const text = JSON.stringify(entries);
  for (const secret of [c.token, c.dragonflyPassword, tok, pw, 's3cret', 'db.zenith.internal', 'secret_table_name']) assert.ok(!text.includes(secret), secret);
});

test('helpers: masked database URL', () => {
  assert.equal(maskDbUrl(null), null);
  assert.equal(maskDbUrl(URL_TRON), 'postgres://••••ents');
  assert.equal(maskDbUrl('postgres://x'), 'postgres://••••');
});

test('migration 4: a v3 database gets project_chains.service_sql, existing rows keep the default (NULL)', async () => {
  const p = await setup();
  await p.json('POST', '/api/projects', { slug: 'zenith' });
  await p.json('PUT', '/api/projects/zenith/chains/tron', { databaseUrl: URL_TRON, enabled: true });
  // back to the v3 shape
  p.db.exec('ALTER TABLE project_chains DROP COLUMN service_sql; UPDATE schema_version SET version = 3;');
  migrate(p.db);
  assert.equal((p.db.prepare('SELECT version FROM schema_version').get() as any).version, 5); // 4 and then 5 (deposits indexes)
  assert.equal((p.db.prepare("SELECT service_sql FROM project_chains WHERE chain = 'tron'").get() as any).service_sql, null);
  assert.equal((await p.json('GET', '/api/projects/zenith')).body.chainsDetail[0].serviceSql, defaultServiceSql('tron'));
  migrate(p.db); // idempotent
  assert.equal((p.db.prepare('SELECT version FROM schema_version').get() as any).version, 5);
});

test('serviceSql: default per chain, validated like sql, null = default, "" = off (unset), sql/walletsSql unchanged', async () => {
  const p = await setup();
  await p.json('POST', '/api/projects', { slug: 'zenith' });
  assert.equal(defaultServiceSql('ton'), `SELECT "type", address FROM service_wallet WHERE network='ton'`);
  let r = await p.json('PUT', '/api/projects/zenith/chains/tron', { tenantId: 0, databaseUrl: URL_TRON, enabled: true });
  assert.equal(r.body.chainsDetail[0].serviceSql, defaultServiceSql('tron'));
  for (const bad of ['DELETE FROM service_wallet', 'SELECT 1; DROP TABLE x', 'SELECT ' + 'x'.repeat(8000)])
    assert.equal((await p.json('PUT', '/api/projects/zenith/chains/tron', { serviceSql: bad })).body.error, 'bad_sql', bad.slice(0, 20));
  assert.equal((await p.json('PUT', '/api/projects/zenith/chains/tron', { serviceSql: 5 })).body.error, 'bad_field');
  const row = () => p.db.prepare("SELECT sql, wallets_sql, service_sql FROM project_chains WHERE chain = 'tron'").get() as any;
  const env = async () => (await overlay(p, 'tron-indexer', '172.20.0.11')).filter((l) => l.includes('TENANT_0_SERVICE_SQL'));

  // default: emitted, stored NULL
  assert.equal(row().service_sql, null);
  assert.deepEqual(await env(), [`export TENANT_0_SERVICE_SQL='${defaultServiceSql('tron').replaceAll("'", `'\\''`)}'`]);
  // custom: folded to one line, trailing ; dropped
  r = await p.json('PUT', '/api/projects/zenith/chains/tron', { serviceSql: 'SELECT kind AS "type", addr AS address\n FROM wallets;' });
  assert.equal(r.body.chainsDetail[0].serviceSql, 'SELECT kind AS "type", addr AS address FROM wallets');
  assert.deepEqual(await env(), [`export TENANT_0_SERVICE_SQL='SELECT kind AS "type", addr AS address FROM wallets'`]);
  // '' (or blanks) = off: stored '', returned '', the key unset
  r = await p.json('PUT', '/api/projects/zenith/chains/tron', { serviceSql: '  ' });
  assert.equal(r.status, 200);
  assert.equal(r.body.chainsDetail[0].serviceSql, '');
  assert.equal(row().service_sql, '');
  assert.deepEqual(await env(), ['unset TENANT_0_SERVICE_SQL']);
  assert.equal(p.projects.chainConfig('zenith', 'tron').serviceSql, '');
  // absent = keep (off stays off)
  await p.json('PUT', '/api/projects/zenith/chains/tron', { sql: "SELECT address FROM x WHERE network='tron'" });
  assert.equal(row().service_sql, '');
  // null = back to the default; the default text sent back is stored as NULL too
  r = await p.json('PUT', '/api/projects/zenith/chains/tron', { serviceSql: null });
  assert.equal(r.body.chainsDetail[0].serviceSql, defaultServiceSql('tron'));
  assert.equal(row().service_sql, null);
  await p.json('PUT', '/api/projects/zenith/chains/tron', { serviceSql: '' });
  await p.json('PUT', '/api/projects/zenith/chains/tron', { serviceSql: defaultServiceSql('tron') });
  assert.equal(row().service_sql, null);
  // sql / walletsSql keep their old meaning: '' = the default, null = keep
  await p.json('PUT', '/api/projects/zenith/chains/tron', { sql: null, walletsSql: null });
  assert.equal(row().sql, "SELECT address FROM x WHERE network='tron'");
  await p.json('PUT', '/api/projects/zenith/chains/tron', { sql: '', walletsSql: '' });
  assert.deepEqual([row().sql, row().wallets_sql], [null, null]);
  // the env table describes the generated key
  const d = (await p.json('GET', '/api/components/tron-indexer')).body;
  assert.equal(d.env.find((x: any) => x.key === 'TENANT_0_SERVICE_SQL')?.description, 'Generated from project zenith (Projects page).');
  assert.equal(p.projects.tenantNotes('tron-indexer').TENANT_0_SERVICE_SQL, 'Generated from project zenith (Projects page).');
  // never a manual override
  assert.equal((await p.json('PUT', '/api/components/tron-indexer/env', { set: { TENANT_0_SERVICE_SQL: 'x' } })).body.error, 'managed_key');
});

test('serviceSql: a change marks the indexer pending and is audited by name only', async () => {
  const p = await setup();
  await p.json('POST', '/api/projects', { slug: 'zenith' });
  await p.json('PUT', '/api/projects/zenith/chains/tron', { databaseUrl: URL_TRON, enabled: true });
  await p.json('POST', '/api/apply', {});
  await new Promise((r) => setTimeout(r, 5));
  assert.deepEqual((await p.json('GET', '/api/apply')).body.pending, []);
  // sending the default again changes nothing
  await p.json('PUT', '/api/projects/zenith/chains/tron', { serviceSql: defaultServiceSql('tron') });
  assert.deepEqual((await p.json('GET', '/api/apply')).body.pending, []);
  await p.json('PUT', '/api/projects/zenith/chains/tron', { serviceSql: '' });
  assert.deepEqual((await p.json('GET', '/api/apply')).body.pending, ['tron-indexer']);
  await p.json('PUT', '/api/projects/zenith/chains/tron', { serviceSql: 'SELECT "type", address FROM secret_service_table' });
  const entries = (await p.json('GET', '/api/audit?limit=100')).body.entries.filter((e: any) => e.action === 'project.chain');
  assert.deepEqual(JSON.parse(entries[0].detail).changed, ['serviceSql']);
  assert.ok(!JSON.stringify(entries).includes('secret_service_table'));
});

test('chain test: the service wallets query is counted, its failure only reported, off = not run, URL never leaked', async () => {
  const p = await setup();
  await p.json('POST', '/api/projects', { slug: 'zenith' });
  await p.json('PUT', '/api/projects/zenith/chains/tron', { databaseUrl: URL_TRON, enabled: true });
  let service: () => Record<string, unknown>[] = () => [{ n: '3', other: '0' }];
  p.pg.answer = (text) => {
    if (text.includes('service_wallet') || text.includes('svc')) return service();
    if (text.startsWith('SELECT count(*) AS n')) return [{ n: '12' }];
    return [];
  };
  let r = await p.json('POST', '/api/projects/zenith/chains/tron/test');
  assert.deepEqual([r.body.ok, r.body.watched, r.body.wallets, r.body.error, r.body.service, r.body.serviceError], [true, 12, 12, null, 3, null]);
  const q = p.pg.queries.find((x) => x.text.includes('service_wallet'))!;
  assert.ok(q.text.includes(`FROM (${defaultServiceSql('tron')}) s`));
  assert.ok(q.text.includes('s."type"') && q.text.includes('s.address')); // both columns must exist
  // the same READ ONLY wrapper and timeout as the other queries
  const i = p.pg.queries.indexOf(q);
  assert.deepEqual([p.pg.queries[i - 2]!.text, p.pg.queries[i - 1]!.text], ['BEGIN READ ONLY', 'SET LOCAL statement_timeout = 5000']);

  // rows of an unknown type: a warning, the count stays
  service = () => [{ n: '3', other: '1' }];
  r = await p.json('POST', '/api/projects/zenith/chains/tron/test');
  assert.deepEqual([r.body.ok, r.body.service], [true, 3]);
  assert.match(r.body.serviceError, /^serviceSql: 1 row\(s\) without an address or with a type other than/);

  // a failing service query does not fail the test, and its error is scrubbed
  service = () => {
    throw new Error(`relation "service_wallet" does not exist (${URL_TRON}, password s3cret-pass-XYZ)`);
  };
  r = await p.json('POST', '/api/projects/zenith/chains/tron/test');
  assert.deepEqual([r.body.ok, r.body.error, r.body.service], [true, null, null]);
  assert.match(r.body.serviceError, /^serviceSql: relation "service_wallet" does not exist/);
  assert.ok(!JSON.stringify(r.body).includes('s3cret') && !JSON.stringify(r.body).includes('db.zenith.internal'), r.body.serviceError);

  // off: not run
  await p.json('PUT', '/api/projects/zenith/chains/tron', { serviceSql: '' });
  const before = p.pg.queries.length;
  r = await p.json('POST', '/api/projects/zenith/chains/tron/test');
  assert.deepEqual([r.body.ok, r.body.service, r.body.serviceError], [true, null, null]);
  assert.ok(!p.pg.queries.slice(before).some((x) => x.text.includes('service_wallet')));
  // no database URL: the old answer plus the empty service fields
  r = await p.json('POST', '/api/projects/zenith/chains/ton/test');
  assert.deepEqual(r.body, { ok: false, watched: null, wallets: null, error: 'no database URL is set for this chain', ms: 0, service: null, serviceError: null });
});
