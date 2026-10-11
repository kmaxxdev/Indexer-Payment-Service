// ProjectDb against a real Postgres: the wrapping SQL, READ ONLY, one statement only, the timeout,
// scrubbed errors. Skipped when docker or the image is unavailable.
import { after, before, test } from 'node:test';
import assert from 'node:assert/strict';
import pg from 'pg';
import { silentLogger } from '../src/server/log.ts';
import { ProjectDb } from '../src/server/projectdb.ts';
import { defaultServiceSql, defaultSql, defaultWalletsSql } from '../src/server/projects.ts';
import { dockerSkip, freePort, run, stop, waitFor } from './docker.ts';

const IMAGE = 'postgres:18-alpine';
const skip = dockerSkip(IMAGE);
const PW = 'pg-test-Secret-77';
let id = '';
let url = '';
const pdb = new ProjectDb(silentLogger);

before(async () => {
  if (skip) return;
  const port = await freePort();
  id = run(['-p', `127.0.0.1:${port}:5432`, '-e', `POSTGRES_PASSWORD=${PW}`, IMAGE]);
  url = `postgres://postgres:${PW}@127.0.0.1:${port}/postgres`;
  await waitFor(async () => {
    const c = new pg.Client({ connectionString: url });
    try {
      await c.connect();
      await c.query('SELECT 1');
      return true;
    } finally {
      await c.end().catch(() => {});
    }
  }, 60_000);
  const c = new pg.Client({ connectionString: url });
  await c.connect();
  await c.query('CREATE SEQUENCE s');
  await c.query(`CREATE TABLE deposit_address (address text, network text, status text, "createdAt" timestamp, label text)`);
  await c.query(`INSERT INTO deposit_address VALUES
    ('TAaa1', 'tron', 'ACTIVE', now() - interval '1 hour', 'one'),
    ('TBbb2', 'tron', 'ACTIVE', now() - interval '3 days', null),
    ('TCc_3', 'tron', 'INACTIVE', null, 'three'),
    ('EQton', 'ton', 'ACTIVE', now(), null)`);
  await c.query(`CREATE TABLE service_wallet ("type" text, address text, network text)`);
  await c.query(`INSERT INTO service_wallet VALUES ('treasury', 'TTre1', 'tron'), ('hotwallet', 'THot1', 'tron'), ('gaswallet', 'EQgas', 'ton')`);
  await c.end();
});

after(async () => {
  await pdb.closeAll();
  if (id) stop(id);
});

test('wallets: search (LIKE chars literal), since, newest first with nulls last, paging, total', { skip }, async () => {
  const w = defaultWalletsSql('tron');
  let r = await pdb.wallets(1, 'tron', url, w, { limit: 10, offset: 0 });
  assert.equal(r.total, 3);
  assert.deepEqual(r.items.map((x) => x.address), ['TAaa1', 'TBbb2', 'TCc_3']);
  assert.equal(r.items[0]!.label, 'one');
  assert.match(r.items[0]!.createdAt!, /^\d{4}-\d\d-\d\dT/);
  assert.equal(r.items[2]!.createdAt, null);
  r = await pdb.wallets(1, 'tron', url, w, { q: 'c_', limit: 10, offset: 0 });
  assert.deepEqual([r.total, r.items.map((x) => x.address)], [1, ['TCc_3']]);
  r = await pdb.wallets(1, 'tron', url, w, { q: 'b', limit: 10, offset: 0 }); // ILIKE
  assert.deepEqual(r.items.map((x) => x.address), ['TBbb2']);
  r = await pdb.wallets(1, 'tron', url, w, { since: new Date(Date.now() - 86400_000).toISOString(), limit: 10, offset: 0 });
  assert.deepEqual([r.total, r.items.map((x) => x.address)], [1, ['TAaa1']]);
  r = await pdb.wallets(1, 'tron', url, w, { limit: 1, offset: 1 });
  assert.deepEqual([r.total, r.items.map((x) => x.address)], [3, ['TBbb2']]);
  assert.deepEqual(await pdb.walletStats(1, 'tron', url, w), { total: 3, last24h: 1 });
});

test('test connection: the cold-load query and the wallets query counted', { skip }, async () => {
  const r = await pdb.test(1, 'tron', url, defaultSql('tron'), defaultWalletsSql('tron'));
  assert.deepEqual([r.ok, r.watched, r.wallets, r.error], [true, 2, 3, null]);
  const bad = await pdb.test(1, 'tron', url, 'SELECT address FROM nope', defaultWalletsSql('tron'));
  assert.equal(bad.ok, false);
  assert.match(bad.error!, /^sql: relation "nope" does not exist/);
  assert.equal(bad.wallets, 3);
});

test('test connection: the service wallets query counted on its own, never failing the test', { skip }, async () => {
  let r = await pdb.test(1, 'tron', url, defaultSql('tron'), defaultWalletsSql('tron'), defaultServiceSql('tron'));
  assert.deepEqual([r.ok, r.service, r.serviceError], [true, 2, null]);
  r = await pdb.test(1, 'tron', url, defaultSql('tron'), defaultWalletsSql('tron'), '');
  assert.deepEqual([r.ok, r.service, r.serviceError], [true, null, null]); // off: not run
  r = await pdb.test(1, 'tron', url, defaultSql('tron'), defaultWalletsSql('tron'), 'SELECT address FROM service_wallet');
  assert.equal(r.ok, true);
  assert.match(r.serviceError!, /^serviceSql: column s\.type does not exist/);
  r = await pdb.test(1, 'tron', url, defaultSql('tron'), defaultWalletsSql('tron'), `SELECT 'cold' AS "type", address FROM service_wallet`);
  assert.deepEqual([r.ok, r.service], [true, 3]);
  assert.match(r.serviceError!, /3 row\(s\) without an address or with a type other than/);
});

test('read-only: writes fail, a data-modifying CTE fails, a smuggled second statement fails, the rows stay', { skip }, async () => {
  await assert.rejects(pdb.test(1, 'tron', url, "SELECT nextval('s') AS address", defaultWalletsSql('tron')).then((r) => {
    if (r.error) throw new Error(r.error);
  }), /read-only transaction/);
  await assert.rejects(
    pdb.wallets(1, 'tron', url, 'WITH d AS (DELETE FROM deposit_address RETURNING *) SELECT address, null::timestamp AS created_at, null AS label, null AS status FROM d', { limit: 5, offset: 0 }),
    /data-modifying|read-only/,
  );
  const smuggled = await pdb.test(1, 'tron', url, 'SELECT 1) s; COMMIT; DELETE FROM deposit_address; SELECT count(*) FROM (SELECT 1', defaultWalletsSql('tron'));
  assert.equal(smuggled.ok, false);
  assert.match(smuggled.error!, /multiple commands|syntax/i);
  assert.equal((await pdb.walletStats(1, 'tron', url, defaultWalletsSql('tron'))).total, 3);
});

test('statement_timeout 5 s; connection errors without the URL or the password', { skip, timeout: 30_000 }, async () => {
  const t0 = Date.now();
  await assert.rejects(pdb.walletStats(1, 'tron', url, `SELECT 'a' AS address, now() AS created_at FROM pg_sleep(30)`), /statement timeout|canceling/i);
  assert.ok(Date.now() - t0 < 12_000);
  const wrong = url.replace(PW, 'Wrong-Password-99');
  const r = await pdb.test(2, 'tron', wrong, defaultSql('tron'), defaultWalletsSql('tron'));
  assert.equal(r.ok, false);
  assert.match(r.error!, /password authentication failed/);
  assert.ok(!r.error!.includes('Wrong-Password-99') && !r.error!.includes(PW) && !r.error!.includes('127.0.0.1:'), r.error!);
});
