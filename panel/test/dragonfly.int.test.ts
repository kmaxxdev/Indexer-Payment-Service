// Pins the project ACL rule against a real Dragonfly (docs/PLAN.md, "One Dragonfly"). Skipped when
// docker or the image is unavailable.
import { after, before, test } from 'node:test';
import assert from 'node:assert/strict';
import net from 'node:net';
import { Redis } from 'ioredis';
import { openDb } from '../src/server/db.ts';
import { aclSetUserArgs, Dragonfly, importKeys, reconcileAcl } from '../src/server/dragonfly.ts';
import { silentLogger } from '../src/server/log.ts';
import { Recorder, RedisDepositSource } from '../src/server/recorder.ts';
import { dockerSkip, exec, freePort, run, stop, waitFor } from './docker.ts';

const IMAGE = 'docker.dragonflydb.io/dragonflydb/dragonfly:v1.34.2';
const skip = dockerSkip(IMAGE);
const ADMIN_PW = 'admin-pw-for-tests';
let port = 0;
let id = '';
let admin: Redis;
let df: Dragonfly;

const url = (user: string, pw: string, db = 0) => `redis://${user}:${pw}@127.0.0.1:${port}/${db}`;
const client = async (user: string, pw: string) => {
  const c = new Redis(url(user, pw), { lazyConnect: true, retryStrategy: () => null, maxRetriesPerRequest: 0 });
  c.on('error', () => {});
  await c.connect();
  return c;
};
/** The reply or 'ERR <first word of the error>' (NOPERM, WRONGPASS, …). */
const call = async (c: Redis, ...args: string[]): Promise<string> => {
  try {
    return JSON.stringify(await c.call(args[0]!, ...args.slice(1)));
  } catch (e) {
    return `ERR ${(e as Error).message.split(' ')[0]}`;
  }
};
/** Raw RESP (ioredis cannot read RESP3): the replies of `cmds` as one string. */
const raw = (cmds: string[][]) =>
  new Promise<string>((resolve) => {
    const s = net.connect(port, '127.0.0.1');
    let buf = '';
    s.on('data', (d) => (buf += d));
    s.write(cmds.map((c) => `*${c.length}\r\n` + c.map((a) => `$${Buffer.byteLength(a)}\r\n${a}\r\n`).join('')).join(''));
    setTimeout(() => {
      s.destroy();
      resolve(buf);
    }, 300);
  });

/** AUTH over a raw socket: '+OK' or the error word ('-WRONGPASS'). */
const auth = async (user: string, pw: string) => (await raw([['AUTH', user, pw]])).split(/[\s]/)[0];

before(async () => {
  if (skip) return;
  port = await freePort();
  id = run(['-p', `127.0.0.1:${port}:6379`, IMAGE, `--requirepass=${ADMIN_PW}`, '--aclfile=/data/users.acl', '--proactor_threads=2']);
  await waitFor(async () => {
    const c = new Redis(url('default', ADMIN_PW), { lazyConnect: true, retryStrategy: () => null, maxRetriesPerRequest: 0 });
    c.on('error', () => {});
    try {
      await c.connect();
      return (await c.ping()) === 'PONG';
    } finally {
      c.disconnect();
    }
  });
  admin = await client('default', ADMIN_PW);
  df = new Dragonfly(url('default', ADMIN_PW), silentLogger);
});

after(() => {
  admin?.disconnect();
  df?.close();
  if (id) stop(id);
});

test('ACL rule: the exact SETUSER arguments', () => {
  assert.deepEqual(aclSetUserArgs('zenith', true, 'pw'), [
    'SETUSER', 'zenith', 'on', 'resetpass', '>pw', 'resetkeys', '~*:deposits:zenith', 'resetchannels',
    '-@all', '+@stream', '+xgroup', '+ping', '+hello', '+auth', '+info', '+quit',
  ]);
  assert.deepEqual(aclSetUserArgs('zenith', false, null).slice(0, 4), ['SETUSER', 'zenith', 'off', 'resetkeys']);
});

test('a project user: its own deposit streams as a consumer, NOPERM on everything else', { skip }, async () => {
  await df.setUser('zenith', 'zenith-pw-1', true);
  await df.setUser('polaris', 'polaris-pw-1', true);
  await admin.xadd('tron:deposits:zenith', '*', 'tenant', 'zenith');
  await admin.xadd('tron:deposits:polaris', '*', 'tenant', 'polaris');
  await admin.set('plain', 'x');
  const u = await client('zenith', 'zenith-pw-1');

  const own = 'tron:deposits:zenith';
  const allowed: string[][] = [
    ['PING'],
    ['AUTH', 'zenith', 'zenith-pw-1'],
    ['HELLO', '2', 'AUTH', 'zenith', 'zenith-pw-1'],
    ['INFO', 'server'],
    ['XGROUP', 'CREATE', own, 'payments', '0', 'MKSTREAM'],
    ['XGROUP', 'CREATE', 'solana:deposits:zenith', 'payments', '$', 'MKSTREAM'],
    ['XREADGROUP', 'GROUP', 'payments', 'c1', 'COUNT', '10', 'BLOCK', '50', 'STREAMS', own, '>'],
    ['XAUTOCLAIM', own, 'payments', 'c2', '0', '0-0'],
    ['XPENDING', own, 'payments'],
    ['XLEN', own],
    ['XRANGE', own, '-', '+'],
  ];
  for (const cmd of allowed) assert.doesNotMatch(await call(u, ...cmd), /^ERR/, cmd.join(' '));
  const [entryId] = (await u.call('XRANGE', own, '-', '+')) as [string, string[]][];
  assert.equal(await call(u, 'XACK', own, 'payments', entryId![0]), '1');
  assert.equal(await call(u, 'XDEL', own, entryId![0]), '1');
  // RESP3 handshake with AUTH (node-redis / go-redis style)
  assert.match(await raw([['HELLO', '3', 'AUTH', 'zenith', 'zenith-pw-1'], ['PING']]), /^%7.*\+PONG\r\n$/s);

  const other = 'tron:deposits:polaris';
  const denied: string[][] = [
    ['XREADGROUP', 'GROUP', 'g', 'c', 'STREAMS', other, '0'],
    ['XREAD', 'STREAMS', other, '0'],
    ['XRANGE', other, '-', '+'],
    ['XREVRANGE', other, '+', '-'],
    ['XLEN', other],
    ['XADD', other, '*', 'a', '1'],
    ['XDEL', other, '0-1'],
    ['XACK', other, 'g', '0-1'],
    ['XTRIM', other, 'MAXLEN', '0'],
    ['XAUTOCLAIM', other, 'g', 'c', '0', '0-0'],
    ['XPENDING', other, 'g'],
    ['XGROUP', 'CREATE', other, 'g', '$'],
    ['XADD', 'hub:deposits', '*', 'a', '1'],
    ['XINFO', 'STREAM', other], // Dragonfly skips the key check on XINFO: never granted
    ['XINFO', 'GROUPS', own],
    ['GET', 'plain'],
    ['SET', 'tron:deposits:zenith', 'x'],
    ['DEL', own],
    ['KEYS', '*'],
    ['SCAN', '0'],
    ['FLUSHALL'],
    ['FLUSHDB'],
    ['CONFIG', 'GET', '*'],
    ['ACL', 'LIST'],
    ['ACL', 'SETUSER', 'evil', 'on', '>x', '~*', '+@all'],
    ['CLIENT', 'LIST'], // CLIENT is not granted: it would allow CLIENT KILL / PAUSE of everyone
    ['CLIENT', 'KILL', 'ID', '1'],
    ['CLIENT', 'SETINFO', 'LIB-NAME', 'x'],
    ['EVAL', 'return 1', '0'],
    ['SUBSCRIBE', 'x'],
    ['SELECT', '1'],
    ['COMMAND', 'COUNT'],
    ['DEBUG', 'OBJECT', own],
    ['SHUTDOWN'],
  ];
  for (const cmd of denied) assert.equal(await call(u, ...cmd), 'ERR NOPERM', cmd.join(' '));
  assert.equal(await call(u, 'PING'), '"PONG"'); // the denials did not break the connection
  u.disconnect();

  // persisted in the aclfile
  const file = exec(id, ['cat', '/data/users.acl']);
  assert.match(file, /^USER zenith ON #[0-9a-f]+ ~\*:deposits:zenith resetchannels -@all \+@stream \+xgroup \+ping \+hello \+auth \+info \+quit/m);
  assert.match(file, /^USER default ON /m);
});

test('off closes consumers and keeps the password; on and a no-op reconcile leave connections alone; rotation and delete close them', { skip }, async () => {
  await df.setUser('rot', 'rot-pw-1', true);
  let live = await client('rot', 'rot-pw-1');
  await df.setEnabled('rot', true); // already as wanted: nothing sent
  assert.equal(await call(live, 'PING'), '"PONG"');
  await df.setEnabled('rot', false);
  assert.equal(await auth('rot', 'rot-pw-1'), '-WRONGPASS');
  assert.match(await call(live, 'PING'), /^ERR/); // switched off: its consumers are cut
  live.disconnect();
  await df.setEnabled('rot', true);
  assert.equal(await auth('rot', 'rot-pw-1'), '+OK');
  live = await client('rot', 'rot-pw-1');
  await reconcileAcl(df, [{ slug: 'rot', enabled: true }], []);
  assert.equal(await call(live, 'PING'), '"PONG"'); // a panel restart does not disconnect payments
  await df.setUser('rot', 'rot-pw-2', true);
  assert.equal(await auth('rot', 'rot-pw-1'), '-WRONGPASS');
  assert.equal(await auth('rot', 'rot-pw-2'), '+OK');
  assert.match(await call(live, 'PING'), /^ERR/); // rotated: the old session is gone too
  live.disconnect();
  live = await client('rot', 'rot-pw-2');
  await df.deleteUser('rot');
  assert.match(await call(live, 'PING'), /^ERR/);
  live.disconnect();
  await assert.rejects(df.deleteUser('default'));
});

test('reconcile: rules re-pinned, disabled → off, tombstones dropped, missing users created without a password, default untouched', { skip }, async () => {
  await df.setUser('keep', 'keep-pw', true);
  await df.setUser('gone', 'gone-pw', true);
  await admin.call('ACL', 'SETUSER', 'keep', '+@all'); // drifted
  const r = await reconcileAcl(df, [{ slug: 'keep', enabled: false }, { slug: 'fresh', enabled: true }], ['gone', 'default']);
  assert.deepEqual(r, { updated: ['keep', 'fresh'], missing: ['fresh'], deleted: ['gone'] });
  const users = await df.users();
  assert.ok(users.includes('default') && users.includes('keep') && users.includes('fresh') && !users.includes('gone'));
  const keep = (await admin.call('ACL', 'GETUSER', 'keep')) as unknown[];
  assert.ok(JSON.stringify(keep).includes('"off"'));
  assert.ok(!JSON.stringify(keep).includes('+@all'));
  assert.equal(await auth('fresh', ''), '-WRONGPASS');
});

test('dragonfly import: SCAN + DUMP + RESTORE, TTL kept, existing keys skipped unless --replace, dry run', { skip }, async () => {
  const src = url('default', ADMIN_PW, 2);
  const dst = url('default', ADMIN_PW, 3);
  const a = new Redis(src);
  const b = new Redis(dst);
  try {
    await a.xadd('tron:deposits:zenith', '*', 'txid', 't1');
    await a.hset('tron:cursor', 'block', '100');
    await a.set('tron:seen:1', 'x', 'PX', 600_000);
    await a.set('other:key', 'y');
    await b.set('tron:cursor', 'already');
    const dry = await importKeys(src, dst, { match: ['tron:*'], dryRun: true, replace: false });
    assert.deepEqual([dry.scanned, dry.copied.sort(), dry.skipped], [3, ['tron:deposits:zenith', 'tron:seen:1'], ['tron:cursor']]);
    assert.equal(await b.exists('tron:seen:1'), 0);
    const r = await importKeys(src, dst, { match: ['tron:*'], dryRun: false, replace: false });
    assert.deepEqual([r.copied.sort(), r.skipped, r.failed], [['tron:deposits:zenith', 'tron:seen:1'], ['tron:cursor'], []]);
    assert.equal(await b.xlen('tron:deposits:zenith'), 1);
    assert.ok((await b.pttl('tron:seen:1')) > 500_000);
    assert.equal(await b.get('tron:cursor'), 'already');
    assert.equal(await b.exists('other:key'), 0);
    const rep = await importKeys(src, dst, { match: ['tron:cursor'], dryRun: false, replace: true });
    assert.deepEqual(rep.copied, ['tron:cursor']);
    assert.equal(await b.hget('tron:cursor', 'block'), '100');
    // --rename: restored under the new name, TTL kept, reported as old → new
    await a.set('solana:seen:sig:4000', '1', 'PX', 600_000);
    await a.set('solana:recent', 'r');
    const ren = await importKeys(src, dst, { match: ['solana:*'], dryRun: false, replace: false, rename: [{ from: 'solana:seen:', to: 'solana:seen:zenith:' }] });
    assert.deepEqual(ren.copied.sort(), ['solana:recent', 'solana:seen:sig:4000 → solana:seen:zenith:sig:4000']);
    assert.equal(await b.exists('solana:seen:sig:4000'), 0);
    assert.ok((await b.pttl('solana:seen:zenith:sig:4000')) > 500_000);
  } finally {
    a.disconnect();
    b.disconnect();
  }
});

test('recorder against Dragonfly: group at $ with MKSTREAM, rows inserted, entries acked', { skip }, async () => {
  const stream = 'hub:deposits:test';
  const db = openDb(':memory:');
  const rec = new Recorder(db, new RedisDepositSource(url('default', ADMIN_PW), stream, silentLogger), silentLogger);
  rec.start();
  await waitFor(async () => rec.status().ok, 10_000);
  const fields = ['tenant', 'zenith', 'network', 'tron', 'asset', 'USDT', 'contract', 'C', 'txid', 'tx1', 'log_index', '0', 'block', '5', 'to', 'TTo', 'from', 'TFrom', 'amount_raw', '7', 'decimals', '6', 'confirmations', '20', 'block_ts_ms', '1790000000000'];
  await admin.xadd(stream, '*', ...fields);
  await admin.xadd(stream, '*', ...fields); // the duplicate the contract allows
  await waitFor(async () => (db.prepare('SELECT COUNT(*) AS n FROM deposits').get() as any).n === 1, 10_000);
  await waitFor(async () => {
    const p = (await admin.call('XPENDING', stream, 'hub-recorder')) as [number];
    return Number(p[0]) === 0;
  }, 10_000);
  await rec.stop();
});
