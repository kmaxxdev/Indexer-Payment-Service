import { test } from 'node:test';
import assert from 'node:assert/strict';
import { randomBytes } from 'node:crypto';
import { mkdtempSync, rmSync } from 'node:fs';
import os from 'node:os';
import path from 'node:path';
import { parseArgs, run } from '../src/cli.ts';
import { loadConfig, PUBLISH_PORTS } from '../src/server/config.ts';
import { sha256 } from '../src/server/crypto.ts';
import { openDb } from '../src/server/db.ts';
import { silentLogger } from '../src/server/log.ts';
import { renamedKey } from '../src/server/dragonfly.ts';
import { ProjectService } from '../src/server/projects.ts';
import { FakeAcl } from './helpers.ts';

function tmpEnv(extra: Record<string, string> = {}) {
  const dir = mkdtempSync(path.join(os.tmpdir(), 'hub-cli-'));
  const env = { HUB_DB_PATH: path.join(dir, 'hub.db'), HUB_MASTER_KEY: randomBytes(32).toString('hex'), ...extra };
  return { env, done: () => rmSync(dir, { recursive: true, force: true }) };
}

test('args: positional, --k v, --k=v, repeatable, booleans', () => {
  const r = parseArgs(['import', 'zenith', '--chain', 'tron:2', '--chain=solana:0', '--dry-run', '--db-url-env', 'X']);
  assert.deepEqual(r.pos, ['import', 'zenith']);
  assert.deepEqual(Object.fromEntries(r.flags), { chain: ['tron:2', 'solana:0'], 'dry-run': ['1'], 'db-url-env': ['X'] });
  assert.throws(() => parseArgs(['--name']));
});

test('hub project add / import / list: credentials once, fixed tenant ids, the URL from an env var', async () => {
  const t = tmpEnv({ ZENITH_DB: 'postgres://ro:pw-in-env@db/zenith' });
  const acl = new FakeAcl();
  const out: string[] = [];
  try {
    assert.equal(await run(['project', 'add', 'meridian', '--name', 'Tron Yara'], (s) => out.push(s), { env: t.env, acl }), 0);
    const token = out[1]!.split('\n')[1]!;
    assert.match(out.join('\n'), /project meridian created\./);
    assert.equal(acl.passwords.get('meridian'), out[2]!.split('\n')[1]);
    out.length = 0;
    assert.equal(await run(['project', 'import', 'meridian', '--chain', 'tron:0'], (s) => out.push(s), { env: t.env, acl }), 0);
    assert.deepEqual(out.slice(0, 1), ['meridian tron: tenant 0, disabled (no database URL)']);
    out.length = 0;
    assert.equal(await run(['project', 'import', 'zenith', '--chain', 'tron:2', '--chain', 'solana:0', '--chain', 'ton:0', '--db-url-env', 'ZENITH_DB'], (s) => out.push(s), { env: t.env, acl }), 0);
    assert.match(out[0]!, /^project zenith created\./); // created on the fly, credentials printed
    assert.ok(out.includes('zenith tron: tenant 2, enabled') && out.includes('zenith solana: tenant 0, enabled') && out.includes('zenith ton: tenant 0, enabled'));
    assert.ok(!out.join('\n').includes('pw-in-env'));
    // a clash or a changed id is refused
    out.length = 0;
    assert.equal(await run(['project', 'import', 'meridian', '--chain', 'tron:2'], (s) => out.push(s), { env: t.env, acl }), 1);
    assert.match(out[0]!, /tenant id 2 of tron belongs to zenith|never changes/);
    assert.equal(await run(['project', 'import', 'zenith', '--chain', 'tron:1', '--db-url-env', 'NOPE'], (s) => out.push(s), { env: t.env, acl }), 1);
    out.length = 0;
    assert.equal(await run(['project', 'list'], (s) => out.push(s), { env: t.env, acl }), 0);
    assert.match(out[0]!, /^meridian\s+enabled\s+Tron Yara\s+tron:0\(off\)$/);
    assert.match(out[1]!, /^zenith\s+enabled\s+zenith\s+tron:2 solana:0 ton:0$/);

    const db = openDb(t.env.HUB_DB_PATH);
    const p = new ProjectService({ db, masterKey: Buffer.from(t.env.HUB_MASTER_KEY, 'hex'), log: silentLogger, acl });
    assert.equal(p.chainConfig('zenith', 'solana').url, 'postgres://ro:pw-in-env@db/zenith');
    assert.equal((db.prepare("SELECT token_hash FROM projects WHERE slug = 'meridian'").get() as any).token_hash, sha256(token));
    const audit = JSON.stringify(db.prepare('SELECT * FROM audit').all());
    assert.ok(audit.includes('project.import') && !audit.includes('pw-in-env') && !audit.includes(token));
    db.close();
  } finally {
    t.done();
  }
});

test('hub dragonfly import: --from-env, --match, --dry-run reach the copier; the target is HUB_DRAGONFLY_URL', async () => {
  const t = tmpEnv({ OLD_DF: 'redis://:old@tron-dragonfly:6379', HUB_DRAGONFLY_PASSWORD: 'p@ss' });
  const out: string[] = [];
  let seen: unknown = null;
  try {
    const code = await run(['dragonfly', 'import', '--from-env', 'OLD_DF', '--match', 'tron:*', '--match', 'hub:*', '--dry-run'], (s) => out.push(s), {
      env: t.env,
      importKeys: async (from, to, opts) => {
        seen = { from, to, match: opts.match, dryRun: opts.dryRun, replace: opts.replace };
        return { scanned: 3, copied: ['a', 'b'], skipped: ['c'], failed: [] };
      },
    });
    assert.equal(code, 0);
    assert.deepEqual(seen, { from: 'redis://:old@tron-dragonfly:6379', to: 'redis://default:p%40ss@dragonfly:6379', match: ['tron:*', 'hub:*'], dryRun: true, replace: false });
    assert.deepEqual(out, ['dry run: 3 key(s) scanned, 2 would be copied, 1 skipped (exist in the target), 0 failed', 'skipped c']);
    assert.equal(await run(['dragonfly', 'import'], (s) => out.push(s), { env: t.env }), 1);
  } finally {
    t.done();
  }
});

test('hub dragonfly import --rename: parsed into prefix pairs, malformed values refused', async () => {
  const t = tmpEnv({ OLD_DF: 'redis://:old@sol-dragonfly:6379', HUB_DRAGONFLY_PASSWORD: 'pw' });
  let seen: unknown = null;
  try {
    const argv = ['dragonfly', 'import', '--from-env', 'OLD_DF', '--match', 'solana:*', '--rename', 'solana:seen:=solana:seen:zenith:'];
    const code = await run(argv, () => {}, {
      env: t.env,
      importKeys: async (_from, _to, opts) => {
        seen = opts.rename;
        return { scanned: 0, copied: [], skipped: [], failed: [] };
      },
    });
    assert.equal(code, 0);
    assert.deepEqual(seen, [{ from: 'solana:seen:', to: 'solana:seen:zenith:' }]);
    for (const bad of ['solana:seen:', '=x', 'x=', 'a b=c']) {
      const out: string[] = [];
      assert.equal(await run(['dragonfly', 'import', '--from-env', 'OLD_DF', '--rename', bad], (s) => out.push(s), { env: t.env }), 1);
      assert.match(out.join('\n'), /--rename/);
    }
    assert.equal(renamedKey('solana:seen:sig:4000', [{ from: 'solana:seen:', to: 'solana:seen:zenith:' }]), 'solana:seen:zenith:sig:4000');
    assert.equal(renamedKey('solana:recent', [{ from: 'solana:seen:', to: 'solana:seen:zenith:' }]), 'solana:recent');
  } finally {
    t.done();
  }
});

test('config: v2 settings and their defaults', () => {
  const base = { HUB_MASTER_KEY: randomBytes(32).toString('hex'), HUB_INTERNAL_TOKEN: 'x'.repeat(20) };
  const d = loadConfig(base);
  assert.equal(d.publicHost, null);
  assert.equal(d.privateAddr, '10.0.5.1');
  assert.equal(d.dragonflyUrl, 'redis://dragonfly:6379');
  assert.equal(d.depositsStream, 'hub:deposits');
  assert.equal(d.dragonflyPublishPort, 21640);
  assert.equal(d.panelUpstream, 'panel:8080');
  assert.deepEqual(d.publishPorts, { tron: 20040, solana: 21041, ton: 21042, ethereum: 21043, bsc: 21044, polygon: 21045, base: 21046, arbitrum: 21047, optimism: 21048 });
  const c = loadConfig({ ...base, HUB_PUBLIC_HOST: 'https://Hub.Example.com/', HUB_PRIVATE_ADDR: '10.9.0.1', HUB_DRAGONFLY_PASSWORD: 'a/b', TRON_INDEXER_PUBLISH_PORT: '30040' });
  assert.equal(c.publicHost, 'hub.example.com');
  assert.equal(c.privateAddr, '10.9.0.1');
  assert.equal(c.dragonflyUrl, 'redis://default:a%2Fb@dragonfly:6379');
  assert.equal(c.publishPorts.tron, 30040);
  assert.equal(loadConfig({ ...base, HUB_DRAGONFLY_URL: 'redis://x:y@z:1' }).dragonflyUrl, 'redis://x:y@z:1');
  assert.throws(() => loadConfig({ ...base, [PUBLISH_PORTS.bsc.env]: 'nope' }));
});
