// `hub` CLI (inside the panel container: docker exec -it <panel> hub …). Users exist only through it.

import { Users } from './server/auth.ts';
import { dbPathFromEnv, dragonflyUrlFromEnv, parseMasterKey } from './server/config.ts';
import { audit, checkMasterKey, openDb, type DB } from './server/db.ts';
import { Dragonfly, importKeys, parseRename, type AclAdmin } from './server/dragonfly.ts';
import { silentLogger } from './server/log.ts';
import { ProjectService } from './server/projects.ts';

const USAGE = `usage:
  hub user add <login>       create a user, print a generated password once
  hub user reset <login>     set a new generated password (ends the user's sessions)
  hub user list              list users
  hub user disable <login>   block logins (ends sessions)
  hub user enable <login>
  hub user delete <login>
  hub sessions revoke <login>  end every session of the user

  hub project add <slug> [--name N]
                             create a project; prints its token and Dragonfly password once
  hub project list
  hub project import <slug> --chain tron:2 --chain solana:0 … [--db-url-env VAR] [--name N]
                             create the project if needed (credentials printed once) and its chain
                             rows with these tenant ids; the database URL is read from env VAR
                             (never from the command line) and enables the chains; new rows get the
                             default SQL (cold-load, wallets, service wallets) and stream, existing
                             rows keep theirs (change them in the panel)
  hub dragonfly import (--from <redis-url> | --from-env VAR) [--match 'tron:*' …] [--rename <from>=<to> …]
                       [--dry-run] [--replace]
                             copy keys into the shared Dragonfly (SCAN + DUMP + RESTORE); existing keys
                             are skipped and listed unless --replace; --rename restores a key starting
                             with <from> under <to> + the rest of its name

env: HUB_DB_PATH (default /data/hub.db); projects also HUB_MASTER_KEY and HUB_DRAGONFLY_URL
     (or HUB_DRAGONFLY_PASSWORD)`;

export type CliDeps = { env?: NodeJS.ProcessEnv; acl?: AclAdmin; importKeys?: typeof importKeys };

/** positional args + flags (--k v, --k=v; repeatable ones collected; --dry-run / --replace are booleans) */
export function parseArgs(argv: string[]): { pos: string[]; flags: Map<string, string[]> } {
  const pos: string[] = [];
  const flags = new Map<string, string[]>();
  const booleans = new Set(['dry-run', 'replace']);
  for (let i = 0; i < argv.length; i++) {
    const a = argv[i]!;
    if (!a.startsWith('--')) {
      pos.push(a);
      continue;
    }
    const eq = a.indexOf('=');
    const k = a.slice(2, eq > 0 ? eq : undefined);
    let v: string;
    if (eq > 0) v = a.slice(eq + 1);
    else if (booleans.has(k)) v = '1';
    else {
      const next = argv[i + 1];
      if (next === undefined || next.startsWith('--')) throw new Error(`--${k} needs a value`);
      v = next;
      i++;
    }
    flags.set(k, [...(flags.get(k) ?? []), v]);
  }
  return { pos, flags };
}

function one(flags: Map<string, string[]>, k: string): string | undefined {
  const v = flags.get(k);
  if (v && v.length > 1) throw new Error(`--${k} given more than once`);
  return v?.[0];
}

async function projectCmd(db: DB, argv: string[], out: (s: string) => void, deps: CliDeps): Promise<number> {
  const env = deps.env ?? process.env;
  const { pos, flags } = parseArgs(argv);
  const [cmd, slug] = pos;
  const act = (action: string, target: string, detail?: unknown) => audit(db, { actor: 'cli', ip: null, action, target, detail });
  const key = parseMasterKey(env.HUB_MASTER_KEY);
  if (checkMasterKey(db, key) === 'mismatch') throw new Error('HUB_MASTER_KEY does not match this database');
  const df = deps.acl ? null : new Dragonfly(dragonflyUrlFromEnv(env), silentLogger);
  const projects = new ProjectService({ db, masterKey: key, log: silentLogger, acl: deps.acl ?? df! });
  const printCreated = (r: Awaited<ReturnType<ProjectService['create']>>) => {
    out(`project ${r.project.slug} created.`);
    out(`Project token (the payments service's INDEXER_ADMIN_TOKEN, shown once):\n${r.credentials.token}`);
    out(`Dragonfly password (user ${r.project.slug}, shown once):\n${r.credentials.dragonflyPassword}`);
  };
  try {
    if (cmd === 'list') {
      const list = projects.list();
      if (!list.length) out('no projects');
      for (const p of list) {
        const chains = projects.detail(p.slug).chainsDetail.filter((c) => c.tenantId !== null);
        out(
          `${p.slug.padEnd(16)} ${p.enabled ? 'enabled ' : 'disabled'} ${p.name}  ` +
            (chains.map((c) => `${c.chain}:${c.tenantId}${c.enabled ? '' : '(off)'}`).join(' ') || 'no chains'),
        );
      }
      return 0;
    }
    if (cmd === 'add' && slug) {
      const r = await projects.create(slug, one(flags, 'name'), 'cli');
      act('project.create', slug, { name: r.project.name });
      printCreated(r);
      return 0;
    }
    if (cmd === 'import' && slug) {
      const chains = (flags.get('chain') ?? []).map((v) => {
        const m = /^([a-z]+):(\d{1,2})$/.exec(v);
        if (!m) throw new Error(`--chain ${v}: expected <chain>:<tenant id>, e.g. tron:2`);
        return { chain: m[1]!, tenantId: Number(m[2]) };
      });
      if (!chains.length) throw new Error('give at least one --chain <chain>:<tenant id>');
      const urlVar = one(flags, 'db-url-env');
      let url: string | null = null;
      if (urlVar) {
        url = env[urlVar]?.trim() || null;
        if (!url) throw new Error(`env ${urlVar} is empty or unset`);
      }
      if (!projects.exists(slug)) {
        const r = await projects.create(slug, one(flags, 'name'), 'cli');
        act('project.create', slug, { name: r.project.name });
        printCreated(r);
      }
      const rows = projects.importChains(slug, chains, url);
      act('project.import', slug, { chains: rows.map((r) => `${r.chain}:${r.tenantId}`), databaseUrl: !!url });
      for (const r of rows) out(`${slug} ${r.chain}: tenant ${r.tenantId}, ${r.enabled ? 'enabled' : 'disabled (no database URL)'}`);
      out('the indexers pick this up on their next restart (Apply in the panel)');
      return 0;
    }
    out(USAGE);
    return 1;
  } finally {
    df?.close();
  }
}

async function dragonflyCmd(db: DB, argv: string[], out: (s: string) => void, deps: CliDeps): Promise<number> {
  const env = deps.env ?? process.env;
  const { pos, flags } = parseArgs(argv);
  if (pos[0] !== 'import') {
    out(USAGE);
    return 1;
  }
  const fromEnv = one(flags, 'from-env');
  const from = one(flags, 'from') ?? (fromEnv ? env[fromEnv]?.trim() : undefined);
  if (!from) throw new Error('give --from <redis-url> or --from-env VAR');
  const to = dragonflyUrlFromEnv(env);
  const match = flags.get('match') ?? [];
  const dryRun = flags.has('dry-run');
  const replace = flags.has('replace');
  const rename = (flags.get('rename') ?? []).map(parseRename);
  const r = await (deps.importKeys ?? importKeys)(from, to, { match, dryRun, replace, rename, log: out });
  audit(db, { actor: 'cli', ip: null, action: 'dragonfly.import', target: null, detail: { match, rename, dryRun, replace, scanned: r.scanned, copied: r.copied.length, skipped: r.skipped.length, failed: r.failed.length } });
  out(`${dryRun ? 'dry run: ' : ''}${r.scanned} key(s) scanned, ${r.copied.length} ${dryRun ? 'would be copied' : 'copied'}, ${r.skipped.length} skipped (exist in the target), ${r.failed.length} failed`);
  for (const k of r.skipped.slice(0, 50)) out(`skipped ${k}`);
  if (r.skipped.length > 50) out(`… and ${r.skipped.length - 50} more skipped`);
  for (const f of r.failed.slice(0, 50)) out(`failed ${f.key}: ${f.error}`);
  return r.failed.length ? 1 : 0;
}

export async function run(argv: string[], out: (s: string) => void = console.log, deps: CliDeps = {}): Promise<number> {
  const [group, cmd, login] = argv;
  if (!group || group === '-h' || group === '--help' || group === 'help') {
    out(USAGE);
    return group ? 0 : 1;
  }
  const db = openDb(dbPathFromEnv(deps.env ?? process.env));
  if (group === 'project' || group === 'dragonfly') {
    try {
      return await (group === 'project' ? projectCmd : dragonflyCmd)(db, argv.slice(1), out, deps);
    } catch (e) {
      out(`error: ${(e as Error).message}`);
      return 1;
    } finally {
      db.close();
    }
  }
  const users = new Users(db);
  const act = (action: string, target: string, detail?: unknown) => audit(db, { actor: 'cli', ip: null, action, target, detail });
  try {
    if (group === 'user' && cmd === 'list') {
      const list = users.list();
      if (!list.length) out('no users');
      for (const u of list)
        out(`${u.login.padEnd(24)} ${u.disabled ? 'disabled' : 'active  '} created ${u.createdAt ?? '-'}  last login ${u.lastLoginAt ?? '-'}  sessions ${u.sessions}`);
      return 0;
    }
    if (!login) {
      out(USAGE);
      return 1;
    }
    if (group === 'user') {
      switch (cmd) {
        case 'add': {
          const pw = await users.add(login);
          act('user.add', login);
          out(`user ${login} created. Password (shown once):\n${pw}`);
          return 0;
        }
        case 'reset': {
          const pw = await users.reset(login);
          act('user.reset', login);
          out(`new password for ${login} (shown once):\n${pw}`);
          return 0;
        }
        case 'disable':
          users.setDisabled(login, true);
          act('user.disable', login);
          out(`user ${login} disabled`);
          return 0;
        case 'enable':
          users.setDisabled(login, false);
          act('user.enable', login);
          out(`user ${login} enabled`);
          return 0;
        case 'delete':
          users.delete(login);
          act('user.delete', login);
          out(`user ${login} deleted`);
          return 0;
      }
    }
    if (group === 'sessions' && cmd === 'revoke') {
      const n = users.revokeSessions(login);
      act('user.revoke', login, { sessions: n });
      out(`${n} session(s) of ${login} revoked`);
      return 0;
    }
    out(USAGE);
    return 1;
  } catch (e) {
    out(`error: ${(e as Error).message}`);
    return 1;
  } finally {
    db.close();
  }
}

if (import.meta.main) {
  run(process.argv.slice(2)).then((code) => process.exit(code));
}
