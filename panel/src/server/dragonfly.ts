// The shared Dragonfly as `default`: one ACL user per project (docs/PLAN.md, "One Dragonfly"),
// reconcile on start, and the key copy behind `hub dragonfly import`.
//
// The ACL rule is pinned by test/dragonfly.int.test.ts against a real Dragonfly (v1.34.2). It differs
// from a Redis-style rule on purpose:
// - Dragonfly rejects `reset`, so the rule is `on|off resetpass >pw resetkeys ~… resetchannels -@all …`;
// - XGROUP is not in Dragonfly's @stream category: it is granted by name;
// - @connection includes ACL/COMMAND/SELECT in Dragonfly: PING/HELLO/AUTH/QUIT are granted by name;
// - CLIENT is NOT granted: Dragonfly cannot grant a subcommand, and the whole command lets a project
//   CLIENT KILL any connection (the indexers') and CLIENT PAUSE the server. Client libraries
//   (ioredis, node-redis, go-redis) ignore the NOPERM their CLIENT SETINFO/SETNAME gets;
// - XINFO/XCLAIM are NOT granted: Dragonfly does not check key patterns on XINFO STREAM (it would
//   show another project's entries). XAUTOCLAIM (in @stream) covers claiming.
// Dragonfly closes a user's connections whenever its rule is SET again (even unchanged), not on a
// plain `on`/`off`. So: rotating a password or switching a project off closes its consumers (on
// purpose); switching on and the reconcile on every panel start leave a pinned user's
// connections alone.

import { Redis } from 'ioredis';
import type { Logger } from './log.ts';

export const PROJECT_ACL_COMMANDS = ['-@all', '+@stream', '+xgroup', '+ping', '+hello', '+auth', '+info', '+quit'];

/** The key pattern a project user may touch: every chain's deposit stream of that project. */
export function projectKeyPattern(slug: string): string {
  return `*:deposits:${slug}`;
}

/** ACL SETUSER arguments (after "ACL"). Without a password the existing ones are kept. */
export function aclSetUserArgs(slug: string, enabled: boolean, password: string | null): string[] {
  return [
    'SETUSER',
    slug,
    enabled ? 'on' : 'off',
    ...(password !== null ? ['resetpass', `>${password}`] : []),
    'resetkeys',
    `~${projectKeyPattern(slug)}`,
    'resetchannels',
    ...PROJECT_ACL_COMMANDS,
  ];
}

/** What the projects need from Dragonfly (a fake implements it in tests). Every change is ACL SAVEd. */
export interface AclAdmin {
  /** Create or update the user with a new password (the old ones stop working). */
  setUser(slug: string, password: string, enabled: boolean): Promise<void>;
  /**
   * Switch the user on/off, passwords kept. Off (or a drifted/missing rule) re-pins the whole rule,
   * which closes the user's connections; nothing changes when the user is already as wanted. A
   * missing user is created without a password.
   */
  setEnabled(slug: string, enabled: boolean): Promise<void>;
  /** Drop the user (its connections are closed). */
  deleteUser(slug: string): Promise<void>;
  /** ACL USERS */
  users(): Promise<string[]>;
}

/** Remove a secret from an error text before it is shown or logged. */
export function scrub(msg: string, ...secrets: (string | null | undefined)[]): string {
  let out = msg;
  for (const s of secrets) if (s && s.length >= 4) out = out.split(s).join('••••');
  return out.replace(/(rediss?:\/\/[^:@/\s]*:)[^@\s]*@/g, '$1••••@');
}

export class DragonflyError extends Error {}

export type RedisOpts = { connectTimeoutMs?: number; commandTimeoutMs?: number };

/** An ioredis client that never queues forever and never crashes the process on 'error'. */
export function redisClient(url: string, log: Logger | null, name: string, opts: RedisOpts = {}): Redis {
  let lastLog = 0;
  const r = new Redis(url, {
    lazyConnect: true,
    connectTimeout: opts.connectTimeoutMs ?? 5000,
    ...(opts.commandTimeoutMs ? { commandTimeout: opts.commandTimeoutMs } : {}),
    maxRetriesPerRequest: 1,
    enableReadyCheck: true,
    retryStrategy: (n) => Math.min(500 * n, 5000),
  });
  r.on('error', (e: Error) => {
    if (!log || Date.now() - lastLog < 60_000) return;
    lastLog = Date.now();
    log.warn(`${name}: ${scrub(e.message, url)}`);
  });
  return r;
}

export class Dragonfly implements AclAdmin {
  private readonly url: string;
  private readonly log: Logger;
  private client: Redis | null = null;

  constructor(url: string, log: Logger) {
    this.url = url;
    this.log = log;
  }

  private async conn(): Promise<Redis> {
    if (!this.client) {
      this.client = redisClient(this.url, this.log, 'dragonfly admin', { commandTimeoutMs: 10_000 });
    }
    if (this.client.status === 'wait' || this.client.status === 'end') await this.client.connect().catch(() => {});
    return this.client;
  }

  private async acl(args: string[], secret: string | null = null): Promise<unknown> {
    const c = await this.conn();
    try {
      return await c.call('ACL', ...args);
    } catch (e) {
      throw new DragonflyError(`ACL ${args[0]}: ${scrub((e as Error).message, secret, this.url)}`);
    }
  }

  private async save(): Promise<void> {
    await this.acl(['SAVE']);
  }

  async setUser(slug: string, password: string, enabled: boolean): Promise<void> {
    await this.acl(aclSetUserArgs(slug, enabled, password), password);
    await this.save();
  }

  /** ACL GETUSER → on/off, the command rule and the key patterns; null when the user does not exist. */
  async getUser(slug: string): Promise<{ on: boolean; commands: string; keys: string } | null> {
    const r = await this.acl(['GETUSER', slug]);
    if (!Array.isArray(r)) return null;
    const m = new Map<string, unknown>();
    for (let i = 0; i + 1 < r.length; i += 2) m.set(String(r[i]), r[i + 1]);
    const flags = (m.get('flags') as unknown[] | undefined)?.map(String) ?? [];
    return { on: flags.includes('on'), commands: String(m.get('commands') ?? ''), keys: String(m.get('keys') ?? '') };
  }

  async setEnabled(slug: string, enabled: boolean): Promise<void> {
    const cur = await this.getUser(slug);
    const pinned = !!cur && cur.commands === PROJECT_ACL_COMMANDS.join(' ') && cur.keys === `~${projectKeyPattern(slug)}`;
    if (pinned && cur.on === enabled) return;
    await this.acl(pinned && enabled ? ['SETUSER', slug, 'on'] : aclSetUserArgs(slug, enabled, null));
    await this.save();
  }

  async deleteUser(slug: string): Promise<void> {
    if (slug === 'default') throw new DragonflyError('the default user is never touched');
    await this.acl(['DELUSER', slug]);
    await this.save();
  }

  async users(): Promise<string[]> {
    const r = await this.acl(['USERS']);
    return Array.isArray(r) ? r.map(String) : [];
  }

  close(): void {
    this.client?.disconnect();
    this.client = null;
  }
}

export type ReconcileResult = { updated: string[]; missing: string[]; deleted: string[] };

/**
 * Projects → ACL users: every project's rule is re-pinned and switched on/off, users of deleted
 * projects (tombstones) are dropped. `default` and users the panel never made are left alone.
 * A project whose user is missing gets one without a password (rotate it to connect again).
 */
export async function reconcileAcl(acl: AclAdmin, projects: { slug: string; enabled: boolean }[], tombstones: string[]): Promise<ReconcileResult> {
  const existing = new Set(await acl.users());
  const res: ReconcileResult = { updated: [], missing: [], deleted: [] };
  for (const p of projects) {
    if (p.slug === 'default') continue;
    if (!existing.has(p.slug)) res.missing.push(p.slug);
    await acl.setEnabled(p.slug, p.enabled);
    res.updated.push(p.slug);
  }
  const live = new Set(projects.map((p) => p.slug));
  for (const t of tombstones) {
    if (t === 'default' || live.has(t)) continue;
    if (existing.has(t)) await acl.deleteUser(t);
    res.deleted.push(t);
  }
  return res;
}

// ── hub dragonfly import ──
export type ImportResult = { scanned: number; copied: string[]; skipped: string[]; failed: { key: string; error: string }[] };

/** `<from>=<to>` → a key prefix mapping; both sides non-empty, no whitespace. */
export function parseRename(v: string): { from: string; to: string } {
  const i = v.indexOf('=');
  const from = i > 0 ? v.slice(0, i) : '';
  const to = i > 0 ? v.slice(i + 1) : '';
  if (!from || !to || /\s/.test(v)) throw new Error(`--rename ${v}: expected <from-prefix>=<to-prefix>, e.g. 'solana:seen:=solana:seen:zenith:'`);
  return { from, to };
}

/** The target name of `key`: the first rename whose prefix it starts with, else itself. */
export function renamedKey(key: string, renames: { from: string; to: string }[]): string {
  const r = renames.find((x) => key.startsWith(x.from));
  return r ? r.to + key.slice(r.from.length) : key;
}

/**
 * Copy keys from `fromUrl` to `toUrl` with SCAN + DUMP + RESTORE. Existing keys in the target are
 * skipped and reported unless `replace`. TTLs are kept. `dryRun` only reports. `rename` restores a key
 * that starts with `from` under `to` + the rest of its name (the reports show `old → new`).
 */
export async function importKeys(
  fromUrl: string,
  toUrl: string,
  opts: { match: string[]; dryRun: boolean; replace: boolean; rename?: { from: string; to: string }[]; log?: (s: string) => void },
): Promise<ImportResult> {
  const src = redisClient(fromUrl, null, 'source', { commandTimeoutMs: 60_000 });
  const dst = redisClient(toUrl, null, 'target', { commandTimeoutMs: 60_000 });
  const res: ImportResult = { scanned: 0, copied: [], skipped: [], failed: [] };
  try {
    await src.connect();
    await dst.connect();
    const seen = new Set<string>();
    for (const pattern of opts.match.length ? opts.match : ['*']) {
      let cursor = '0';
      do {
        const [next, keys] = (await src.call('SCAN', cursor, 'MATCH', pattern, 'COUNT', '500')) as [string, string[]];
        cursor = next;
        for (const key of keys) {
          if (seen.has(key)) continue;
          seen.add(key);
          res.scanned++;
          const target = renamedKey(key, opts.rename ?? []);
          const shown = target === key ? key : `${key} → ${target}`;
          try {
            const exists = Number(await dst.exists(target)) > 0;
            if (exists && !opts.replace) {
              res.skipped.push(shown);
              continue;
            }
            if (opts.dryRun) {
              res.copied.push(shown);
              continue;
            }
            const ttl = Number(await src.pttl(key));
            if (ttl === -2) continue; // gone meanwhile
            const dump = await src.dumpBuffer(key);
            if (!dump) continue;
            await dst.call('RESTORE', target, String(ttl > 0 ? ttl : 0), dump, ...(opts.replace ? ['REPLACE'] : []));
            res.copied.push(shown);
          } catch (e) {
            res.failed.push({ key: shown, error: scrub((e as Error).message, fromUrl, toUrl) });
          }
          if (opts.log && res.scanned % 1000 === 0) opts.log(`… ${res.scanned} keys scanned`);
        }
      } while (cursor !== '0');
    }
  } catch (e) {
    throw new DragonflyError(scrub((e as Error).message, fromUrl, toUrl));
  } finally {
    src.disconnect();
    dst.disconnect();
  }
  return res;
}
