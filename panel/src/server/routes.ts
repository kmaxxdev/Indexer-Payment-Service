// Edge routes and tokens: storage, validation, first-boot seeding, and applying to Caddy.

import { isIP } from 'node:net';
import { cidrSet, normIp, validCidr } from './net.ts';
import { randomBytes } from 'node:crypto';
import { CHAINS, upstreamChoices } from './components.ts';
import type { Config } from './config.ts';
import { decrypt, encrypt, randomToken } from './crypto.ts';
import { audit, kvGet, kvSet, now, type DB } from './db.ts';
import { buildCaddyConfig, configHash, pushCaddyConfig, type EdgeRoute } from './edge.ts';
import { HttpError } from './errors.ts';
import type { Logger } from './log.ts';
import type { ApplyResult, Route, RouteInput, Token } from '../shared/types.ts';

const HOST_RE = /^(?=.{1,253}$)(\*\.)?([a-z0-9]([a-z0-9-]{0,61}[a-z0-9])?\.)*[a-z0-9]([a-z0-9-]{0,61}[a-z0-9])?$/;
const PATH_RE = /^\/[A-Za-z0-9._~\-/%:@]*$/;
const HEADER_RE = /^[A-Za-z0-9-]{1,64}$/;
const TOKEN_VALUE_RE = /^[A-Za-z0-9._~+/=-]{16,512}$/;
const NAME_RE = /^[a-z0-9][a-z0-9._-]{0,63}$/;

/** Custom upstreams that would loop through the stack's control plane or reach host-local services. */
const DENIED_UPSTREAM_HOSTS = new Set(['panel', 'edge', 'localhost', 'localhost.localdomain', 'ip6-localhost', 'ip6-loopback']);
const deniedUpstreamIp = cidrSet(['127.0.0.0/8', '::1/128', '169.254.0.0/16', 'fe80::/10', '0.0.0.0/32', '::/128']);

/** null = allowed; else why not. */
export function deniedUpstream(u: string): string | null {
  const m = /^https?:\/\/([^/?#@\s]+)\/?$/.exec(u.trim());
  if (!m) return null; // service:port choices
  const hp = m[1]!;
  const host = (/^\[/.test(hp) ? hp.slice(1, hp.indexOf(']')) : hp.replace(/:\d+$/, '')).toLowerCase().replace(/\.$/, '');
  if (DENIED_UPSTREAM_HOSTS.has(host) || host.endsWith('.localhost')) return `${host} is not an allowed upstream`;
  if (isIP(normIp(host)) && deniedUpstreamIp(host)) return `${host} is not an allowed upstream (loopback / link-local / unspecified)`;
  if (/^0+(\.0+){0,3}$/.test(host)) return `${host} is not an allowed upstream`;
  return null;
}

export function validUpstream(u: string): boolean {
  if (upstreamChoices().includes(u)) return true;
  const m = /^(https?):\/\/([^/?#@\s]+)\/?$/.exec(u);
  if (!m) return false;
  const hp = m[2]!;
  const hm = /^(\[[0-9a-fA-F:]+\]|[A-Za-z0-9.-]+)(?::(\d{1,5}))?$/.exec(hp);
  return !!hm && (hm[2] === undefined || (Number(hm[2]) > 0 && Number(hm[2]) < 65536));
}

type RouteRow = {
  id: string;
  host: string;
  path_prefix: string;
  strip_prefix: number;
  upstream: string;
  auth: string;
  auth_header: string;
  token_ids: string;
  allow_ips: string;
  enabled: number;
  note: string;
  updated_at: string;
};

function rowToRoute(r: RouteRow): Route {
  return {
    id: r.id,
    host: r.host,
    path_prefix: r.path_prefix,
    strip_prefix: r.strip_prefix === 1,
    upstream: r.upstream,
    auth: r.auth === 'token' ? 'token' : 'none',
    auth_header: r.auth_header,
    token_ids: JSON.parse(r.token_ids) as string[],
    allow_ips: JSON.parse(r.allow_ips) as string[],
    enabled: r.enabled === 1,
    note: r.note,
    updated_at: r.updated_at,
  };
}

export class EdgeService {
  private readonly db: DB;
  private readonly cfg: Config;
  private readonly log: Logger;
  /** Replaced in tests. */
  push: (cfg: unknown) => Promise<void>;

  constructor(db: DB, cfg: Config, log: Logger) {
    this.db = db;
    this.cfg = cfg;
    this.log = log;
    this.push = (c) => pushCaddyConfig(cfg.edgeAdminSocket, c);
  }

  // ── tokens ──
  envTokenId(envKey: string): string {
    return `env:${envKey}`;
  }

  tokens(): Token[] {
    const used = new Map<string, string[]>();
    for (const r of this.routes()) for (const t of r.token_ids) used.set(t, [...(used.get(t) ?? []), r.id]);
    const env: Token[] = this.cfg.envTokens.map((t) => ({
      id: this.envTokenId(t.envKey),
      name: t.name,
      source: 'env',
      createdAt: null,
      last4: t.value.slice(-4),
      usedBy: used.get(this.envTokenId(t.envKey)) ?? [],
    }));
    const rows = this.db.prepare('SELECT id, name, last4, created_at FROM tokens ORDER BY name').all() as { id: string; name: string; last4: string | null; created_at: string }[];
    return [...env, ...rows.map((r) => ({ id: r.id, name: r.name, source: 'panel' as const, createdAt: r.created_at, last4: r.last4, usedBy: used.get(r.id) ?? [] }))];
  }

  tokenValues(): Map<string, string> {
    const m = new Map<string, string>();
    for (const t of this.cfg.envTokens) m.set(this.envTokenId(t.envKey), t.value);
    const rows = this.db.prepare('SELECT id, value_enc FROM tokens').all() as { id: string; value_enc: string }[];
    for (const r of rows) {
      try {
        m.set(r.id, decrypt(this.cfg.masterKey, r.value_enc));
      } catch {
        this.log.error(`token ${r.id} cannot be decrypted (HUB_MASTER_KEY changed?); routes using it answer 401`);
      }
    }
    return m;
  }

  createToken(name: unknown, value: unknown, actor: string): { token: Token; value: string } {
    if (typeof name !== 'string' || !NAME_RE.test(name.trim().toLowerCase()))
      throw new HttpError(400, 'bad_name', 'name: 1-64 characters a-z 0-9 . _ - (starting with a letter or digit)');
    const n = name.trim().toLowerCase();
    if (this.tokens().some((t) => t.name === n)) throw new HttpError(409, 'exists', `a token named ${n} exists`);
    let v: string;
    if (value === undefined || value === null || value === '') v = randomToken(32);
    else if (typeof value !== 'string' || !TOKEN_VALUE_RE.test(value.trim()))
      throw new HttpError(400, 'bad_value', 'value: 16-512 characters A-Z a-z 0-9 . _ ~ + / = -');
    else v = value.trim();
    const id = `tok_${randomBytes(6).toString('hex')}`;
    this.db.prepare('INSERT INTO tokens (id, name, value_enc, last4, created_at, created_by) VALUES (?, ?, ?, ?, ?, ?)').run(
      id,
      n,
      encrypt(this.cfg.masterKey, v),
      v.slice(-4),
      now(),
      actor,
    );
    const token = this.tokens().find((t) => t.id === id)!;
    return { token, value: v };
  }

  deleteToken(id: string): void {
    if (id.startsWith('env:')) throw new HttpError(403, 'read_only', 'env tokens are managed in the compose env');
    const t = this.tokens().find((x) => x.id === id);
    if (!t) throw new HttpError(404, 'not_found', 'no such token');
    if (t.usedBy.length) throw new HttpError(409, 'in_use', `used by route(s) ${t.usedBy.join(', ')}`);
    this.db.prepare('DELETE FROM tokens WHERE id = ?').run(id);
  }

  // ── routes ──
  routes(): Route[] {
    return (this.db.prepare('SELECT * FROM routes ORDER BY host, path_prefix').all() as RouteRow[]).map(rowToRoute);
  }

  route(id: string): Route {
    const r = this.db.prepare('SELECT * FROM routes WHERE id = ?').get(id) as RouteRow | undefined;
    if (!r) throw new HttpError(404, 'not_found', 'no such route');
    return rowToRoute(r);
  }

  validate(input: unknown): RouteInput {
    if (!input || typeof input !== 'object') throw new HttpError(400, 'bad_request', 'route object expected');
    const o = input as Record<string, unknown>;
    const str = (k: string, d = '') => {
      const v = o[k];
      if (v === undefined || v === null) return d;
      if (typeof v !== 'string') throw new HttpError(400, 'bad_route', `${k} must be a string`);
      return v.trim();
    };
    const list = (k: string): string[] => {
      const v = o[k];
      if (v === undefined || v === null) return [];
      if (typeof v === 'string') return v.split(/[\s,]+/).filter(Boolean);
      if (!Array.isArray(v) || v.some((x) => typeof x !== 'string')) throw new HttpError(400, 'bad_route', `${k} must be a list of strings`);
      return (v as string[]).map((x) => x.trim()).filter(Boolean);
    };
    const host = str('host').toLowerCase();
    if (host && !HOST_RE.test(host)) throw new HttpError(400, 'bad_route', `host ${JSON.stringify(host)} is not a hostname`);
    const path_prefix = str('path_prefix', '/') || '/';
    if (!PATH_RE.test(path_prefix) || path_prefix.includes('//') || path_prefix.length > 200)
      throw new HttpError(400, 'bad_route', 'path_prefix must start with / and contain no spaces or wildcards');
    const upstream = str('upstream');
    if (!validUpstream(upstream)) throw new HttpError(400, 'bad_route', `upstream must be one of ${upstreamChoices().join(', ')} or http(s)://host:port`);
    const denied = deniedUpstream(upstream);
    if (denied) throw new HttpError(400, 'upstream_not_allowed', denied);
    const auth = str('auth', 'none');
    if (auth !== 'none' && auth !== 'token') throw new HttpError(400, 'bad_route', 'auth must be none or token');
    const auth_header = str('auth_header', 'X-Hub-Token') || 'X-Hub-Token';
    if (!HEADER_RE.test(auth_header)) throw new HttpError(400, 'bad_route', 'auth_header must be a header name');
    const token_ids = [...new Set(list('token_ids'))];
    const known = new Set(this.tokens().map((t) => t.id));
    for (const t of token_ids) if (!known.has(t)) throw new HttpError(400, 'bad_route', `unknown token ${t}`);
    if (auth === 'token' && token_ids.length === 0) throw new HttpError(400, 'bad_route', 'auth token needs at least one token');
    const allow_ips = [...new Set(list('allow_ips'))];
    for (const c of allow_ips) if (!validCidr(c)) throw new HttpError(400, 'bad_route', `allow_ips: ${JSON.stringify(c)} is not an IP or CIDR`);
    const enabled = o.enabled === undefined ? true : o.enabled === true || o.enabled === 1;
    const strip_prefix = o.strip_prefix === true || o.strip_prefix === 1;
    const note = str('note').slice(0, 500);
    return { host, path_prefix, strip_prefix, upstream, auth, auth_header, token_ids: auth === 'token' ? token_ids : [], allow_ips, enabled, note };
  }

  private checkUnique(r: RouteInput, exceptId: string | null): void {
    const clash = this.routes().find(
      (x) => x.id !== exceptId && x.host.toLowerCase() === r.host.toLowerCase() && x.path_prefix.toLowerCase() === r.path_prefix.toLowerCase(),
    );
    if (clash) throw new HttpError(409, 'exists', `route ${clash.id} already serves ${r.host || '*'}${r.path_prefix}`);
  }

  createRoute(input: unknown): Route {
    const r = this.validate(input);
    this.checkUnique(r, null);
    const id = `r_${randomBytes(6).toString('hex')}`;
    const t = now();
    this.db
      .prepare(
        `INSERT INTO routes (id, host, path_prefix, strip_prefix, upstream, auth, auth_header, token_ids, allow_ips, enabled, note, created_at, updated_at)
         VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?)`,
      )
      .run(id, r.host, r.path_prefix, r.strip_prefix ? 1 : 0, r.upstream, r.auth, r.auth_header, JSON.stringify(r.token_ids), JSON.stringify(r.allow_ips), r.enabled ? 1 : 0, r.note, t, t);
    return this.route(id);
  }

  updateRoute(id: string, input: unknown): Route {
    this.route(id);
    const r = this.validate(input);
    this.checkUnique(r, id);
    this.db
      .prepare(
        `UPDATE routes SET host = ?, path_prefix = ?, strip_prefix = ?, upstream = ?, auth = ?, auth_header = ?, token_ids = ?, allow_ips = ?,
           enabled = ?, note = ?, updated_at = ? WHERE id = ?`,
      )
      .run(r.host, r.path_prefix, r.strip_prefix ? 1 : 0, r.upstream, r.auth, r.auth_header, JSON.stringify(r.token_ids), JSON.stringify(r.allow_ips), r.enabled ? 1 : 0, r.note, now(), id);
    return this.route(id);
  }

  deleteRoute(id: string): void {
    this.route(id);
    this.db.prepare('DELETE FROM routes WHERE id = ?').run(id);
  }

  /** Default routes on first boot (empty table, env set): docs/PLAN.md "Edge (Caddy) contract". */
  seedDefaults(): number {
    const n = (this.db.prepare('SELECT COUNT(*) AS n FROM routes').get() as { n: number }).n;
    const seeded = kvGet<boolean>(this.db, 'routes:seeded');
    if (n > 0 || seeded) return 0;
    const made: Route[] = [];
    if (this.cfg.nodeHost) {
      const nodeTok = this.cfg.envTokens.find((t) => t.envKey === 'NODE_TOKEN');
      const auth = nodeTok ? { auth: 'token', auth_header: 'X-Node-Token', token_ids: [this.envTokenId('NODE_TOKEN')] } : { auth: 'none' };
      if (!nodeTok) this.log.warn('HUB_NODE_HOST is set but NODE_TOKEN is not: the node routes are seeded DISABLED (no auth)');
      for (const [prefix, up] of [
        ['/wallet/', 'tron-node:8090'],
        ['/walletsolidity/', 'tron-node:8091'],
      ] as const) {
        made.push(this.createRoute({ host: this.cfg.nodeHost, path_prefix: prefix, upstream: up, ...auth, enabled: !!nodeTok, note: 'seeded from HUB_NODE_HOST' }));
      }
    }
    if (this.cfg.hooksHost) {
      for (const [prefix, up] of [
        ['/sol/', 'sol-indexer:21041'],
        ['/ton/', 'ton-indexer:21042'],
      ] as const) {
        made.push(this.createRoute({ host: this.cfg.hooksHost, path_prefix: prefix, upstream: up, auth: 'none', note: 'seeded from HUB_HOOKS_HOST' }));
      }
    }
    if (made.length) {
      kvSet(this.db, 'routes:seeded', true);
      audit(this.db, { actor: 'system', ip: null, action: 'routes.seed', detail: { routes: made.map((r) => `${r.host}${r.path_prefix}`) } });
    }
    return made.length;
  }

  // ── system routes (generated, never stored) ──
  /** Tokens the /node/tron/* system routes accept: env NODE_TOKEN and panel tokens named node-*. */
  nodeTokenIds(): string[] {
    return this.tokens()
      .filter((t) => (t.source === 'env' && t.id === this.envTokenId('NODE_TOKEN')) || (t.source === 'panel' && t.name.startsWith('node-')))
      .map((t) => t.id);
  }

  /** docs/PLAN.md "Edge v2": /v1/<chain>/watch*, /hooks/{solana,ton}/*, /node/tron/{walletsolidity,wallet}/* (any host, both servers). */
  systemEdgeRoutes(): EdgeRoute[] {
    const base = { host: '', strip_prefix: true, auth: 'none' as const, auth_header: 'X-Hub-Token', token_ids: [] as string[], allow_ips: [] as string[], enabled: true };
    const nodeAuth = { auth: 'token' as const, auth_header: 'X-Node-Token', token_ids: this.nodeTokenIds() };
    return [
      ...CHAINS.map((c) => ({ ...base, id: `sys:v1-${c.chain}`, path_prefix: `/v1/${c.chain}/watch`, strip_path: `/v1/${c.chain}`, upstream: `${c.component}:${c.port}` })),
      { ...base, id: 'sys:hooks-solana', path_prefix: '/hooks/solana/', strip_path: '/hooks/solana', replace_with: '/sol', upstream: 'sol-indexer:21041' },
      { ...base, id: 'sys:hooks-ton', path_prefix: '/hooks/ton/', strip_path: '/hooks/ton', replace_with: '/ton', upstream: 'ton-indexer:21042' },
      { ...base, ...nodeAuth, id: 'sys:node-tron-walletsolidity', path_prefix: '/node/tron/walletsolidity/', strip_path: '/node/tron', upstream: 'tron-node:8091' },
      { ...base, ...nodeAuth, id: 'sys:node-tron-wallet', path_prefix: '/node/tron/wallet/', strip_path: '/node/tron', upstream: 'tron-node:8090' },
    ];
  }

  /** The panel's path on the public server: /<mask>/ with a mask, else /. */
  panelPath(): string {
    return this.cfg.panelMask ? `/${this.cfg.panelMask}/` : '/';
  }

  /** The system routes as read-only Route rows for the UI (`strip_prefix` strips what `note` says). */
  systemRoutes(): Route[] {
    const node = 'X-Node-Token: NODE_TOKEN env + panel tokens named node-* (strips /node/tron)';
    const notes: Record<string, string> = {
      'sys:hooks-solana': 'Helius webhooks: /hooks/solana/helius[/n] → /sol/helius[/n] (the indexer checks its secret)',
      'sys:hooks-ton': 'TonAPI webhooks: /hooks/ton/tonapi/<secret> → /ton/tonapi/<secret>',
      'sys:node-tron-walletsolidity': node,
      'sys:node-tron-wallet': node,
    };
    const rows: Route[] = this.systemEdgeRoutes().map((r) => ({
      id: r.id,
      host: r.host,
      path_prefix: r.path_prefix,
      strip_prefix: r.strip_prefix,
      upstream: r.upstream,
      auth: r.auth,
      auth_header: r.auth_header,
      token_ids: r.token_ids,
      allow_ips: r.allow_ips,
      enabled: r.enabled,
      note: notes[r.id] ?? `project or admin token checked by the indexer (strips ${r.strip_path})`,
      updated_at: '',
    }));
    const mask = this.cfg.panelMask;
    rows.push({
      id: 'sys:panel',
      host: '',
      path_prefix: this.panelPath(),
      strip_prefix: !!mask,
      upstream: this.cfg.panelUpstream,
      auth: 'none',
      auth_header: 'X-Hub-Token',
      token_ids: [],
      allow_ips: [],
      enabled: true,
      note: mask
        ? `public server only: the panel UI and /api (strips /${mask}; /${mask} → 308). Anything that matches no route answers ${this.cfg.maskDecoy === 404 ? '404 "404 page not found"' : '503 "no available server"'}, like an empty proxy`
        : 'public server only, last: the panel UI and /api',
      updated_at: '',
    });
    return rows;
  }

  // ── apply ──
  buildConfig(): Record<string, unknown> {
    const routes: EdgeRoute[] = this.routes();
    return buildCaddyConfig(routes, this.tokenValues(), {
      adminListen: this.cfg.edgeAdminListen,
      trustedProxies: this.cfg.trustedProxies,
      system: this.systemEdgeRoutes(),
      panelUpstream: this.cfg.panelUpstream,
      panelMask: this.cfg.panelMask,
      decoy: this.cfg.maskDecoy,
    });
  }

  /** Host-less routes that take requests away from a host route (longer prefix wins in Caddy). */
  warnings(): string[] {
    const on = this.routes().filter((r) => r.enabled);
    const out: string[] = [];
    for (const free of on.filter((r) => !r.host)) {
      const fp = free.path_prefix.toLowerCase();
      for (const hr of on.filter((r) => r.host)) {
        const hp = hr.path_prefix.toLowerCase();
        if (fp.length > hp.length && (hp === '/' || fp.startsWith(hp)))
          out.push(`route ${free.id} (any host, ${free.path_prefix}) takes ${hr.host}${free.path_prefix}… away from route ${hr.id} (${hr.host}${hr.path_prefix})`);
      }
    }
    // host-bound user routes come before the system routes, host-less ones after them
    const sys = this.systemEdgeRoutes();
    for (const r of on) {
      const rp = r.path_prefix.toLowerCase();
      if (r.host) {
        if (rp === '/') out.push(`route ${r.id} (${r.host}/) takes every system route (/v1/…, /hooks/…, /node/…) away on ${r.host}`);
        else
          for (const s of sys)
            if (s.path_prefix.startsWith(rp) || rp.startsWith(s.path_prefix))
              out.push(`route ${r.id} (${r.host}${r.path_prefix}) takes ${r.host}${s.path_prefix}… away from the system route ${s.id}`);
        const pp = this.panelPath().toLowerCase();
        if (this.cfg.publicHost && r.host === this.cfg.publicHost && pp.startsWith(rp)) out.push(`route ${r.id} (${r.host}${r.path_prefix}) hides the panel on ${r.host}`);
      } else if (rp === '/') {
        // with a mask the panel goes before the host-less routes; the "no route" answer is what goes away
        out.push(
          this.cfg.panelMask
            ? `route ${r.id} (any host, /) answers every unmatched path on the public server instead of the decoy`
            : `route ${r.id} (any host, /) hides the panel on the public server`,
        );
      }
    }
    return out;
  }

  lastApply(): (ApplyResult & { hash: string | null; dirty: boolean }) | null {
    const v = kvGet<ApplyResult & { hash: string | null }>(this.db, 'edge:last-apply')?.value;
    if (!v) return null;
    let dirty = false;
    try {
      dirty = configHash(this.buildConfig()) !== v.hash;
    } catch {
      /* ignore */
    }
    return { ...v, dirty };
  }

  async apply(): Promise<ApplyResult> {
    const at = new Date().toISOString();
    try {
      const cfg = this.buildConfig();
      const hash = configHash(cfg);
      await this.push(cfg);
      const v = { ok: true, at, error: null, hash };
      kvSet(this.db, 'edge:last-apply', v);
      return { ok: true, at, error: null };
    } catch (e) {
      const prev = kvGet<ApplyResult & { hash: string | null }>(this.db, 'edge:last-apply')?.value;
      const v = { ok: false, at, error: (e as Error).message, hash: prev?.ok ? prev.hash : null };
      kvSet(this.db, 'edge:last-apply', v);
      return { ok: false, at, error: v.error };
    }
  }

  /** Push on start: retry for ~60 s, then keep retrying every 30 s in the background until it lands. */
  async pushOnStart(isStopped: () => boolean): Promise<void> {
    const attempt = async (): Promise<ApplyResult> => {
      try {
        return await this.apply();
      } catch (e) {
        return { ok: false, at: null, error: (e as Error).message };
      }
    };
    for (let i = 0; i < 20 && !isStopped(); i++) {
      const r = await attempt();
      if (r.ok) {
        this.log.info('edge: config pushed');
        return;
      }
      if (i === 0) this.log.warn(`edge: push failed (${r.error}); retrying`);
      await new Promise((res) => setTimeout(res, 3000));
    }
    this.log.warn('edge: still unreachable; retrying every 30 s');
    const retry = async () => {
      if (isStopped()) return;
      const r = await attempt();
      if (r.ok) this.log.info('edge: config pushed');
      else setTimeout(retry, 30_000).unref();
    };
    setTimeout(retry, 30_000).unref();
  }

}
