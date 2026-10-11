// Projects (tenants): storage, validation, tenant ids, credentials, the tenants overlay layer and
// "pending apply" tracking. docs/PLAN.md, "v2 contract: projects as tenants".

import { CHAINS, CHAIN_IDS, chainInfo, getComponent, isChainId } from './components.ts';
import type { Config } from './config.ts';
import { decrypt, encrypt, randomToken, sha256 } from './crypto.ts';
import { kvGet, kvSet, now, type DB } from './db.ts';
import { DragonflyError, reconcileAcl, type AclAdmin, type ReconcileResult } from './dragonfly.ts';
import { HttpError } from './errors.ts';
import type { Logger } from './log.ts';
import { MASK } from './mask.ts';
import { invalidValue } from './overlay.ts';
import type { ChainId, ConnectInfo, ProjectChain, ProjectChainInput, ProjectCreated, ProjectDetail, ProjectSummary } from '../shared/types.ts';

export const SLUG_RE = /^[a-z][a-z0-9]{1,31}$/;
/** Tenant ids are 0..63 per chain (the overlay unsets TENANT_<n>_* over that range). */
export const MAX_TENANT_ID = 63;
const TENANT_KEYS = ['NAME', 'DATABASE_URL', 'SQL', 'SERVICE_SQL', 'STREAM', 'TOKEN_SHA256'] as const;
const MAX_SQL = 8000;
const MAX_URL = 2048;

export function defaultSql(chain: ChainId): string {
  return `SELECT address FROM deposit_address WHERE network='${chain}' AND status='ACTIVE'`;
}
export function defaultWalletsSql(chain: ChainId): string {
  return `SELECT address, "createdAt" AS created_at, label, status FROM deposit_address WHERE network='${chain}'`;
}
/**
 * The indexer's service wallets query (TENANT_<id>_SERVICE_SQL): rows (type, address), type one of
 * treasury|hotwallet|gaswallet, loaded at boot and on every reload so the service groups survive a
 * restart. Stored per chain as NULL = this default, '' = off (the key is unset), anything else = custom.
 */
export function defaultServiceSql(chain: ChainId): string {
  return `SELECT "type", address FROM service_wallet WHERE network='${chain}'`;
}
export function defaultStream(chain: ChainId, slug: string): string {
  return `${chain}:deposits:${slug}`;
}

/** "postgres://••••last4"; null when not set. The rest of the URL never leaves the server. */
export function maskDbUrl(url: string | null): string | null {
  if (!url) return null;
  const scheme = /^([a-z][a-z0-9+.-]*:\/\/)/i.exec(url)?.[1] ?? '';
  return `${scheme}${MASK}${url.length > 12 ? url.slice(-4) : ''}`;
}

type ProjectRow = {
  id: number;
  slug: string;
  name: string;
  enabled: number;
  token_hash: string | null;
  token_last4: string | null;
  created_at: string;
  created_by: string | null;
};
type ChainRow = {
  project_id: number;
  chain: string;
  enabled: number;
  tenant_id: number | null;
  database_url_enc: string | null;
  sql: string | null;
  wallets_sql: string | null;
  service_sql: string | null; // NULL = defaultServiceSql, '' = off
  stream: string | null;
  updated_at: string;
};

/** Closes the panel's Postgres pools of a project (projectdb.ts). */
export type PoolCloser = { closeChain(projectId: number, chain: ChainId): void; closeProject(projectId: number): void };

const CHANGED_KEY = 'projects:changed'; // componentId → slug → ISO time of the last change of its overlay
const APPLIED_KEY = 'projects:applied'; // componentId → ISO time of the last Apply restart
const TOMBSTONES_KEY = 'projects:acl-tombstones'; // slugs whose ACL user still has to be dropped

/** One SQL statement for the overlay / the panel: line breaks folded, trailing ';' dropped. */
export function normalizeSql(field: string, raw: string): string {
  const v = raw.replace(/\s*[\r\n]+\s*/g, ' ').trim().replace(/;+\s*$/, '').trim();
  if (v === '') return '';
  if (v.length > MAX_SQL) throw new HttpError(400, 'bad_sql', `${field}: longer than ${MAX_SQL} characters`);
  if (/\0/.test(v)) throw new HttpError(400, 'bad_sql', `${field}: contains NUL`);
  if (!/^(select|with)\b/i.test(v)) throw new HttpError(400, 'bad_sql', `${field}: must be a SELECT (or WITH … SELECT) query`);
  if (v.includes(';')) throw new HttpError(400, 'bad_sql', `${field}: must be a single statement (no ;)`);
  return v;
}

export function validateDbUrl(raw: string): string {
  const v = raw.trim();
  if (v.length > MAX_URL || /\s/.test(v) || invalidValue(v)) throw new HttpError(400, 'bad_database_url', 'databaseUrl: one line without spaces, at most 2048 characters');
  if (!/^postgres(ql)?:\/\//i.test(v)) throw new HttpError(400, 'bad_database_url', 'databaseUrl must start with postgres:// or postgresql://');
  let u: URL;
  try {
    u = new URL(v);
  } catch {
    throw new HttpError(400, 'bad_database_url', 'databaseUrl is not a valid URL');
  }
  if (!u.hostname) throw new HttpError(400, 'bad_database_url', 'databaseUrl has no host');
  return v;
}

export function validateStream(raw: string, slug: string): string {
  const v = raw.trim();
  const re = new RegExp(`^[A-Za-z0-9_.-]+(?::[A-Za-z0-9_.-]+)*:deposits:${slug}$`);
  if (v.length > 200 || !re.test(v))
    throw new HttpError(400, 'bad_stream', `stream must end with :deposits:${slug} (the project's Dragonfly user may only read *:deposits:${slug})`);
  return v;
}

function ms(iso: string | null | undefined): number {
  if (!iso) return -Infinity;
  const t = Date.parse(iso);
  return Number.isFinite(t) ? t : -Infinity;
}

export class ProjectService {
  private readonly db: DB;
  private readonly key: Buffer;
  private readonly log: Logger;
  readonly acl: AclAdmin;
  /** When the component's container last started (ISO), from the hub's poll; null = unknown. */
  lastStart: (componentId: string) => string | null = () => null;
  pools: PoolCloser | null = null;

  constructor(opts: { db: DB; masterKey: Buffer; log: Logger; acl: AclAdmin }) {
    this.db = opts.db;
    this.key = opts.masterKey;
    this.log = opts.log;
    this.acl = opts.acl;
  }

  // ── reads ──
  private rows(): ProjectRow[] {
    return this.db.prepare('SELECT * FROM projects ORDER BY slug').all() as ProjectRow[];
  }

  private row(slug: string): ProjectRow {
    const r = typeof slug === 'string' && SLUG_RE.test(slug) ? (this.db.prepare('SELECT * FROM projects WHERE slug = ?').get(slug) as ProjectRow | undefined) : undefined;
    if (!r) throw new HttpError(404, 'not_found', 'no such project');
    return r;
  }

  exists(slug: string): boolean {
    return !!this.db.prepare('SELECT 1 FROM projects WHERE slug = ?').get(slug);
  }

  private chainRows(projectId: number): ChainRow[] {
    return this.db.prepare('SELECT * FROM project_chains WHERE project_id = ?').all(projectId) as ChainRow[];
  }

  private chainRow(projectId: number, chain: ChainId): ChainRow | undefined {
    return this.db.prepare('SELECT * FROM project_chains WHERE project_id = ? AND chain = ?').get(projectId, chain) as ChainRow | undefined;
  }

  private decryptUrl(r: ChainRow, slug: string): string | null {
    if (!r.database_url_enc) return null;
    try {
      return decrypt(this.key, r.database_url_enc);
    } catch {
      this.log.error(`project ${slug} ${r.chain}: the database URL cannot be decrypted (HUB_MASTER_KEY changed?)`);
      return null;
    }
  }

  private chainId(chain: string): ChainId {
    if (!isChainId(chain)) throw new HttpError(404, 'unknown_chain', `unknown chain ${JSON.stringify(chain)} (one of ${CHAIN_IDS.join(', ')})`);
    return chain;
  }

  /** Everything the server needs to query a chain's Postgres (never sent to the browser). */
  chainConfig(
    slug: string,
    chainRaw: string,
  ): { projectId: number; chain: ChainId; enabled: boolean; url: string | null; sql: string; walletsSql: string; serviceSql: string; tenantId: number | null } {
    const p = this.row(slug);
    const chain = this.chainId(chainRaw);
    const r = this.chainRow(p.id, chain);
    return {
      projectId: p.id,
      chain,
      enabled: !!r && r.enabled === 1 && p.enabled === 1,
      url: r ? this.decryptUrl(r, slug) : null,
      sql: r?.sql ?? defaultSql(chain),
      walletsSql: r?.wallets_sql ?? defaultWalletsSql(chain),
      serviceSql: r?.service_sql ?? defaultServiceSql(chain), // '' = off
      tenantId: r?.tenant_id ?? null,
    };
  }

  /** Configured chains (rows) of a project. */
  configuredChains(slug: string): { chain: ChainId; enabled: boolean }[] {
    const p = this.row(slug);
    return this.chainRows(p.id)
      .filter((r) => isChainId(r.chain))
      .map((r) => ({ chain: r.chain as ChainId, enabled: r.enabled === 1 }))
      .sort((a, b) => CHAIN_IDS.indexOf(a.chain) - CHAIN_IDS.indexOf(b.chain));
  }

  deposits24h(slug: string): number {
    const since = new Date(Date.now() - 86400_000).toISOString();
    return (this.db.prepare('SELECT COUNT(*) AS n FROM deposits WHERE tenant = ? AND recorded_at >= ?').get(slug, since) as { n: number }).n;
  }

  private summaryOf(p: ProjectRow): ProjectSummary {
    return {
      slug: p.slug,
      name: p.name,
      enabled: p.enabled === 1,
      createdAt: p.created_at,
      tokenLast4: p.token_last4,
      chains: this.configuredChains(p.slug),
      deposits24h: this.deposits24h(p.slug),
    };
  }

  list(): ProjectSummary[] {
    return this.rows().map((p) => this.summaryOf(p));
  }

  detail(slug: string): ProjectDetail {
    const p = this.row(slug);
    const rows = new Map(this.chainRows(p.id).map((r) => [r.chain, r]));
    const chainsDetail: ProjectChain[] = CHAINS.map(({ chain, component }) => {
      const r = rows.get(chain);
      return {
        chain,
        component,
        enabled: r?.enabled === 1,
        tenantId: r?.tenant_id ?? null,
        databaseUrl: r ? maskDbUrl(this.decryptUrl(r, p.slug)) : null,
        sql: r?.sql ?? defaultSql(chain),
        walletsSql: r?.wallets_sql ?? defaultWalletsSql(chain),
        serviceSql: r?.service_sql ?? defaultServiceSql(chain),
        stream: r?.stream ?? defaultStream(chain, p.slug),
        pending: this.pendingFor(component, p.slug),
      };
    });
    return {
      ...this.summaryOf(p),
      chainsDetail,
      dragonflyUser: p.slug,
      pending: chainsDetail.filter((c) => c.pending).map((c) => c.component),
    };
  }

  // ── tenants overlay ──
  /**
   * The tenants layer of an indexer's overlay ('' = unset), or null for a component without a
   * chain: TENANT_IDS + TENANT_<id>_NAME|DATABASE_URL|SQL|SERVICE_SQL|STREAM|TOKEN_SHA256 for every
   * enabled chain row of every enabled project (SERVICE_SQL '' = unset when the project switched it
   * off), unset for every other TENANT_<n>_* (n 0..63), and the crate's prefixed variants
   * (SOL_/TON_/EVM_TENANT_*, which would win) unset too.
   */
  tenantEnv(componentId: string): Record<string, string> | null {
    const def = getComponent(componentId);
    if (!def?.chain) return null;
    const rows = this.db
      .prepare(
        `SELECT p.slug, p.token_hash, c.* FROM project_chains c JOIN projects p ON p.id = c.project_id
         WHERE c.chain = ? AND c.enabled = 1 AND p.enabled = 1 AND c.tenant_id IS NOT NULL ORDER BY c.tenant_id`,
      )
      .all(def.chain) as (ChainRow & { slug: string; token_hash: string | null })[];
    const env: Record<string, string> = {};
    const ids: number[] = [];
    for (const r of rows) {
      const id = r.tenant_id!;
      if (id < 0 || id > MAX_TENANT_ID) continue;
      const url = this.decryptUrl(r, r.slug);
      if (!url) continue; // the indexer refuses a tenant without a database (validation keeps this rare)
      ids.push(id);
      env[`TENANT_${id}_NAME`] = r.slug;
      env[`TENANT_${id}_DATABASE_URL`] = url;
      env[`TENANT_${id}_SQL`] = r.sql ?? defaultSql(def.chain);
      env[`TENANT_${id}_SERVICE_SQL`] = r.service_sql ?? defaultServiceSql(def.chain);
      env[`TENANT_${id}_STREAM`] = r.stream ?? defaultStream(def.chain, r.slug);
      env[`TENANT_${id}_TOKEN_SHA256`] = r.token_hash ?? '';
    }
    env.TENANT_IDS = ids.join(',');
    for (let n = 0; n <= MAX_TENANT_ID; n++) {
      if (!ids.includes(n)) for (const k of TENANT_KEYS) env[`TENANT_${n}_${k}`] = '';
    }
    if (def.tenantPrefix) {
      const p = def.tenantPrefix;
      env[`${p}_TENANT_IDS`] = '';
      for (let n = 0; n <= MAX_TENANT_ID; n++) for (const k of TENANT_KEYS) env[`${p}_TENANT_${n}_${k}`] = '';
    }
    return env;
  }

  /** One-line descriptions of the generated keys (the env table). */
  tenantNotes(componentId: string): Record<string, string> {
    const def = getComponent(componentId);
    if (!def?.chain) return {};
    const rows = this.db
      .prepare('SELECT p.slug, c.tenant_id FROM project_chains c JOIN projects p ON p.id = c.project_id WHERE c.chain = ? AND c.tenant_id IS NOT NULL')
      .all(def.chain) as { slug: string; tenant_id: number }[];
    const out: Record<string, string> = {};
    for (const r of rows) for (const k of TENANT_KEYS) out[`TENANT_${r.tenant_id}_${k}`] = `Generated from project ${r.slug} (Projects page).`;
    return out;
  }

  private allTenantEnvs(): Map<string, string> {
    return new Map(CHAINS.map((c) => [c.component, JSON.stringify(this.tenantEnv(c.component))]));
  }

  // ── pending apply ──
  private changed(): Record<string, Record<string, string>> {
    return kvGet<Record<string, Record<string, string>>>(this.db, CHANGED_KEY)?.value ?? {};
  }

  private appliedAt(componentId: string): number {
    const applied = kvGet<Record<string, string>>(this.db, APPLIED_KEY)?.value ?? {};
    return Math.max(ms(this.lastStart(componentId)), ms(applied[componentId]));
  }

  private pendingFor(componentId: string, slug: string): boolean {
    const t = this.changed()[componentId]?.[slug];
    return !!t && ms(t) > this.appliedAt(componentId);
  }

  /** Indexer components whose overlay changed since their container last started (or was applied). */
  pending(): string[] {
    const ch = this.changed();
    return CHAINS.map((c) => c.component).filter((id) => Object.values(ch[id] ?? {}).some((t) => ms(t) > this.appliedAt(id)));
  }

  /** `at` = when the restart was requested (a change made after it stays pending). */
  markApplied(componentIds: string[], at = now()): void {
    const applied = kvGet<Record<string, string>>(this.db, APPLIED_KEY)?.value ?? {};
    for (const id of componentIds) applied[id] = at;
    kvSet(this.db, APPLIED_KEY, applied);
  }

  /** Run a mutation of project `slug` and mark the indexers whose tenants layer it changed. */
  private tracked<T>(slug: string, fn: () => T): { result: T; changed: string[] } {
    const before = this.allTenantEnvs();
    const result = fn();
    const after = this.allTenantEnvs();
    const changedIds = [...after.keys()].filter((id) => after.get(id) !== before.get(id));
    if (changedIds.length) {
      const ch = this.changed();
      const t = now();
      for (const id of changedIds) {
        const done = this.appliedAt(id);
        const m = Object.fromEntries(Object.entries(ch[id] ?? {}).filter(([, v]) => ms(v) > done));
        m[slug] = t;
        ch[id] = m;
      }
      kvSet(this.db, CHANGED_KEY, ch);
    }
    return { result, changed: changedIds };
  }

  private tx<T>(fn: () => T): T {
    this.db.exec('BEGIN');
    try {
      const r = fn();
      this.db.exec('COMMIT');
      return r;
    } catch (e) {
      this.db.exec('ROLLBACK');
      throw e;
    }
  }

  // ── mutations ──
  static validateName(raw: unknown, fallback: string): string {
    if (raw === undefined || raw === null || raw === '') return fallback;
    if (typeof raw !== 'string') throw new HttpError(400, 'bad_name', 'name must be a string');
    const v = raw.trim();
    if (!v || v.length > 100 || /[\x00-\x1f\x7f]/.test(v)) throw new HttpError(400, 'bad_name', 'name: 1-100 characters, no control characters');
    return v;
  }

  static validateSlug(raw: unknown): string {
    if (typeof raw !== 'string' || !SLUG_RE.test(raw)) throw new HttpError(400, 'bad_slug', 'slug: 2-32 characters a-z 0-9, starting with a letter');
    if (raw === 'default') throw new HttpError(400, 'bad_slug', 'slug "default" is reserved (the Dragonfly admin user)');
    return raw;
  }

  private tombstones(): string[] {
    return kvGet<string[]>(this.db, TOMBSTONES_KEY)?.value ?? [];
  }

  private setTombstones(list: string[]): void {
    kvSet(this.db, TOMBSTONES_KEY, [...new Set(list)]);
  }

  /** Insert the project and its ACL user; the token and the Dragonfly password are returned once. */
  async create(slugRaw: unknown, nameRaw: unknown, actor: string | null): Promise<ProjectCreated> {
    const slug = ProjectService.validateSlug(slugRaw);
    const name = ProjectService.validateName(nameRaw, slug);
    if (this.exists(slug)) throw new HttpError(409, 'exists', `project ${slug} exists`);
    const token = randomToken(32);
    const dragonflyPassword = randomToken(24);
    this.db
      .prepare('INSERT INTO projects (slug, name, enabled, token_hash, token_last4, created_at, created_by) VALUES (?, ?, 1, ?, ?, ?, ?)')
      .run(slug, name, sha256(token), token.slice(-4), now(), actor);
    try {
      await this.acl.setUser(slug, dragonflyPassword, true);
    } catch (e) {
      this.db.prepare('DELETE FROM projects WHERE slug = ?').run(slug);
      throw new HttpError(502, 'dragonfly_error', `the project was not created: Dragonfly ${(e as Error).message}`);
    }
    this.setTombstones(this.tombstones().filter((t) => t !== slug));
    return { project: this.detail(slug), credentials: { token, dragonflyPassword } };
  }

  /** name / enabled. Returns what changed (for the audit) and the Dragonfly outcome. */
  async update(slug: string, input: Record<string, unknown>, _actor: string | null): Promise<{ changed: string[]; components: string[]; dragonfly: string | null }> {
    const p = this.row(slug);
    for (const k of Object.keys(input)) if (k !== 'name' && k !== 'enabled') throw new HttpError(400, 'bad_field', `unknown field ${k}`);
    const changed: string[] = [];
    let name = p.name;
    if (input.name !== undefined) {
      name = ProjectService.validateName(input.name, p.name);
      if (name !== p.name) changed.push('name');
    }
    let enabled = p.enabled === 1;
    if (input.enabled !== undefined) {
      if (typeof input.enabled !== 'boolean') throw new HttpError(400, 'bad_request', 'enabled must be true or false');
      if (input.enabled !== enabled) changed.push('enabled');
      enabled = input.enabled;
    }
    const { changed: components } = this.tracked(slug, () =>
      this.db.prepare('UPDATE projects SET name = ?, enabled = ? WHERE id = ?').run(name, enabled ? 1 : 0, p.id),
    );
    let dragonfly: string | null = null;
    if (changed.includes('enabled')) {
      try {
        await this.acl.setEnabled(slug, enabled);
        dragonfly = enabled ? 'on' : 'off';
      } catch (e) {
        dragonfly = `failed (fixed on the next panel start): ${(e as Error).message.slice(0, 200)}`;
        this.log.warn(`project ${slug}: Dragonfly user not switched ${enabled ? 'on' : 'off'}: ${(e as Error).message}`);
      }
    }
    return { changed, components, dragonfly };
  }

  /** Drop the project, its chain rows and its ACL user (recorded deposits stay). */
  async remove(slug: string): Promise<{ components: string[]; dragonfly: string }> {
    const p = this.row(slug);
    const { changed: components } = this.tracked(slug, () => this.tx(() => {
      this.db.prepare('DELETE FROM project_chains WHERE project_id = ?').run(p.id);
      this.db.prepare('DELETE FROM projects WHERE id = ?').run(p.id);
    }));
    this.pools?.closeProject(p.id);
    let dragonfly = 'deleted';
    try {
      await this.acl.deleteUser(slug);
    } catch (e) {
      this.setTombstones([...this.tombstones(), slug]);
      dragonfly = `failed (dropped on the next panel start): ${(e as Error).message.slice(0, 200)}`;
      this.log.warn(`project ${slug}: Dragonfly user not dropped yet: ${(e as Error).message}`);
    }
    return { components, dragonfly };
  }

  private freeTenantId(chain: ChainId): number {
    const used = new Set(
      (this.db.prepare('SELECT tenant_id FROM project_chains WHERE chain = ? AND tenant_id IS NOT NULL').all(chain) as { tenant_id: number }[]).map((r) => r.tenant_id),
    );
    for (let i = 0; i <= MAX_TENANT_ID; i++) if (!used.has(i)) return i;
    throw new HttpError(409, 'no_free_tenant_id', `every tenant id 0-${MAX_TENANT_ID} of ${chain} is taken`);
  }

  /** PUT /api/projects/:slug/chains/:chain. Returns the changed field names (never values). */
  setChain(slug: string, chainRaw: string, input: ProjectChainInput | Record<string, unknown>): { changed: string[]; components: string[] } {
    const p = this.row(slug);
    const chain = this.chainId(chainRaw);
    const o = input as Record<string, unknown>;
    const allowed = ['enabled', 'tenantId', 'databaseUrl', 'sql', 'walletsSql', 'serviceSql', 'stream'];
    for (const k of Object.keys(o)) if (!allowed.includes(k)) throw new HttpError(400, 'bad_field', `unknown field ${k}`);
    const str = (k: string): string | undefined => {
      const v = o[k];
      if (v === undefined || v === null) return undefined;
      if (typeof v !== 'string') throw new HttpError(400, 'bad_field', `${k} must be a string`);
      return v;
    };
    const prev = this.chainRow(p.id, chain);
    const changed: string[] = [];

    // tenant id: set once (explicitly or the lowest free one), never changed
    let tenantId = prev?.tenant_id ?? null;
    if (o.tenantId !== undefined && o.tenantId !== null) {
      const t = o.tenantId;
      if (typeof t !== 'number' || !Number.isInteger(t) || t < 0 || t > MAX_TENANT_ID) throw new HttpError(400, 'bad_tenant_id', `tenantId must be an integer 0-${MAX_TENANT_ID}`);
      if (tenantId !== null && t !== tenantId) throw new HttpError(400, 'tenant_id_fixed', `the tenant id of ${slug} on ${chain} is ${tenantId} and never changes`);
      if (tenantId === null) {
        const taken = this.db.prepare('SELECT p.slug FROM project_chains c JOIN projects p ON p.id = c.project_id WHERE c.chain = ? AND c.tenant_id = ?').get(chain, t) as
          | { slug: string }
          | undefined;
        if (taken) throw new HttpError(409, 'tenant_id_taken', `tenant id ${t} of ${chain} belongs to ${taken.slug}`);
        tenantId = t;
        changed.push('tenantId');
      }
    }
    if (tenantId === null) {
      tenantId = this.freeTenantId(chain);
      changed.push('tenantId');
    }

    let enabled = prev?.enabled === 1;
    if (o.enabled !== undefined) {
      if (typeof o.enabled !== 'boolean') throw new HttpError(400, 'bad_request', 'enabled must be true or false');
      if (o.enabled !== enabled) changed.push('enabled');
      enabled = o.enabled;
    }

    let urlEnc = prev?.database_url_enc ?? null;
    const prevUrl = prev ? this.decryptUrl(prev, slug) : null;
    let url = prevUrl;
    const rawUrl = str('databaseUrl');
    if (rawUrl !== undefined) {
      const t = rawUrl.trim();
      if (t === '') {
        if (url !== null) changed.push('databaseUrl');
        url = null;
        urlEnc = null;
      } else if (t.includes(MASK)) {
        if (t !== maskDbUrl(prevUrl)) throw new HttpError(400, 'bad_database_url', 'enter the database URL, not its masked form');
      } else {
        const v = validateDbUrl(t);
        if (v !== url) {
          changed.push('databaseUrl');
          url = v;
          urlEnc = encrypt(this.key, v);
        }
      }
    }
    if (enabled && !url) throw new HttpError(400, 'database_url_required', `${chain}: set the database URL before enabling the chain`);

    const sqlField = (k: 'sql' | 'walletsSql', col: string | null, def: string): string | null => {
      const raw = str(k);
      if (raw === undefined) return col;
      const v = normalizeSql(k, raw);
      const next = v === '' || v === def ? null : v;
      if ((next ?? def) !== (col ?? def)) changed.push(k);
      return next;
    };
    const sql = sqlField('sql', prev?.sql ?? null, defaultSql(chain));
    const walletsSql = sqlField('walletsSql', prev?.wallets_sql ?? null, defaultWalletsSql(chain));

    // serviceSql has three states, unlike sql/walletsSql (where '' and null mean the default / keep):
    // undefined = keep, null = reset to the default (stored NULL), '' = off (stored ''), else custom.
    let serviceSql = prev?.service_sql ?? null;
    if (o.serviceSql !== undefined) {
      const def = defaultServiceSql(chain);
      let next: string | null = null;
      if (o.serviceSql !== null) {
        if (typeof o.serviceSql !== 'string') throw new HttpError(400, 'bad_field', 'serviceSql must be a string or null');
        const v = normalizeSql('serviceSql', o.serviceSql);
        next = v === def ? null : v;
      }
      if ((next ?? def) !== (serviceSql ?? def)) changed.push('serviceSql');
      serviceSql = next;
    }

    let stream = prev?.stream ?? null;
    const rawStream = str('stream');
    if (rawStream !== undefined) {
      const def = defaultStream(chain, slug);
      const v = rawStream.trim() === '' ? def : validateStream(rawStream, slug);
      const next = v === def ? null : v;
      if ((next ?? def) !== (stream ?? def)) changed.push('stream');
      stream = next;
    }

    const { changed: components } = this.tracked(slug, () =>
      this.db
        .prepare(
          `INSERT INTO project_chains (project_id, chain, enabled, tenant_id, database_url_enc, sql, wallets_sql, service_sql, stream, updated_at)
           VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?, ?)
           ON CONFLICT(project_id, chain) DO UPDATE SET enabled = excluded.enabled, tenant_id = excluded.tenant_id,
             database_url_enc = excluded.database_url_enc, sql = excluded.sql, wallets_sql = excluded.wallets_sql,
             service_sql = excluded.service_sql, stream = excluded.stream, updated_at = excluded.updated_at`,
        )
        .run(p.id, chain, enabled ? 1 : 0, tenantId, urlEnc, sql, walletsSql, serviceSql, stream, now()),
    );
    if (changed.includes('databaseUrl')) this.pools?.closeChain(p.id, chain);
    return { changed, components };
  }

  /** A new project token or Dragonfly password; the value is returned once and never stored. */
  async rotate(slug: string, what: unknown): Promise<{ value: string; components: string[] }> {
    const p = this.row(slug);
    if (what === 'token') {
      const token = randomToken(32);
      const { changed } = this.tracked(slug, () =>
        this.db.prepare('UPDATE projects SET token_hash = ?, token_last4 = ? WHERE id = ?').run(sha256(token), token.slice(-4), p.id),
      );
      return { value: token, components: changed };
    }
    if (what === 'dragonfly') {
      const pw = randomToken(24);
      try {
        await this.acl.setUser(slug, pw, p.enabled === 1);
      } catch (e) {
        throw new HttpError(502, 'dragonfly_error', `Dragonfly: ${(e as Error).message}`);
      }
      return { value: pw, components: [] };
    }
    throw new HttpError(400, 'bad_request', "what must be 'token' or 'dragonfly'");
  }

  /**
   * CLI import: the project's chain rows with fixed tenant ids (an existing row must have the same id).
   * The SQL fields (sql, walletsSql, serviceSql) and the stream are not passed: a new row gets the
   * defaults, an existing row keeps what it has.
   */
  importChains(slug: string, chains: { chain: string; tenantId: number }[], databaseUrl: string | null): { chain: ChainId; tenantId: number; enabled: boolean }[] {
    const out: { chain: ChainId; tenantId: number; enabled: boolean }[] = [];
    this.tx(() => {
      for (const c of chains) {
        const input: Record<string, unknown> = { tenantId: c.tenantId };
        if (databaseUrl) Object.assign(input, { databaseUrl, enabled: true });
        this.setChain(slug, c.chain, input);
        const cfg = this.chainConfig(slug, c.chain);
        out.push({ chain: cfg.chain, tenantId: cfg.tenantId!, enabled: cfg.enabled });
      }
    });
    return out;
  }

  /** On start: re-pin every project's ACL rule and on/off flag, drop users of deleted projects. */
  async reconcile(): Promise<ReconcileResult> {
    const tomb = this.tombstones();
    const res = await reconcileAcl(
      this.acl,
      this.rows().map((p) => ({ slug: p.slug, enabled: p.enabled === 1 })),
      tomb,
    );
    this.setTombstones(this.tombstones().filter((t) => !res.deleted.includes(t)));
    return res;
  }

  /** Retry reconcile with backoff until it lands (Dragonfly may start after the panel). */
  async reconcileOnStart(isStopped: () => boolean): Promise<void> {
    let delay = 2000;
    for (;;) {
      if (isStopped()) return;
      try {
        const r = await this.reconcile();
        this.log.info(`dragonfly: ACL reconciled (${r.updated.length} project user(s), ${r.deleted.length} dropped)`);
        if (r.missing.length) this.log.warn(`dragonfly: no ACL user for ${r.missing.join(', ')}: created without a password, rotate the Dragonfly password of these projects`);
        return;
      } catch (e) {
        const msg = e instanceof DragonflyError ? e.message : (e as Error).message;
        this.log.warn(`dragonfly: ACL reconcile failed (${msg}); retrying in ${Math.round(delay / 1000)} s`);
      }
      await new Promise((r) => setTimeout(r, delay).unref());
      delay = Math.min(delay * 2, 60_000);
    }
  }
}

// ── connect snippets ──
export function buildConnectInfo(
  p: Pick<ProjectDetail, 'slug' | 'name' | 'enabled' | 'chainsDetail' | 'pending'>,
  cfg: Pick<Config, 'publicHost' | 'privateAddr' | 'publishPorts' | 'dragonflyPublishPort' | 'edgePrivatePort'>,
): ConnectInfo {
  const on = p.chainsDetail.filter((c) => c.enabled);
  const tron = on.some((c) => c.chain === 'tron');
  const head = (where: string) => [
    `# indexer-hub: ${p.name} (${p.slug}), ${where}`,
    '# <PROJECT_TOKEN> / <DRAGONFLY_PASSWORD> were shown once; rotate them on the project page for new ones',
    'INDEXER_ADMIN_TOKEN=<PROJECT_TOKEN>',
    `INDEXER_TENANT=${p.slug}`,
  ];
  // the hub's TRON node through the edge (/node/tron/wallet/… and /node/tron/walletsolidity/…, X-Node-Token)
  const node = (base: string) => (tron ? [`TRON_HTTP_ENDPOINTS=${base}/node/tron`, 'TRON_NODE_TOKEN=<NODE_TOKEN>'] : []);
  const priv = [
    ...head(`private network (${cfg.privateAddr})`),
    ...on.map((c) => `INDEXER_URL_${chainInfo(c.chain).net}=http://${cfg.privateAddr}:${cfg.publishPorts[c.chain]}`),
    ...on.map((c) => `DEPOSITS_STREAM_${chainInfo(c.chain).net}=${c.stream}`),
    `STREAM_DRAGONFLY_URL=redis://${p.slug}:<DRAGONFLY_PASSWORD>@${cfg.privateAddr}:${cfg.dragonflyPublishPort}`,
    ...node(`http://${cfg.privateAddr}:${cfg.edgePrivatePort}`),
  ];
  const pub = cfg.publicHost
    ? [
        ...head(`public (https://${cfg.publicHost})`),
        ...on.map((c) => `INDEXER_URL_${chainInfo(c.chain).net}=https://${cfg.publicHost}/v1/${c.chain}`),
        ...node(`https://${cfg.publicHost}`),
      ]
    : null;
  const notes = [
    'The project token only opens POST /watch, POST /watch/bulk, GET /watch/count and DELETE /watch/:address of this project; INDEXER_TENANT is sent as ?name=.',
    `The Dragonfly user ${p.slug} may only read and ack *:deposits:${p.slug} streams (XGROUP, XREADGROUP, XACK, XDEL, XAUTOCLAIM, PING, HELLO/AUTH, INFO).`,
  ];
  if (tron)
    notes.push(
      "TRON node: <NODE_TOKEN> is the hub's NODE_TOKEN or a panel token named node-* (Tokens page), sent as the X-Node-Token header; the edge serves /node/tron/wallet/… and /node/tron/walletsolidity/….",
    );
  if (!on.length) notes.push('No chain is enabled yet: enable a chain (with its database URL) to get its lines.');
  if (!p.enabled) notes.push('The project is disabled: the indexers do not watch its addresses and its Dragonfly user is off.');
  if (p.pending.length) notes.push(`Changes wait for Apply (restart) on: ${p.pending.join(', ')}.`);
  if (pub) notes.push('The public variant has no deposit streams: Dragonfly is only reachable on the private network.');
  else notes.push('No public variant: HUB_PUBLIC_HOST is not set.');
  return { private: priv.join('\n') + '\n', public: pub ? pub.join('\n') + '\n' : null, notes };
}
