// Read-only queries against a project's Postgres (wallets, stats, "test connection"). A pool per
// project chain (max 2 connections), statement_timeout 5 s, every query inside BEGIN READ ONLY, the
// extended protocol only (one statement, no smuggled COMMIT). The URL never leaves the server: errors
// are scrubbed of it.

import pg from 'pg';
import type { Logger } from './log.ts';
import type { ChainId, ChainTest, Wallet } from '../shared/types.ts';
import type { PoolCloser } from './projects.ts';

export type PgClientLike = {
  query(cfg: { text: string; values?: unknown[]; queryMode?: 'extended' }): Promise<{ rows: Record<string, unknown>[] }>;
  release(err?: Error | boolean): void;
};
export type PgPoolLike = { connect(): Promise<PgClientLike>; end(): Promise<void>; on?(ev: 'error', fn: (e: Error) => void): unknown };
export type PoolFactory = (url: string) => PgPoolLike;

export const STATEMENT_TIMEOUT_MS = 5000;

export const defaultPoolFactory: PoolFactory = (url) =>
  new pg.Pool({
    connectionString: url,
    max: 2,
    idleTimeoutMillis: 60_000,
    connectionTimeoutMillis: 5000,
    statement_timeout: STATEMENT_TIMEOUT_MS,
    query_timeout: STATEMENT_TIMEOUT_MS + 2000,
    application_name: 'indexer-hub-panel',
  }) as unknown as PgPoolLike;

/** Remove the URL, its password and its user:password from an error text. */
export function scrubDbError(msg: string, url: string | null): string {
  let out = msg;
  if (url) {
    out = out.split(url).join('<database url>');
    try {
      const u = new URL(url);
      const pw = decodeURIComponent(u.password);
      if (pw.length >= 3) out = out.split(pw).join('••••');
      if (u.password.length >= 3) out = out.split(u.password).join('••••');
    } catch {
      /* not a URL */
    }
  }
  return out.replace(/postgres(ql)?:\/\/\S+/gi, '<database url>').slice(0, 500);
}

export type WalletQuery = { q?: string | null; since?: string | null; limit: number; offset: number };

/** `(<sql>)` as a subquery: trailing ';' dropped (normalizeSql already forbids one inside). */
function sub(sql: string): string {
  return `(${sql.trim().replace(/;+\s*$/, '')})`;
}

function iso(v: unknown): string | null {
  if (v === null || v === undefined) return null;
  if (v instanceof Date) return Number.isNaN(v.getTime()) ? null : v.toISOString();
  return String(v);
}

function str(v: unknown): string | null {
  return v === null || v === undefined ? null : String(v);
}

/** ILIKE pattern for a plain search text (its % _ \ are literal). */
export function likePattern(q: string): string {
  return `%${q.replace(/[\\%_]/g, (m) => `\\${m}`)}%`;
}

export class ProjectDb implements PoolCloser {
  private readonly log: Logger;
  private readonly factory: PoolFactory;
  private pools = new Map<string, { url: string; pool: PgPoolLike }>();

  constructor(log: Logger, factory: PoolFactory = defaultPoolFactory) {
    this.log = log;
    this.factory = factory;
  }

  private pool(projectId: number, chain: ChainId, url: string): PgPoolLike {
    const key = `${projectId}:${chain}`;
    const cur = this.pools.get(key);
    if (cur && cur.url === url) return cur.pool;
    if (cur) void cur.pool.end().catch(() => {});
    const pool = this.factory(url);
    pool.on?.('error', (e) => this.log.warn(`project db ${key}: ${scrubDbError(e.message, url)}`));
    this.pools.set(key, { url, pool });
    return pool;
  }

  closeChain(projectId: number, chain: ChainId): void {
    const key = `${projectId}:${chain}`;
    const cur = this.pools.get(key);
    if (!cur) return;
    this.pools.delete(key);
    void cur.pool.end().catch(() => {});
  }

  closeProject(projectId: number): void {
    for (const key of [...this.pools.keys()]) if (key.startsWith(`${projectId}:`)) this.closeChain(projectId, key.slice(key.indexOf(':') + 1) as ChainId);
  }

  async closeAll(): Promise<void> {
    const all = [...this.pools.values()];
    this.pools.clear();
    await Promise.all(all.map((p) => p.pool.end().catch(() => {})));
  }

  /** Number of open pools (tests). */
  get size(): number {
    return this.pools.size;
  }

  /** Run `fn` in a READ ONLY transaction on a pooled connection; errors come back scrubbed. */
  async readOnly<T>(projectId: number, chain: ChainId, url: string, fn: (q: (text: string, values?: unknown[]) => Promise<Record<string, unknown>[]>) => Promise<T>): Promise<T> {
    let client: PgClientLike | null = null;
    try {
      client = await this.pool(projectId, chain, url).connect();
      const c = client;
      const q = async (text: string, values: unknown[] = []) => (await c.query({ text, values, queryMode: 'extended' })).rows;
      await c.query({ text: 'BEGIN READ ONLY' });
      await c.query({ text: `SET LOCAL statement_timeout = ${STATEMENT_TIMEOUT_MS}` });
      try {
        const r = await fn(q);
        await c.query({ text: 'COMMIT' });
        return r;
      } catch (e) {
        await c.query({ text: 'ROLLBACK' }).catch(() => {});
        throw e;
      }
    } catch (e) {
      throw new Error(scrubDbError((e as Error).message ?? String(e), url));
    } finally {
      client?.release();
    }
  }

  async wallets(projectId: number, chain: ChainId, url: string, walletsSql: string, wq: WalletQuery): Promise<{ total: number; items: Wallet[] }> {
    const where = `WHERE ($1::text IS NULL OR w.address::text ILIKE $1) AND ($2::timestamptz IS NULL OR w.created_at >= $2::timestamptz)`;
    const params = [wq.q ? likePattern(wq.q) : null, wq.since ?? null];
    return this.readOnly(projectId, chain, url, async (q) => {
      const rows = await q(
        `SELECT w.address::text AS address, w.created_at AS created_at, w.label::text AS label, w.status::text AS status
         FROM ${sub(walletsSql)} w ${where} ORDER BY w.created_at DESC NULLS LAST LIMIT $3 OFFSET $4`,
        [...params, wq.limit, wq.offset],
      );
      const count = await q(`SELECT count(*) AS n FROM ${sub(walletsSql)} w ${where}`, params);
      return {
        total: Number(count[0]?.n ?? 0),
        items: rows.map((r) => ({ address: String(r.address ?? ''), createdAt: iso(r.created_at), label: str(r.label), status: str(r.status) })),
      };
    });
  }

  async walletStats(projectId: number, chain: ChainId, url: string, walletsSql: string): Promise<{ total: number; last24h: number }> {
    return this.readOnly(projectId, chain, url, async (q) => {
      const r = await q(`SELECT count(*) AS total, count(*) FILTER (WHERE w.created_at >= now() - interval '24 hours') AS d1 FROM ${sub(walletsSql)} w`);
      return { total: Number(r[0]?.total ?? 0), last24h: Number(r[0]?.d1 ?? 0) };
    });
  }

  /**
   * "Test connection": the indexer's cold-load query (watched) and the wallets query, counted. The
   * service wallets query ('' = off) is counted too, but only reports in `service`/`serviceError`:
   * it never fails the test. It must have the columns type and address (the count references both).
   */
  async test(projectId: number, chain: ChainId, url: string | null, sql: string, walletsSql: string, serviceSql = ''): Promise<ChainTest> {
    const t0 = Date.now();
    if (!url) return { ok: false, watched: null, wallets: null, error: 'no database URL is set for this chain', ms: 0, service: null, serviceError: null };
    let watched: number | null = null;
    let wallets: number | null = null;
    let service: number | null = null;
    let serviceError: string | null = null;
    const errors: string[] = [];
    try {
      watched = await this.readOnly(projectId, chain, url, async (q) => Number((await q(`SELECT count(*) AS n FROM ${sub(sql)} s`))[0]?.n ?? 0));
    } catch (e) {
      errors.push(`sql: ${(e as Error).message}`);
    }
    try {
      wallets = await this.readOnly(projectId, chain, url, async (q) => Number((await q(`SELECT count(*) AS n FROM ${sub(walletsSql)} w`))[0]?.n ?? 0));
    } catch (e) {
      errors.push(`walletsSql: ${(e as Error).message}`);
    }
    if (serviceSql.trim() !== '') {
      try {
        const r = await this.readOnly(projectId, chain, url, async (q) =>
          (
            await q(
              `SELECT count(*) AS n, count(*) FILTER (WHERE s.address IS NULL OR s."type" IS NULL
                 OR s."type"::text NOT IN ('treasury', 'hotwallet', 'gaswallet')) AS other FROM ${sub(serviceSql)} s`,
            )
          )[0],
        );
        service = Number(r?.n ?? 0);
        const other = Number(r?.other ?? 0);
        if (other > 0) serviceError = `serviceSql: ${other} row(s) without an address or with a type other than treasury, hotwallet, gaswallet`;
      } catch (e) {
        serviceError = `serviceSql: ${(e as Error).message}`;
      }
    }
    return { ok: errors.length === 0, watched, wallets, error: errors.length ? errors.join('; ') : null, ms: Date.now() - t0, service, serviceError };
  }
}
