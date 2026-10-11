// Health of the deposit pipeline: block source → indexer → project stream → the project's reader
// (payments) → credited in the project's Postgres. Backs GET /api/health, /api/projects/:slug/delivery,
// /api/search and /api/deposits/:chain/:txid, and the Telegram alerts (alerts.ts).
//
// Sources: the hub's component state (running/enabled/mode, the indexers' /status), the recorder's
// deposits table (SQLite), Dragonfly XINFO on each project stream (streams.ts), and a read-only look at
// the project's `deposit_event` table (network, txid, log_index, address, status, created_at).
// Nothing here ever fails an endpoint because one source is down: that source reports unknown.

import { CHAINS, chainInfo, getComponent, isChainId } from './components.ts';
import type { DB } from './db.ts';
import { HttpError } from './errors.ts';
import type { Hub } from './hub.ts';
import type { Logger } from './log.ts';
import type { ProjectDb } from './projectdb.ts';
import type { ProjectService } from './projects.ts';
import { streamIdMs, type StreamInspector, type StreamReaders } from './streams.ts';
import type {
  CapacityRow,
  ChainId,
  Delivery,
  DeliveryChain,
  Deposit,
  DepositTrace,
  Health,
  NotCredited,
  PipelineRow,
  Problem,
  ProjectHealth,
  ReaderState,
  SearchHit,
  SearchResult,
  StreamReader,
  TraceStage,
} from '../shared/types.ts';

export const STALL_MS = 5 * 60_000;
export const NOT_CREDITED_RISK_MS = 10 * 60_000;
export const BEHIND_DELAY_SEC = 120;
export const QUIET_MS = 2 * 3600_000;
export const DELIVERY_CACHE_MS = 30_000;
export const HEALTH_CACHE_MS = 10_000;
export const CREDIT_BATCH = 500;
export const CREDIT_MAX_DEPOSITS = 5000;

/** Seconds per block, to turn an indexer's block lag into seconds (approximate). */
const BLOCK_SEC: Partial<Record<ChainId, number>> = { tron: 3, ethereum: 12, bsc: 0.75, polygon: 2, base: 2, arbitrum: 0.25, optimism: 2 };

// ── readers ──

export type ReaderSummary = { state: ReaderState; pending: number; oldestPendingMs: number | null; readers: StreamReader[]; detail: string };

/**
 * One project stream's consumer groups → a reader state:
 * - not inspected / error → unknown;
 * - no group → no_reader;
 * - the oldest pending entry idle > 5 min, or undelivered entries (lag) while every consumer of the
 *   group has been idle > 5 min → stalled;
 * - else ok.
 */
export function classifyReader(r: StreamReaders | null, stream: string): ReaderSummary {
  if (!r || r.groups === null) return { state: 'unknown', pending: 0, oldestPendingMs: null, readers: [], detail: r?.error ? `Dragonfly: ${r.error}` : 'stream not inspected' };
  if (r.groups.length === 0) return { state: 'no_reader', pending: 0, oldestPendingMs: null, readers: [], detail: `no consumer group on ${stream}` };
  let pending = 0;
  let oldest: number | null = null;
  let stalled = false;
  const why: string[] = [];
  const readers: StreamReader[] = [];
  const multi = r.groups.length > 1;
  for (const g of r.groups) {
    pending += g.pending;
    if (g.oldestPendingIdleMs !== null) oldest = Math.max(oldest ?? 0, g.oldestPendingIdleMs);
    for (const c of g.consumerList) readers.push({ name: multi ? `${g.name}/${c.name}` : c.name, pending: c.pending, idleMs: c.idleMs });
    if (g.pending > 0 && (g.oldestPendingIdleMs ?? 0) > STALL_MS) {
      stalled = true;
      why.push(`${g.name}: ${g.pending} pending, oldest idle ${Math.round((g.oldestPendingIdleMs ?? 0) / 60_000)} min`);
    }
    const minIdle = g.consumerList.length ? Math.min(...g.consumerList.map((c) => c.idleMs)) : Infinity;
    if ((g.lag ?? 0) > 0 && minIdle > STALL_MS) {
      stalled = true;
      why.push(`${g.name}: ${g.lag} unread, ${g.consumerList.length ? `readers idle ${Math.round(minIdle / 60_000)} min` : 'no consumers'}`);
    }
  }
  if (stalled) return { state: 'stalled', pending, oldestPendingMs: oldest, readers, detail: why.join('; ') };
  return { state: 'ok', pending, oldestPendingMs: oldest, readers, detail: `${r.groups.length} group(s), ${readers.length} reader(s), ${pending} pending` };
}

const READER_RANK: Record<ReaderState, number> = { ok: 0, unknown: 1, no_reader: 2, stalled: 3 };

export function worstReader(states: ReaderState[]): ReaderState {
  return states.reduce<ReaderState>((a, b) => (READER_RANK[b] > READER_RANK[a] ? b : a), states.length ? 'ok' : 'unknown');
}

// ── credit check ──

export type CreditEvent = { network: string; txid: string; logIndex: string; address: string; status: string; createdAt: string | null };
export type CreditStatus = 'CREDITED' | 'PENDING' | 'IGNORED' | null; // null = not in deposit_event

const lc = (s: string) => s.trim().toLowerCase();
const STATUS_RANK: Record<string, number> = { CREDITED: 3, IGNORED: 2, PENDING: 1 };

/** The payments' row for a hub deposit: same txid and address (any case); the same log index wins. */
export function matchCredit(d: { txid: string; logIndex: string; to: string }, events: CreditEvent[]): CreditEvent | null {
  const same = events.filter((e) => lc(e.txid) === lc(d.txid) && lc(e.address) === lc(d.to));
  if (!same.length) return null;
  const byIndex = same.filter((e) => Number(e.logIndex) === Number(d.logIndex));
  const pool = byIndex.length ? byIndex : same;
  return pool.reduce((a, b) => ((STATUS_RANK[b.status.toUpperCase()] ?? 0) > (STATUS_RANK[a.status.toUpperCase()] ?? 0) ? b : a));
}

export function creditStatusOf(e: CreditEvent | null): CreditStatus {
  if (!e) return null;
  const s = e.status.toUpperCase();
  return s === 'CREDITED' || s === 'IGNORED' ? s : 'PENDING';
}

export function isMissingTable(msg: string): boolean {
  return /deposit_event/i.test(msg) && /does not exist/i.test(msg);
}

export type CreditLookup = { check: Delivery['creditCheck']; error: string | null; events: CreditEvent[]; checkedChains: Set<ChainId> };

/**
 * deposit_event rows for these deposits, per chain database (chains sharing a URL are queried once),
 * txids in batches of 500. A missing table → no_table, any other failure → error; never throws.
 */
export async function lookupCredits(
  projectDb: Pick<ProjectDb, 'readOnly'>,
  projectId: number,
  chains: { chain: ChainId; url: string | null }[],
  deposits: { chain: ChainId; txid: string }[],
): Promise<CreditLookup> {
  const byUrl = new Map<string, { chain: ChainId; chains: ChainId[]; txids: Set<string> }>();
  for (const c of chains) {
    if (!c.url) continue;
    const cur = byUrl.get(c.url) ?? { chain: c.chain, chains: [], txids: new Set<string>() };
    cur.chains.push(c.chain);
    byUrl.set(c.url, cur);
  }
  if (!byUrl.size) return { check: 'off', error: null, events: [], checkedChains: new Set() };
  for (const d of deposits) {
    for (const g of byUrl.values()) if (g.chains.includes(d.chain)) g.txids.add(d.txid).add(d.txid.toLowerCase());
  }
  const events: CreditEvent[] = [];
  const checked = new Set<ChainId>();
  let check: Delivery['creditCheck'] = 'ok';
  const errors: string[] = [];
  for (const [url, g] of byUrl) {
    try {
      const all = [...g.txids];
      // an empty batch still runs once, so a missing table shows even on a quiet day
      for (let i = 0; i === 0 || i < all.length; i += CREDIT_BATCH) {
        const batch = all.slice(i, i + CREDIT_BATCH);
        const rows = await projectDb.readOnly(projectId, g.chain, url, (q) =>
          q(
            `SELECT network::text AS network, txid::text AS txid, log_index::text AS log_index, address::text AS address,
                    status::text AS status, created_at FROM deposit_event WHERE txid = ANY($1::text[])`,
            [batch],
          ),
        );
        for (const r of rows)
          events.push({
            network: String(r.network ?? ''),
            txid: String(r.txid ?? ''),
            logIndex: String(r.log_index ?? '0'),
            address: String(r.address ?? ''),
            status: String(r.status ?? ''),
            createdAt: r.created_at instanceof Date ? r.created_at.toISOString() : r.created_at == null ? null : String(r.created_at),
          });
        if (all.length === 0) break;
      }
      for (const c of g.chains) checked.add(c);
    } catch (e) {
      const msg = (e as Error).message;
      if (isMissingTable(msg)) {
        if (check === 'ok') check = 'no_table';
      } else {
        check = 'error';
        errors.push(msg.slice(0, 300));
      }
    }
  }
  return { check, error: errors.length ? errors.join('; ') : check === 'no_table' ? 'the project database has no deposit_event table' : null, events, checkedChains: checked };
}

// ── problems and verdict ──

export function verdictOf(problems: Problem[]): Health['verdict'] {
  if (problems.some((p) => p.severity === 'risk')) return 'at_risk';
  if (problems.some((p) => p.severity === 'delay')) return 'degraded';
  return 'ok';
}

export type ProblemInput = {
  nowMs: number;
  pipeline: PipelineRow[];
  /** indexer component → its /status health summary when not ok */
  unhealthy: Map<string, string>;
  projects: { health: ProjectHealth; delivery: Delivery | null; chainsEnabled: ChainId[] }[];
  capacity: CapacityRow[];
};

export function computeProblems(i: ProblemInput): Problem[] {
  const out: Problem[] = [];
  const iso = (ms: number) => new Date(ms).toISOString();
  const usedChains = new Set(i.projects.filter((p) => p.health.enabled).flatMap((p) => p.chainsEnabled));
  for (const r of i.pipeline) {
    const href = `/c/${r.component}`;
    if (r.enabled && !r.running) {
      out.push({ id: `down:${r.component}`, severity: 'risk', title: `${r.component} is not running`, detail: 'the indexer is switched on but its container is not running', since: null, href });
      continue;
    }
    if (!r.enabled || !r.running) continue;
    const bad = i.unhealthy.get(r.component);
    if (bad) out.push({ id: `unhealthy:${r.component}`, severity: 'delay', title: `${r.component} reports a problem`, detail: bad, since: null, href });
    if (r.behindSec !== null && r.behindSec > BEHIND_DELAY_SEC)
      out.push({ id: `behind:${r.chain}`, severity: 'delay', title: `${r.chain} is ${Math.round(r.behindSec)} s behind`, detail: `the indexer is more than ${BEHIND_DELAY_SEC} s behind the chain head`, since: null, href });
    const last = r.lastEventAt ? Date.parse(r.lastEventAt) : null;
    if (usedChains.has(r.chain) && r.published24h >= 24 && last !== null && i.nowMs - last > QUIET_MS)
      out.push({ id: `quiet:${r.chain}`, severity: 'delay', title: `no ${r.chain} deposits for ${Math.round((i.nowMs - last) / 3600_000)} h`, detail: `${r.published24h} in the last 24 h, none since ${r.lastEventAt}`, since: r.lastEventAt, href });
  }
  const pipeByChain = new Map(i.pipeline.map((r) => [r.chain, r]));
  for (const p of i.projects) {
    const h = p.health;
    if (!h.enabled) continue;
    const href = `/projects/${h.slug}`;
    for (const c of p.delivery?.chains ?? []) {
      if (c.state === 'stalled')
        out.push({
          id: `reader:${h.slug}:${c.chain}`,
          severity: 'risk',
          title: `${h.name}: ${c.chain} reader stalled`,
          detail: `${c.pending} pending on ${c.stream}`,
          since: c.oldestPendingMs !== null ? iso(i.nowMs - c.oldestPendingMs) : null,
          href,
        });
      else if (c.state === 'no_reader' && c.detected24h > 0 && p.chainsEnabled.includes(c.chain))
        out.push({ id: `noreader:${h.slug}:${c.chain}`, severity: 'delay', title: `${h.name}: nobody reads ${c.chain}`, detail: `no consumer group on ${c.stream}`, since: null, href });
    }
    const old = (p.delivery?.notCredited ?? []).filter((n) => i.nowMs - Date.parse(n.detectedAt) > NOT_CREDITED_RISK_MS);
    if (old.length) {
      const first = old.reduce((a, b) => (a.detectedAt < b.detectedAt ? a : b));
      out.push({ id: `credit:${h.slug}`, severity: 'risk', title: `${h.name}: ${old.length} deposit(s) not credited`, detail: `detected over 10 min ago and not CREDITED in deposit_event (oldest ${first.txid})`, since: first.detectedAt, href });
    }
    for (const chain of p.chainsEnabled) {
      const row = pipeByChain.get(chain);
      if (row && !row.enabled)
        out.push({ id: `chainoff:${h.slug}:${chain}`, severity: 'info', title: `${h.name} uses ${chain}, but ${row.component} is switched off`, detail: 'deposits on this chain are not detected', since: null, href: `/c/${row.component}` });
    }
  }
  for (const c of i.capacity) {
    if (c.level === 'ok') continue;
    out.push({ id: `cap:${c.id}`, severity: c.level === 'risk' ? 'risk' : 'delay', title: `${c.name} ${c.level === 'risk' ? 'almost full' : 'filling up'}`, detail: c.note, since: null, href: c.id.startsWith('tron') ? '/node/tron' : null });
  }
  const rank: Record<Problem['severity'], number> = { risk: 0, delay: 1, info: 2 };
  return out.sort((a, b) => rank[a.severity] - rank[b.severity]);
}

export function capacityLevel(used: number | null, total: number | null, warn: number, risk: number): CapacityRow['level'] {
  if (used === null || !total) return 'ok';
  const f = used / total;
  return f >= risk ? 'risk' : f >= warn ? 'warn' : 'ok';
}

// ── recorder rows ──

type Row = {
  id: number;
  chain: string;
  tenant: string;
  txid: string;
  log_index: string;
  to_addr: string;
  from_addr: string;
  asset: string;
  contract: string;
  amount_raw: string;
  decimals: number | null;
  block: string;
  block_ts_ms: number | null;
  recorded_at: string;
  stream_id: string | null;
};

export function toDeposit(r: Row): Deposit {
  return {
    id: r.id,
    chain: r.chain as ChainId,
    tenant: r.tenant,
    txid: r.txid,
    logIndex: r.log_index,
    to: r.to_addr,
    from: r.from_addr,
    asset: r.asset,
    contract: r.contract,
    amountRaw: r.amount_raw,
    decimals: r.decimals,
    block: r.block,
    blockTsMs: r.block_ts_ms,
    recordedAt: r.recorded_at,
  };
}

const likePrefix = (q: string) => `${q.replace(/[\\%_]/g, (m) => `\\${m}`)}%`;

/** Search the recorder (txid, receiving address) and the projects (slug, name). Exact, or prefix from 8 characters. */
export function search(db: DB, projects: { slug: string; name: string }[], qRaw: string): SearchResult {
  const q = qRaw.trim().slice(0, 200);
  const hits: SearchHit[] = [];
  if (q.length < 2) return { q, hits };
  const ql = q.toLowerCase();
  for (const p of projects)
    if (p.slug.includes(ql) || p.name.toLowerCase().includes(ql)) hits.push({ kind: 'project', project: p.slug, chain: null, title: p.name, detail: p.slug, href: `/projects/${p.slug}` });
  if (q.length >= 6) {
    const prefix = q.length >= 8;
    const deps = db
      .prepare(
        `SELECT * FROM deposits WHERE txid = ? COLLATE NOCASE ${prefix ? "OR txid LIKE ? ESCAPE '\\'" : ''} ORDER BY id DESC LIMIT 20`,
      )
      .all(...(prefix ? [q, likePrefix(q)] : [q])) as Row[];
    for (const r of deps) {
      const d = toDeposit(r);
      hits.push({
        kind: 'deposit',
        project: d.tenant,
        chain: d.chain,
        title: `${d.chain} ${d.txid}`,
        detail: `${d.amountRaw} ${d.asset} → ${d.to} (${d.tenant})`,
        href: `/search?chain=${d.chain}&txid=${encodeURIComponent(d.txid)}`, // the trace view inside Search
        deposit: d,
      });
    }
    const wallets = db
      .prepare(
        `SELECT tenant, chain, to_addr, COUNT(*) AS n, MAX(recorded_at) AS last FROM deposits
         WHERE to_addr = ? COLLATE NOCASE ${prefix ? "OR to_addr LIKE ? ESCAPE '\\'" : ''} GROUP BY tenant, chain, to_addr ORDER BY last DESC LIMIT 20`,
      )
      .all(...(prefix ? [q, likePrefix(q)] : [q])) as { tenant: string; chain: string; to_addr: string; n: number; last: string }[];
    for (const w of wallets)
      hits.push({
        kind: 'wallet',
        project: w.tenant,
        chain: isChainId(w.chain) ? w.chain : null,
        title: w.to_addr,
        detail: `${w.chain}, ${w.tenant}: ${w.n} deposit(s), last ${w.last}`,
        href: `/projects/${w.tenant}?chain=${w.chain}&q=${encodeURIComponent(w.to_addr)}`,
      });
  }
  return { q, hits };
}

// ── the service ──

export type HealthDeps = {
  db: DB;
  hub: Pick<Hub, 'overview' | 'enabled' | 'liveStatus' | 'indexerCall'>;
  projects: Pick<ProjectService, 'list' | 'detail' | 'chainConfig'>;
  projectDb: Pick<ProjectDb, 'readOnly'>;
  streams: StreamInspector | null;
  log: Logger;
  now?: () => number;
};

const num = (v: unknown): number | null => (typeof v === 'number' && Number.isFinite(v) ? v : null);

/** Seconds behind the chain head from an indexer's /status (null = it does not say). */
export function behindSecOf(chain: ChainId, status: unknown): number | null {
  if (!status || typeof status !== 'object') return null;
  const s = status as Record<string, unknown>;
  const sec = num(s.lag_sec) ?? num(s.behind_sec) ?? num(s.lag_seconds);
  if (sec !== null) return sec;
  const lag = num(s.lag);
  const bt = BLOCK_SEC[chain];
  return lag !== null && bt ? lag * bt : null;
}

export class HealthService {
  private readonly d: HealthDeps;
  private deliveries = new Map<string, { at: number; value: Promise<Delivery> }>();
  private healthCache: { at: number; value: Promise<Health> } | null = null;

  constructor(d: HealthDeps) {
    this.d = d;
  }

  private now(): number {
    return this.d.now?.() ?? Date.now();
  }

  /** Project stream readers of one project chain (unknown without a stream inspector). */
  private async readers(stream: string): Promise<ReaderSummary> {
    if (!this.d.streams) return classifyReader(null, stream);
    try {
      return classifyReader(await this.d.streams.readers(stream), stream);
    } catch (e) {
      return classifyReader({ groups: null, length: 0, error: (e as Error).message }, stream);
    }
  }

  async delivery(slug: string): Promise<Delivery> {
    const p = this.d.projects.detail(slug); // 404 for an unknown project
    const cur = this.deliveries.get(slug);
    if (cur && this.now() - cur.at < DELIVERY_CACHE_MS) return cur.value;
    const value = this.computeDelivery(p.slug).catch((e) => {
      this.deliveries.delete(slug);
      throw e;
    });
    this.deliveries.set(slug, { at: this.now(), value });
    return value;
  }

  private async computeDelivery(slug: string): Promise<Delivery> {
    const nowMs = this.now();
    const p = this.d.projects.detail(slug);
    const since = new Date(nowMs - 86400_000).toISOString();
    const configured = p.chains.map((c) => c.chain);
    const cfgs = configured.map((c) => this.d.projects.chainConfig(slug, c));
    const projectId = cfgs[0]?.projectId ?? 0;
    const recent = (this.d.db.prepare('SELECT * FROM deposits WHERE tenant = ? AND recorded_at >= ? ORDER BY id DESC LIMIT ?').all(slug, since, CREDIT_MAX_DEPOSITS) as Row[]).map(toDeposit);
    const credits = cfgs.length
      ? await lookupCredits(this.d.projectDb, projectId, cfgs.map((c) => ({ chain: c.chain, url: c.url })), recent)
      : { check: 'off' as const, error: null, events: [], checkedChains: new Set<ChainId>() };
    const notCredited: NotCredited[] = [];
    const credited = new Map<ChainId, number>();
    const ignored = new Map<ChainId, number>();
    for (const dep of recent) {
      if (!credits.checkedChains.has(dep.chain)) continue;
      const st = creditStatusOf(matchCredit(dep, credits.events));
      if (st === 'CREDITED') credited.set(dep.chain, (credited.get(dep.chain) ?? 0) + 1);
      else if (st === 'IGNORED') ignored.set(dep.chain, (ignored.get(dep.chain) ?? 0) + 1);
      else
        notCredited.push({
          chain: dep.chain,
          txid: dep.txid,
          logIndex: Number(dep.logIndex) || 0,
          to: dep.to,
          asset: dep.asset,
          amountRaw: dep.amountRaw,
          decimals: dep.decimals ?? 0,
          detectedAt: dep.recordedAt,
          reason: st === 'PENDING' ? 'PENDING in deposit_event' : 'not in deposit_event',
        });
    }
    const chains = await Promise.all(
      p.chainsDetail
        .filter((c) => configured.includes(c.chain))
        .map(async (c): Promise<DeliveryChain> => {
          const cfg = cfgs.find((x) => x.chain === c.chain)!;
          const component = chainInfo(c.chain).component;
          const [rd, watched, inDb] = await Promise.all([
            this.readers(c.stream),
            cfg.enabled && this.d.hub.enabled(component)
              ? this.d.hub.indexerCall(component, `/watch/count?name=${encodeURIComponent(slug)}`).then(
                  (r) => (r.ok ? num((r.body as Record<string, unknown> | null)?.deposits) : null),
                  () => null,
                )
              : Promise.resolve(null),
            cfg.url
              ? this.d.projectDb
                  .readOnly(cfg.projectId, c.chain, cfg.url, async (q) => Number((await q(`SELECT count(*) AS n FROM (${cfg.sql.trim().replace(/;+\s*$/, '')}) s`))[0]?.n ?? 0))
                  .catch(() => null)
              : Promise.resolve(null),
          ]);
          const checked = credits.checkedChains.has(c.chain);
          return {
            chain: c.chain,
            stream: c.stream,
            detected24h: recent.filter((x) => x.chain === c.chain).length,
            pending: rd.pending,
            oldestPendingMs: rd.oldestPendingMs,
            state: rd.state,
            readers: rd.readers,
            credited24h: checked ? (credited.get(c.chain) ?? 0) : null,
            ignored24h: checked ? (ignored.get(c.chain) ?? 0) : null,
            watched,
            inDb,
          };
        }),
    );
    return { chains, notCredited, creditCheck: credits.check, creditError: credits.error };
  }

  async health(): Promise<Health> {
    if (this.healthCache && this.now() - this.healthCache.at < HEALTH_CACHE_MS) return this.healthCache.value;
    const value = this.computeHealth().catch((e) => {
      this.healthCache = null;
      throw e;
    });
    this.healthCache = { at: this.now(), value };
    return value;
  }

  private async computeHealth(): Promise<Health> {
    const nowMs = this.now();
    const since = new Date(nowMs - 86400_000).toISOString();
    const ov = this.d.hub.overview();
    const byId = new Map(ov.components.map((c) => [c.id, c]));
    const chainStats = new Map(
      (this.d.db.prepare('SELECT chain, SUM(CASE WHEN recorded_at >= ? THEN 1 ELSE 0 END) AS n, MAX(recorded_at) AS last FROM deposits GROUP BY chain').all(since) as {
        chain: string;
        n: number | null;
        last: string | null;
      }[]).map((r) => [r.chain, r]),
    );
    const tenantStats = this.d.db.prepare('SELECT tenant, COUNT(*) AS n, MAX(recorded_at) AS last FROM deposits WHERE recorded_at >= ? GROUP BY tenant').all(since) as {
      tenant: string;
      n: number;
      last: string;
    }[];
    const lastByTenant = new Map(
      (this.d.db.prepare('SELECT tenant, MAX(recorded_at) AS last FROM deposits GROUP BY tenant').all() as { tenant: string; last: string }[]).map((r) => [r.tenant, r.last]),
    );

    const projects: ProblemInput['projects'] = [];
    for (const s of this.d.projects.list()) {
      const chainsEnabled = s.chains.filter((c) => c.enabled).map((c) => c.chain);
      let delivery: Delivery | null = null;
      if (s.enabled) {
        try {
          delivery = await this.delivery(s.slug);
        } catch (e) {
          this.d.log.warn(`health ${s.slug}: ${(e as Error).message}`);
        }
      }
      const enabledDelivery = delivery?.chains.filter((c) => chainsEnabled.includes(c.chain)) ?? [];
      const state = s.enabled ? (delivery ? worstReader(enabledDelivery.map((c) => c.state)) : 'unknown') : 'unknown';
      const pending = enabledDelivery.reduce((a, c) => a + c.pending, 0);
      const oldest = enabledDelivery.reduce<number | null>((a, c) => (c.oldestPendingMs === null ? a : Math.max(a ?? 0, c.oldestPendingMs)), null);
      const creditOn = delivery?.creditCheck === 'ok';
      projects.push({
        chainsEnabled,
        delivery,
        health: {
          slug: s.slug,
          name: s.name,
          enabled: s.enabled,
          chains: chainsEnabled,
          readers: {
            state,
            pending,
            oldestPendingMs: oldest,
            detail: !s.enabled
              ? 'project is switched off'
              : enabledDelivery.map((c) => `${c.chain}: ${c.state}${c.pending ? ` (${c.pending} pending)` : ''}`).join(', ') || 'no chain switched on',
          },
          detected24h: tenantStats.find((t) => t.tenant === s.slug)?.n ?? 0,
          credited24h: creditOn ? delivery!.chains.reduce((a, c) => a + (c.credited24h ?? 0), 0) : null,
          notCredited: creditOn ? delivery!.notCredited.filter((n) => nowMs - Date.parse(n.detectedAt) > NOT_CREDITED_RISK_MS).length : null,
          lastDepositAt: lastByTenant.get(s.slug) ?? null,
        },
      });
    }

    const unhealthy = new Map<string, string>();
    const pipeline: PipelineRow[] = CHAINS.map(({ chain, component }) => {
      const sum = byId.get(component);
      const def = getComponent(component);
      const enabled = sum?.enabled ?? false;
      const running = sum?.container?.state === 'running';
      if (enabled && running && sum?.health && !sum.health.ok) unhealthy.set(component, sum.health.summary);
      const mode = sum?.mode ?? null;
      const modeLabel = def?.modes.find((m) => m.id === mode)?.label ?? def?.modes.find((m) => m.default)?.label ?? null;
      const cs = chainStats.get(chain);
      const states = projects.filter((p) => p.health.enabled && p.chainsEnabled.includes(chain)).map((p) => p.delivery?.chains.find((c) => c.chain === chain)?.state ?? 'unknown');
      return {
        chain,
        component,
        enabled,
        running,
        provider: mode,
        source: modeLabel ?? 'compose default',
        lastEventAt: cs?.last ?? null,
        behindSec: running ? behindSecOf(chain, this.d.hub.liveStatus(component)) : null,
        published24h: cs?.n ?? 0,
        readers: { total: states.length, ok: states.filter((s) => s === 'ok').length, stalled: states.filter((s) => s === 'stalled').length },
      };
    });

    const capacity: CapacityRow[] = [];
    const disk = ov.disk;
    if (disk.totalBytes) {
      const used = disk.totalBytes - (disk.freeBytes ?? 0);
      capacity.push({
        id: 'tron-node-disk',
        name: 'TRON node disk',
        used,
        total: disk.totalBytes,
        unit: 'bytes',
        note: `${Math.round((used / disk.totalBytes) * 100)}% used${disk.usedBytes ? `, database ${Math.round(disk.usedBytes / 1e9)} GB` : ''}`,
        level: capacityLevel(used, disk.totalBytes, 0.8, 0.9),
      });
    }
    if (this.d.streams) {
      try {
        const m = await this.d.streams.memory();
        capacity.push({
          id: 'dragonfly-memory',
          name: 'Dragonfly memory',
          used: m.used,
          total: m.max,
          unit: 'bytes',
          note: m.max ? `${Math.round((m.used / m.max) * 100)}% of maxmemory` : 'no maxmemory set',
          level: capacityLevel(m.used, m.max, 0.75, 0.9),
        });
      } catch (e) {
        capacity.push({ id: 'dragonfly-memory', name: 'Dragonfly memory', used: null, total: null, unit: 'bytes', note: `unknown: ${(e as Error).message.slice(0, 120)}`, level: 'ok' });
      }
    }
    for (const c of ov.components) {
      if (!c.stats || !c.stats.memLimit || c.container?.state !== 'running') continue;
      const level = capacityLevel(c.stats.memBytes, c.stats.memLimit, 0.85, 0.95);
      if (level !== 'ok')
        capacity.push({ id: `mem:${c.id}`, name: `${c.label} memory`, used: c.stats.memBytes, total: c.stats.memLimit, unit: 'bytes', note: `${Math.round((c.stats.memBytes / c.stats.memLimit) * 100)}% of its limit`, level });
    }

    const problems = computeProblems({ nowMs, pipeline, unhealthy, projects, capacity });
    return { verdict: verdictOf(problems), checkedAt: new Date(nowMs).toISOString(), problems, pipeline, projects: projects.map((p) => p.health), capacity };
  }

  search(q: string): SearchResult {
    return search(this.d.db, this.d.projects.list(), q);
  }

  async trace(chainRaw: string, txid: string, opts: { logIndex?: string | null; to?: string | null } = {}): Promise<DepositTrace> {
    if (!isChainId(chainRaw)) throw new HttpError(404, 'unknown_chain', `unknown chain ${JSON.stringify(chainRaw)}`);
    const rows = this.d.db.prepare('SELECT * FROM deposits WHERE chain = ? AND txid = ? COLLATE NOCASE ORDER BY id DESC LIMIT 50').all(chainRaw, txid) as Row[];
    const row = rows.find((r) => (opts.logIndex == null || r.log_index === opts.logIndex) && (opts.to == null || r.to_addr.toLowerCase() === opts.to.toLowerCase()));
    if (!row) throw new HttpError(404, 'not_found', 'the hub has not recorded this deposit');
    const dep = toDeposit(row);
    const nowMs = this.now();
    const stages: TraceStage[] = [];
    stages.push({
      key: 'block',
      state: 'done',
      at: dep.blockTsMs ? new Date(dep.blockTsMs).toISOString() : null,
      detail: dep.block ? `block ${dep.block}` : 'block unknown',
    });
    stages.push({ key: 'detected', state: 'done', at: dep.recordedAt, detail: `${chainInfo(dep.chain).component} emitted it` });

    let project: ReturnType<ProjectService['detail']> | null = null;
    try {
      project = this.d.projects.detail(dep.tenant) as ReturnType<ProjectService['detail']>;
    } catch {
      project = null;
    }
    const stream = project?.chainsDetail.find((c) => c.chain === dep.chain)?.stream ?? `${dep.chain}:deposits:${dep.tenant}`;
    stages.push({ key: 'published', state: 'done', at: dep.recordedAt, detail: `written to ${stream} (same atomic write as the hub copy)` });

    // read: the project's group has delivered past this entry (stream ids carry the write time)
    let readStage: TraceStage = { key: 'read', state: 'unknown', at: null, detail: 'stream not inspected' };
    if (this.d.streams) {
      try {
        const r = await this.d.streams.readers(stream);
        const sum = classifyReader(r, stream);
        const hubMs = streamIdMs(row.stream_id) ?? Date.parse(dep.recordedAt);
        if (r.groups === null) readStage = { key: 'read', state: 'unknown', at: null, detail: sum.detail };
        else if (r.groups.length === 0) readStage = { key: 'read', state: 'failed', at: null, detail: sum.detail };
        else {
          const delivered = r.groups.some((g) => (streamIdMs(g.lastDeliveredId) ?? 0) >= hubMs - 50);
          readStage = delivered
            ? { key: 'read', state: 'done', at: null, detail: `delivered to ${r.groups.map((g) => g.name).join(', ')}` }
            : { key: 'read', state: sum.state === 'stalled' ? 'failed' : 'pending', at: null, detail: sum.state === 'stalled' ? `reader stalled: ${sum.detail}` : 'not delivered yet' };
        }
      } catch (e) {
        readStage = { key: 'read', state: 'unknown', at: null, detail: (e as Error).message.slice(0, 200) };
      }
    }

    let creditStage: TraceStage = { key: 'credited', state: 'unknown', at: null, detail: 'no database URL for this chain' };
    if (project) {
      const cfg = this.d.projects.chainConfig(dep.tenant, dep.chain);
      const look = await lookupCredits(this.d.projectDb, cfg.projectId, [{ chain: dep.chain, url: cfg.url }], [dep]);
      if (look.check === 'ok') {
        const ev = matchCredit(dep, look.events);
        const st = creditStatusOf(ev);
        const age = nowMs - Date.parse(dep.recordedAt);
        if (st === 'CREDITED') creditStage = { key: 'credited', state: 'done', at: ev?.createdAt ?? null, detail: 'CREDITED in deposit_event' };
        else if (st === 'IGNORED') creditStage = { key: 'credited', state: 'failed', at: ev?.createdAt ?? null, detail: 'IGNORED by the payments (deposit_event)' };
        else
          creditStage = {
            key: 'credited',
            state: age > NOT_CREDITED_RISK_MS ? 'failed' : 'pending',
            at: null,
            detail: st === 'PENDING' ? 'PENDING in deposit_event' : 'not in deposit_event yet',
          };
        if (ev && readStage.state !== 'done') readStage = { key: 'read', state: 'done', at: ev.createdAt, detail: 'the payments saw it (deposit_event row)' };
      } else if (look.check === 'no_table') creditStage = { key: 'credited', state: 'unknown', at: null, detail: 'the project database has no deposit_event table' };
      else if (look.check === 'error') creditStage = { key: 'credited', state: 'unknown', at: null, detail: look.error ?? 'credit check failed' };
    } else creditStage = { key: 'credited', state: 'unknown', at: null, detail: `no project ${dep.tenant} in the hub` };
    stages.push(readStage, creditStage);

    let verdict: string;
    let verdictLevel: DepositTrace['verdictLevel'];
    if (creditStage.state === 'done') [verdict, verdictLevel] = ['Credited', 'ok'];
    else if (creditStage.state === 'failed' && creditStage.detail.startsWith('IGNORED')) [verdict, verdictLevel] = ['Ignored by the payments', 'delay'];
    else if (stages.some((s) => s.state === 'failed')) [verdict, verdictLevel] = [`Stuck at "${stages.find((s) => s.state === 'failed')!.key}": ${stages.find((s) => s.state === 'failed')!.detail}`, 'risk'];
    else if (stages.some((s) => s.state === 'pending')) [verdict, verdictLevel] = ['On its way', 'delay'];
    else [verdict, verdictLevel] = ['Delivered to the project; crediting cannot be checked', 'delay'];
    return { deposit: dep, project: dep.tenant, stages, verdict, verdictLevel };
  }
}
