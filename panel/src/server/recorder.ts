// The deposit recorder: group `hub-recorder` on `hub:deposits` (the shared Dragonfly as `default`),
// XREADGROUP COUNT 500 BLOCK 5000 → INSERT OR IGNORE into SQLite → XACK. Reconnects with backoff.
// On every (re)connect it first re-reads its own pending entries (delivered, never acked).

import type { Redis } from 'ioredis';
import { isChainId } from './components.ts';
import { now, type DB } from './db.ts';
import { redisClient, scrub } from './dragonfly.ts';
import type { Logger } from './log.ts';
import type { Deposit, DepositPage } from '../shared/types.ts';

export const RECORDER_GROUP = 'hub-recorder';
export const RECORDER_CONSUMER = 'panel';
export const READ_COUNT = 500;
export const BLOCK_MS = 5000;

export type StreamEntry = { id: string; fields: Record<string, string> | null };

/** The stream side of the recorder (a fake implements it in tests). */
export interface DepositSource {
  /** XGROUP CREATE <stream> hub-recorder $ MKSTREAM (BUSYGROUP is fine). */
  ensureGroup(): Promise<void>;
  /** XREADGROUP … STREAMS <stream> <id>: '>' = new entries (blocking), else own pending after `id`. */
  read(id: string, count: number, blockMs: number | null): Promise<StreamEntry[]>;
  ack(ids: string[]): Promise<void>;
  close(): void;
}

export type RecorderStatus = { ok: boolean; lastAt: string | null; error: string | null };

export type DepositRow = {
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
};

const cap = (v: string | undefined, n: number) => (v ?? '').slice(0, n);
const intOrNull = (v: string | undefined): number | null => (v !== undefined && /^-?\d{1,16}$/.test(v) ? Number(v) : null);

/** The indexers' flat deposit fields → a row; null when the entry is not a deposit we can key. */
export function parseDeposit(f: Record<string, string> | null): DepositRow | null {
  if (!f) return null;
  const chain = f.network;
  if (!isChainId(chain) || !f.tenant || !f.txid || !f.to) return null;
  return {
    chain,
    tenant: cap(f.tenant, 64),
    txid: cap(f.txid, 200),
    log_index: cap(f.log_index || '0', 40),
    to_addr: cap(f.to, 200),
    from_addr: cap(f.from, 200),
    asset: cap(f.asset, 40),
    contract: cap(f.contract, 200),
    amount_raw: cap(f.amount_raw, 100),
    decimals: intOrNull(f.decimals),
    block: cap(f.block, 40),
    block_ts_ms: intOrNull(f.block_ts_ms),
  };
}

function fieldsOf(raw: unknown): Record<string, string> | null {
  if (!Array.isArray(raw)) return null;
  const out: Record<string, string> = {};
  for (let i = 0; i + 1 < raw.length; i += 2) out[String(raw[i])] = String(raw[i + 1]);
  return out;
}

/** XREADGROUP over ioredis on a connection of its own (the read blocks). */
export class RedisDepositSource implements DepositSource {
  private readonly r: Redis;
  private readonly stream: string;
  constructor(url: string, stream: string, log: Logger) {
    this.stream = stream;
    this.r = redisClient(url, log, 'deposit recorder', { commandTimeoutMs: BLOCK_MS + 10_000 });
  }
  private async conn(): Promise<Redis> {
    if (this.r.status === 'wait') await this.r.connect();
    return this.r;
  }
  async ensureGroup(): Promise<void> {
    const r = await this.conn();
    try {
      await r.call('XGROUP', 'CREATE', this.stream, RECORDER_GROUP, '$', 'MKSTREAM');
    } catch (e) {
      if (!/BUSYGROUP/i.test((e as Error).message)) throw e;
    }
  }
  async read(id: string, count: number, blockMs: number | null): Promise<StreamEntry[]> {
    const r = await this.conn();
    const res = (await r.call(
      'XREADGROUP',
      'GROUP',
      RECORDER_GROUP,
      RECORDER_CONSUMER,
      'COUNT',
      String(count),
      ...(blockMs !== null ? ['BLOCK', String(blockMs)] : []),
      'STREAMS',
      this.stream,
      id,
    )) as [string, [string, unknown][]][] | null;
    const entries = res?.[0]?.[1] ?? [];
    return entries.map(([eid, raw]) => ({ id: String(eid), fields: fieldsOf(raw) }));
  }
  async ack(ids: string[]): Promise<void> {
    if (!ids.length) return;
    const r = await this.conn();
    await r.call('XACK', this.stream, RECORDER_GROUP, ...ids);
  }
  close(): void {
    this.r.disconnect();
  }
}

export class Recorder {
  private readonly db: DB;
  private readonly src: DepositSource;
  private readonly log: Logger;
  private readonly secrets: string[];
  private stopped = false;
  private running: Promise<void> | null = null;
  private st: RecorderStatus = { ok: false, lastAt: null, error: 'not started' };
  private skippedLogged = 0;
  /** Backoff bounds (tests shorten them). */
  backoff = { minMs: 1000, maxMs: 30_000 };

  constructor(db: DB, src: DepositSource, log: Logger, secrets: string[] = []) {
    this.db = db;
    this.src = src;
    this.log = log;
    this.secrets = secrets;
  }

  status(): RecorderStatus {
    return { ...this.st };
  }

  /** INSERT OR IGNORE every parsable entry in one transaction; returns how many rows were new. */
  record(entries: StreamEntry[]): { inserted: number; skipped: number } {
    const stmt = this.db.prepare(
      `INSERT OR IGNORE INTO deposits (chain, tenant, txid, log_index, to_addr, from_addr, asset, contract, amount_raw, decimals, block, block_ts_ms, stream_id, recorded_at)
       VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?)`,
    );
    let inserted = 0;
    let skipped = 0;
    const at = now();
    this.db.exec('BEGIN');
    try {
      for (const e of entries) {
        const d = parseDeposit(e.fields);
        if (!d) {
          skipped++;
          continue;
        }
        inserted += Number(
          stmt.run(d.chain, d.tenant, d.txid, d.log_index, d.to_addr, d.from_addr, d.asset, d.contract, d.amount_raw, d.decimals, d.block, d.block_ts_ms, e.id, at).changes,
        );
      }
      this.db.exec('COMMIT');
    } catch (e) {
      this.db.exec('ROLLBACK');
      throw e;
    }
    if (skipped && Date.now() - this.skippedLogged > 60_000) {
      this.skippedLogged = Date.now();
      this.log.warn(`deposit recorder: ${skipped} entr${skipped === 1 ? 'y' : 'ies'} without network/tenant/txid/to acked and skipped`);
    }
    return { inserted, skipped };
  }

  /** Record then ack one batch (an entry is acked only after its row is committed). */
  async handle(entries: StreamEntry[]): Promise<void> {
    if (!entries.length) return;
    this.record(entries);
    await this.src.ack(entries.map((e) => e.id));
  }

  /** One connect cycle: group, own pending entries, then new ones until an error or stop. */
  async cycle(): Promise<void> {
    await this.src.ensureGroup();
    let cursor = '0';
    for (;;) {
      const batch = await this.src.read(cursor, READ_COUNT, null);
      if (!batch.length) break;
      await this.handle(batch);
      cursor = batch[batch.length - 1]!.id;
    }
    this.st = { ok: true, lastAt: now(), error: null };
    while (!this.stopped) {
      const batch = await this.src.read('>', READ_COUNT, BLOCK_MS);
      await this.handle(batch);
      this.st = { ok: true, lastAt: now(), error: null };
    }
  }

  start(): void {
    if (this.running) return;
    this.running = (async () => {
      let delay = this.backoff.minMs;
      while (!this.stopped) {
        try {
          await this.cycle();
        } catch (e) {
          if (this.stopped) break;
          const msg = scrub((e as Error).message, ...this.secrets).slice(0, 300);
          if (this.st.ok || this.st.error !== msg) this.log.warn(`deposit recorder: ${msg}; reconnecting in ${Math.round(delay / 1000)} s`);
          this.st = { ok: false, lastAt: this.st.lastAt, error: msg };
          await new Promise((r) => setTimeout(r, delay).unref?.());
          delay = Math.min(delay * 2, this.backoff.maxMs);
          continue;
        }
        delay = this.backoff.minMs;
      }
    })();
  }

  async stop(): Promise<void> {
    this.stopped = true;
    this.src.close();
    await this.running?.catch(() => {});
  }
}

// ── reads for the API ──
type DepositDbRow = {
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
};

export function depositPage(db: DB, tenant: string, q: { chain?: string | null; since?: string | null; before?: number | null; limit: number }): DepositPage {
  const where = ['tenant = ?'];
  const args: (string | number)[] = [tenant];
  if (q.chain) {
    where.push('chain = ?');
    args.push(q.chain);
  }
  if (q.since) {
    where.push('recorded_at >= ?');
    args.push(q.since);
  }
  if (q.before) {
    where.push('id < ?');
    args.push(q.before);
  }
  const rows = db.prepare(`SELECT * FROM deposits WHERE ${where.join(' AND ')} ORDER BY id DESC LIMIT ?`).all(...args, q.limit + 1) as DepositDbRow[];
  const more = rows.length > q.limit;
  const items: Deposit[] = rows.slice(0, q.limit).map((r) => ({
    id: r.id,
    chain: r.chain as Deposit['chain'],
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
  }));
  return { items, nextBefore: more ? items[items.length - 1]!.id : null };
}

export function depositCounts(db: DB, tenant: string, chain: string, nowMs = Date.now()): { d1: number; d7: number } {
  const d1 = new Date(nowMs - 86400_000).toISOString();
  const d7 = new Date(nowMs - 7 * 86400_000).toISOString();
  const r = db
    .prepare('SELECT SUM(CASE WHEN recorded_at >= ? THEN 1 ELSE 0 END) AS d1, COUNT(*) AS d7 FROM deposits WHERE tenant = ? AND chain = ? AND recorded_at >= ?')
    .get(d1, tenant, chain, d7) as { d1: number | null; d7: number };
  return { d1: r.d1 ?? 0, d7: r.d7 };
}
