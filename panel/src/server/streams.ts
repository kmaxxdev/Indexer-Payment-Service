// Read-only stream and memory inspection of the shared Dragonfly (as `default`): the project streams'
// consumer groups (who reads <chain>:deposits:<slug>, how far behind) and INFO memory for capacity.

import type { Redis } from 'ioredis';
import { redisClient, scrub } from './dragonfly.ts';
import type { Logger } from './log.ts';

export type GroupInfo = { name: string; consumers: number; pending: number; lastDeliveredId: string; lag: number | null };
export type ConsumerInfo = { name: string; pending: number; idleMs: number };
export type StreamReaders = {
  /** null = the stream could not be inspected (Dragonfly down, error) */
  groups: (GroupInfo & { consumerList: ConsumerInfo[]; oldestPendingIdleMs: number | null })[] | null;
  /** XLEN; 0 when the stream does not exist */
  length: number;
  error: string | null;
};

/** What the health service needs from Dragonfly (a fake implements it in tests). */
export interface StreamInspector {
  readers(stream: string): Promise<StreamReaders>;
  /** INFO memory: used_memory and maxmemory (null = unlimited/unknown). */
  memory(): Promise<{ used: number; max: number | null }>;
}

/** A flat [k, v, k, v] reply → a map. */
function kv(raw: unknown): Map<string, unknown> {
  const m = new Map<string, unknown>();
  if (Array.isArray(raw)) for (let i = 0; i + 1 < raw.length; i += 2) m.set(String(raw[i]), raw[i + 1]);
  return m;
}

const num = (v: unknown): number | null => {
  const n = typeof v === 'number' ? v : typeof v === 'string' && v !== '' ? Number(v) : NaN;
  return Number.isFinite(n) ? n : null;
};

/** "1700000000000-3" → 1700000000000 (null for "0-0" or junk). */
export function streamIdMs(id: string | null | undefined): number | null {
  const ms = Number(String(id ?? '').split('-')[0]);
  return Number.isFinite(ms) && ms > 0 ? ms : null;
}

export class StreamAdmin implements StreamInspector {
  private readonly url: string;
  private readonly log: Logger;
  private client: Redis | null = null;

  constructor(url: string, log: Logger) {
    this.url = url;
    this.log = log;
  }

  private async conn(): Promise<Redis> {
    if (!this.client) this.client = redisClient(this.url, this.log, 'dragonfly streams', { commandTimeoutMs: 5000, connectTimeoutMs: 3000 });
    if (this.client.status === 'wait' || this.client.status === 'end') await this.client.connect().catch(() => {});
    return this.client;
  }

  async readers(stream: string): Promise<StreamReaders> {
    try {
      const r = await this.conn();
      const length = Number(await r.call('XLEN', stream)) || 0;
      if (length === 0) {
        // a missing stream has no groups; XINFO GROUPS would fail with "no such key"
        const exists = Number(await r.call('EXISTS', stream)) > 0;
        if (!exists) return { groups: [], length: 0, error: null };
      }
      const raw = (await r.call('XINFO', 'GROUPS', stream)) as unknown[];
      const groups: NonNullable<StreamReaders['groups']> = [];
      for (const g of raw ?? []) {
        const m = kv(g);
        const name = String(m.get('name') ?? '');
        const info: GroupInfo = {
          name,
          consumers: num(m.get('consumers')) ?? 0,
          pending: num(m.get('pending')) ?? 0,
          lastDeliveredId: String(m.get('last-delivered-id') ?? '0-0'),
          lag: num(m.get('lag')),
        };
        const consumerList: ConsumerInfo[] = [];
        try {
          for (const c of ((await r.call('XINFO', 'CONSUMERS', stream, name)) as unknown[]) ?? []) {
            const cm = kv(c);
            consumerList.push({ name: String(cm.get('name') ?? ''), pending: num(cm.get('pending')) ?? 0, idleMs: num(cm.get('idle')) ?? 0 });
          }
        } catch {
          /* consumers unknown */
        }
        let oldestPendingIdleMs: number | null = null;
        if (info.pending > 0) {
          try {
            const p = (await r.call('XPENDING', stream, name, '-', '+', '1')) as unknown[][];
            oldestPendingIdleMs = num(p?.[0]?.[2]);
          } catch {
            /* the extended form is not supported: fall back below */
          }
          if (oldestPendingIdleMs === null) {
            try {
              const s = (await r.call('XPENDING', stream, name)) as unknown[];
              const ms = streamIdMs(String(s?.[1] ?? ''));
              oldestPendingIdleMs = ms ? Math.max(0, Date.now() - ms) : null;
            } catch {
              /* unknown */
            }
          }
        }
        groups.push({ ...info, consumerList, oldestPendingIdleMs });
      }
      return { groups, length, error: null };
    } catch (e) {
      return { groups: null, length: 0, error: scrub((e as Error).message, this.url).slice(0, 200) };
    }
  }

  async memory(): Promise<{ used: number; max: number | null }> {
    const r = await this.conn();
    const text = String(await r.call('INFO', 'memory'));
    const field = (k: string) => num(new RegExp(`^${k}:(\\d+)`, 'm').exec(text)?.[1]);
    const max = field('maxmemory');
    return { used: field('used_memory') ?? 0, max: max && max > 0 ? max : null };
  }

  close(): void {
    this.client?.disconnect();
    this.client = null;
  }
}
