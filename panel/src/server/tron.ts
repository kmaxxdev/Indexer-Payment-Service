// TRON node maintenance (docs/PLAN.md, "TRON node maintenance contract"): flag files, prune history,
// java-tron releases, TronGrid head. Parsers are pure; fetchers cache.

import { kvGet, kvSet, type DB } from './db.ts';
import type { PruneEvent, PruneState, Release } from '../shared/types.ts';

export const SNAPSHOT = '/snapshot';
export const FLAGS = ['.prune-requested', '.prune-running', '.prune-pending', '.prune-rollback'] as const;

export type PruneFlags = { state: PruneState; flags: string[]; pending: Record<string, string> | null };

/** From `ls -a /snapshot` output and the contents of .prune-pending (key=value lines). */
export function parsePruneFlags(ls: string, pendingText: string): PruneFlags {
  const names = new Set(ls.split(/\s+/).filter(Boolean));
  const flags = FLAGS.filter((f) => names.has(f)).map((f) => f.slice(1));
  let pending: Record<string, string> | null = null;
  if (names.has('.prune-pending')) {
    pending = {};
    for (const l of pendingText.split('\n')) {
      const m = /^([a-z_]+)=(.*)$/.exec(l.trim());
      if (m) pending[m[1]!] = m[2]!;
    }
  }
  const has = (f: string) => names.has(`.prune-${f}`);
  const state: PruneState = has('running')
    ? 'running'
    : has('rollback')
      ? 'rollback'
      : has('pending')
        ? 'pending'
        : has('requested')
          ? 'requested'
          : 'idle';
  return { state, flags, pending };
}

/** JSONL history → events, newest first; malformed lines are skipped. */
export function parseHistory(text: string, limit = 50): PruneEvent[] {
  const out: PruneEvent[] = [];
  for (const line of text.split('\n')) {
    const t = line.trim();
    if (!t) continue;
    try {
      const o = JSON.parse(t) as Record<string, unknown>;
      const num = (v: unknown) => (typeof v === 'number' && Number.isFinite(v) ? v : typeof v === 'string' && v !== '' && Number.isFinite(Number(v)) ? Number(v) : null);
      out.push({
        at: typeof o.at === 'string' ? o.at : '',
        event: typeof o.event === 'string' ? o.event : '?',
        db_gb: num(o.db_gb),
        free_gb: num(o.free_gb),
        detail: typeof o.detail === 'string' ? o.detail : '',
      });
    } catch {
      /* skip */
    }
  }
  return out.slice(-limit).reverse();
}

/** `df -Pk <path>` → bytes. */
export function parseDf(text: string): { totalBytes: number; usedBytes: number; freeBytes: number } | null {
  const lines = text.trim().split('\n');
  const last = lines.at(-1);
  if (!last || lines.length < 2) return null;
  const f = last.trim().split(/\s+/);
  const [total, used, avail] = [Number(f[1]), Number(f[2]), Number(f[3])];
  if (![total, used, avail].every(Number.isFinite)) return null;
  return { totalBytes: total * 1024, usedBytes: used * 1024, freeBytes: avail * 1024 };
}

/** `du -sk <path>` → bytes. */
export function parseDu(text: string): number | null {
  const n = Number(text.trim().split(/\s+/)[0]);
  return Number.isFinite(n) && text.trim() !== '' ? n * 1024 : null;
}

/** "GreatVoyage-v4.8.2.3" → "4.8.2.3"; "4.8.2.1" → "4.8.2.1". */
export function tagVersion(tag: string): string | null {
  const m = /(\d+(?:\.\d+)+)/.exec(tag);
  return m ? m[1]! : null;
}

export function compareVersions(a: string, b: string): number {
  const pa = a.split('.').map(Number);
  const pb = b.split('.').map(Number);
  for (let i = 0; i < Math.max(pa.length, pb.length); i++) {
    const d = (pa[i] ?? 0) - (pb[i] ?? 0);
    if (d !== 0) return d < 0 ? -1 : 1;
  }
  return 0;
}

export function isMandatory(body: string): boolean {
  return body.includes('Mandatory upgrade') && !/non-mandatory/i.test(body);
}

type GhRelease = { tag_name: string; name: string | null; published_at: string | null; body: string | null; html_url: string; draft: boolean; prerelease: boolean };

export function toReleases(gh: GhRelease[]): Release[] {
  return gh
    .filter((r) => !r.draft && !r.prerelease)
    .map((r) => ({
      tag: r.tag_name,
      version: tagVersion(r.tag_name) ?? r.tag_name,
      name: r.name,
      publishedAt: r.published_at,
      mandatory: isMandatory(r.body ?? ''),
      body: (r.body ?? '').slice(0, 20_000),
      url: r.html_url ?? null,
    }))
    .filter((r) => tagVersion(r.tag) !== null)
    .sort((a, b) => compareVersions(b.version, a.version));
}

/** Releases newer than `running`, newest first. */
export function newerReleases(all: Release[], running: string | null): Release[] {
  if (!running) return [];
  const v = tagVersion(running);
  if (!v) return [];
  return all.filter((r) => compareVersions(r.version, v) > 0);
}

export async function fetchJson(url: string, init: RequestInit = {}, timeoutMs = 10_000): Promise<unknown> {
  const res = await fetch(url, { ...init, signal: AbortSignal.timeout(timeoutMs) });
  if (!res.ok) throw new Error(`${new URL(url).host}: HTTP ${res.status}`);
  return res.json();
}

const RELEASES_URL = 'https://api.github.com/repos/tronprotocol/java-tron/releases?per_page=10';
const RELEASES_TTL_MS = 6 * 3600_000;
const RELEASES_KEY = 'gh:java-tron:releases';

export type ReleasesCache = { releases: Release[]; checkedAt: string | null; error: string | null };

/** java-tron releases, cached 6 h in kv (a failed fetch keeps the old list and retries in 10 min). */
export async function javaTronReleases(db: DB, force = false): Promise<ReleasesCache> {
  const cached = kvGet<{ releases: Release[]; checkedAt: string; error: string | null; nextAt: number }>(db, RELEASES_KEY);
  if (cached && !force && Date.now() < cached.value.nextAt) return cached.value;
  try {
    const gh = (await fetchJson(RELEASES_URL, { headers: { Accept: 'application/vnd.github+json', 'User-Agent': 'indexer-hub-panel' } })) as GhRelease[];
    if (!Array.isArray(gh)) throw new Error('unexpected GitHub answer');
    const v = { releases: toReleases(gh), checkedAt: new Date().toISOString(), error: null, nextAt: Date.now() + RELEASES_TTL_MS };
    kvSet(db, RELEASES_KEY, v);
    return v;
  } catch (e) {
    const v = {
      releases: cached?.value.releases ?? [],
      checkedAt: cached?.value.checkedAt ?? null,
      error: (e as Error).message,
      nextAt: Date.now() + 10 * 60_000,
    };
    kvSet(db, RELEASES_KEY, v);
    return v as ReleasesCache;
  }
}

let gridHead: { block: number | null; at: number } = { block: null, at: 0 };
let gridInflight: Promise<number | null> | null = null;

/** TronGrid's head block, cached 30 s. */
export async function tronGridHead(): Promise<number | null> {
  if (Date.now() - gridHead.at < 30_000) return gridHead.block;
  gridInflight ??= (async () => {
    try {
      const b = (await fetchJson('https://api.trongrid.io/wallet/getnowblock', { method: 'POST', headers: { 'Content-Type': 'application/json' }, body: '{}' }, 8000)) as any;
      const n = Number(b?.block_header?.raw_data?.number);
      gridHead = { block: Number.isFinite(n) && n > 0 ? n : null, at: Date.now() };
    } catch {
      gridHead = { block: gridHead.block, at: Date.now() - 20_000 }; // retry in ~10 s
    } finally {
      gridInflight = null;
    }
    return gridHead.block;
  })();
  return gridInflight;
}

/** Local node head from getnowblock. */
export function blockNumber(nowblock: any): number | null {
  const n = Number(nowblock?.block_header?.raw_data?.number);
  return Number.isFinite(n) && n > 0 ? n : null;
}

/** The parts of getnodeinfo worth showing (no peer list). */
export function nodeInfoSummary(info: any): Record<string, unknown> {
  return {
    codeVersion: info?.configNodeInfo?.codeVersion ?? null,
    versionNum: info?.configNodeInfo?.versionNum ?? null,
    block: info?.block ?? null,
    solidityBlock: info?.solidityBlock ?? null,
    beginSyncNum: info?.beginSyncNum ?? null,
    activeConnectCount: info?.activeConnectCount ?? null,
    passiveConnectCount: info?.passiveConnectCount ?? null,
    currentConnectCount: info?.currentConnectCount ?? null,
    totalFlow: info?.totalFlow ?? null,
    machine: info?.machineInfo
      ? {
          cpuCount: info.machineInfo.cpuCount ?? null,
          cpuRate: info.machineInfo.cpuRate ?? null,
          javaVersion: info.machineInfo.javaVersion ?? null,
          jvmTotalMemory: info.machineInfo.jvmTotalMemory ?? null,
          jvmFreeMemory: info.machineInfo.jvmFreeMemory ?? null,
          processCpuRate: info.machineInfo.processCpuRate ?? null,
        }
      : null,
  };
}
