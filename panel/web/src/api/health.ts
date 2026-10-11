// GET /api/health (docs/PLAN.md, v2 contract; types mirror panel/src/shared/types.ts).
import { type ChainId, isObj, list, num, request, str } from '../api';
import { isChain } from '../chains';

export type Severity = 'risk' | 'delay' | 'info';
export type Problem = { id: string; severity: Severity; title: string; detail: string; since: string | null; href: string | null };
export type PipelineRow = {
  chain: ChainId;
  component: string;
  enabled: boolean;
  running: boolean;
  provider: string | null;
  source: string;
  lastEventAt: string | null;
  behindSec: number | null;
  published24h: number;
  readers: { total: number; ok: number; stalled: number };
};
export type ReaderState = 'ok' | 'stalled' | 'no_reader' | 'unknown';
export type ProjectHealth = {
  slug: string;
  name: string;
  enabled: boolean;
  chains: ChainId[];
  readers: { state: ReaderState; pending: number; oldestPendingMs: number | null; detail: string };
  detected24h: number;
  credited24h: number | null;
  notCredited: number | null;
  lastDepositAt: string | null;
};
export type CapacityRow = { id: string; name: string; used: number | null; total: number | null; unit: string; note: string; level: 'ok' | 'warn' | 'risk' };
export type Health = { verdict: 'ok' | 'degraded' | 'at_risk'; checkedAt: string; problems: Problem[]; pipeline: PipelineRow[]; projects: ProjectHealth[]; capacity: CapacityRow[] };

const oneOf = <T extends string>(v: unknown, all: readonly T[], d: T): T => (all.includes(v as T) ? (v as T) : d);
const o = (v: unknown) => (isObj(v) ? v : {});

function normProblem(v: unknown, i: number): Problem {
  const p = o(v);
  return {
    id: str(p.id) ?? String(i),
    severity: oneOf(p.severity, ['risk', 'delay', 'info'] as const, 'info'),
    title: str(p.title) ?? '',
    detail: str(p.detail) ?? '',
    since: str(p.since),
    href: str(p.href),
  };
}

function normPipeline(v: unknown): PipelineRow | null {
  const p = o(v);
  if (!isChain(p.chain)) return null;
  const r = o(p.readers);
  return {
    chain: p.chain,
    component: str(p.component) ?? '',
    enabled: p.enabled === true,
    running: p.running === true,
    provider: str(p.provider),
    source: str(p.source) ?? '',
    lastEventAt: str(p.lastEventAt),
    behindSec: num(p.behindSec),
    published24h: num(p.published24h) ?? 0,
    readers: { total: num(r.total) ?? 0, ok: num(r.ok) ?? 0, stalled: num(r.stalled) ?? 0 },
  };
}

function normProject(v: unknown): ProjectHealth {
  const p = o(v);
  const r = o(p.readers);
  return {
    slug: str(p.slug) ?? '?',
    name: str(p.name) ?? str(p.slug) ?? '?',
    enabled: p.enabled !== false,
    chains: list(p.chains).filter(isChain),
    readers: {
      state: oneOf(r.state, ['ok', 'stalled', 'no_reader', 'unknown'] as const, 'unknown'),
      pending: num(r.pending) ?? 0,
      oldestPendingMs: num(r.oldestPendingMs),
      detail: str(r.detail) ?? '',
    },
    detected24h: num(p.detected24h) ?? 0,
    credited24h: num(p.credited24h),
    notCredited: num(p.notCredited),
    lastDepositAt: str(p.lastDepositAt),
  };
}

function normCapacity(v: unknown, i: number): CapacityRow {
  const c = o(v);
  return {
    id: str(c.id) ?? String(i),
    name: str(c.name) ?? '',
    used: num(c.used),
    total: num(c.total),
    unit: str(c.unit) ?? '',
    note: str(c.note) ?? '',
    level: oneOf(c.level, ['ok', 'warn', 'risk'] as const, 'ok'),
  };
}

export function normHealth(v: unknown): Health {
  const h = o(v);
  return {
    verdict: oneOf(h.verdict, ['ok', 'degraded', 'at_risk'] as const, 'ok'),
    checkedAt: str(h.checkedAt) ?? new Date().toISOString(),
    problems: list(h.problems).map(normProblem),
    pipeline: list(h.pipeline)
      .map(normPipeline)
      .filter((x): x is PipelineRow => x !== null),
    projects: list(h.projects).map(normProject),
    capacity: list(h.capacity).map(normCapacity),
  };
}

export async function getHealth(): Promise<Health> {
  return normHealth(await request('GET', '/health'));
}
