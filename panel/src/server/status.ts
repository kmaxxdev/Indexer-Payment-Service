// Status JSON → a one-line health summary ({ok, summary}). Pure.

export type Health = { ok: boolean; summary: string };

const n = (v: unknown): number | null => (typeof v === 'number' && Number.isFinite(v) ? v : null);

export function ago(ms: number, nowMs = Date.now()): string {
  const s = Math.max(0, Math.round((nowMs - ms) / 1000));
  if (s < 90) return `${s}s ago`;
  if (s < 5400) return `${Math.round(s / 60)}m ago`;
  if (s < 172800) return `${Math.round(s / 3600)}h ago`;
  return `${Math.round(s / 86400)}d ago`;
}

/** Indexer /status (tron, evm: head/lag; sol, ton: watched/provider). */
export function summarizeIndexer(s: any, nowMs = Date.now()): Health {
  if (!s || typeof s !== 'object') return { ok: false, summary: 'no status' };
  const parts: string[] = [];
  const head = n(s.head_block);
  if (head !== null || 'lag' in s) {
    parts.push(head ? `head ${head}` : 'head unknown');
    const lag = n(s.lag);
    if (lag !== null) parts.push(`lag ${lag}`);
    if (s.paused === true) parts.push('paused');
  } else {
    const w = n(s.watched);
    if (w !== null) parts.push(`watched ${w}`);
    const pending = n(s.provider?.pending);
    if (pending) parts.push(`pending ${pending}`);
    const last = n(s.last_event_at);
    if (last) parts.push(`last event ${ago(last, nowMs)}`);
    if (typeof s.provider?.last_error === 'string' && s.provider.last_error) parts.push(`provider error: ${String(s.provider.last_error).slice(0, 120)}`);
  }
  if (s.healthy === false) {
    const why = typeof s.unhealthy_reason === 'string' ? s.unhealthy_reason : 'unhealthy';
    return { ok: false, summary: [why, ...parts].join(', ') };
  }
  if (s.provider && s.provider.enabled === false) parts.push('provider off');
  return { ok: true, summary: parts.join(', ') || 'ok' };
}

export const NODE_MAX_LAG = 40;

export function summarizeTronNode(head: number | null, gridHead: number | null): Health {
  if (head === null) return { ok: false, summary: 'no head block (starting or syncing)' };
  if (gridHead === null) return { ok: true, summary: `head ${head}` };
  const lag = Math.max(0, gridHead - head);
  return lag > NODE_MAX_LAG ? { ok: false, summary: `syncing: head ${head}, lag ${lag}` } : { ok: true, summary: `head ${head}, lag ${lag}` };
}

export function summarizeObserver(healthOk: boolean, stats: any): Health {
  const parts = [healthOk ? 'healthy' : 'unhealthy'];
  const up = n(stats?.uptimeSec);
  if (up !== null) parts.push(`up ${ago(Date.now() - up * 1000).replace(' ago', '')}`);
  const errs = n(stats?.errorsSinceStart);
  if (errs !== null) parts.push(`errors ${errs}`);
  return { ok: healthOk, summary: parts.join(', ') };
}
