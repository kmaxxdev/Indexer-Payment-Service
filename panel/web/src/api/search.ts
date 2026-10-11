// GET /api/search and GET /api/deposits/:chain/:txid. Owned by the search/trace pages.
// Types mirror panel/src/shared/types.ts (v2 contract); every response is normalised.
import { type ChainId, type Deposit, enc, isObj, list, normDeposit, request, str } from '../api';
import { isChain } from '../chains';

export type SearchHit = { kind: 'deposit' | 'wallet' | 'project'; project: string | null; chain: ChainId | null; title: string; detail: string; href: string; deposit?: Deposit };
export type SearchResult = { q: string; hits: SearchHit[] };

export type StageKey = 'block' | 'detected' | 'published' | 'read' | 'credited';
export type StageState = 'done' | 'pending' | 'failed' | 'unknown';
export type TraceStage = { key: StageKey; state: StageState; at: string | null; detail: string };
export type DepositTrace = { deposit: Deposit; project: string; stages: TraceStage[]; verdict: string; verdictLevel: 'ok' | 'delay' | 'risk' };

export const STAGE_KEYS: readonly StageKey[] = ['block', 'detected', 'published', 'read', 'credited'];

const oneOf = <T extends string>(v: unknown, all: readonly T[], d: T): T => (all.includes(v as T) ? (v as T) : d);
const o = (v: unknown) => (isObj(v) ? v : {});

/** In-app link to the trace view of one deposit. */
export const traceHref = (chain: ChainId, txid: string, q?: string) => `/search?chain=${chain}&txid=${enc(txid)}${q ? `&q=${enc(q)}` : ''}`;

function normHit(v: unknown, i: number): SearchHit | null {
  const h = o(v);
  const kind = oneOf(h.kind, ['deposit', 'wallet', 'project'] as const, 'project');
  const chain = isChain(h.chain) ? h.chain : null;
  const deposit = isObj(h.deposit) ? normDeposit(h.deposit, i) : undefined;
  const hit: SearchHit = { kind, project: str(h.project), chain, title: str(h.title) ?? '', detail: str(h.detail) ?? '', href: str(h.href) ?? '', deposit };
  // Deposits open the trace inside the search page (the server's /deposits/... is an API-shaped path).
  if (kind === 'deposit') {
    const c = deposit?.chain ?? chain;
    const tx = deposit?.txid || '';
    if (!c || !tx) return null;
    hit.href = traceHref(c, tx);
  }
  return hit;
}

export async function search(q: string): Promise<SearchResult> {
  const r = o(await request('GET', `/api/search?q=${enc(q)}`));
  const hits: SearchHit[] = [];
  list(r.hits, 'hits').forEach((x, i) => {
    const h = normHit(x, i);
    if (h) hits.push(h);
  });
  return { q: str(r.q) ?? q, hits };
}

export async function depositTrace(chain: ChainId, txid: string): Promise<DepositTrace> {
  const r = o(await request('GET', `/api/deposits/${enc(chain)}/${enc(txid)}`));
  const byKey = new Map<StageKey, TraceStage>();
  for (const x of list(r.stages, 'stages')) {
    const s = o(x);
    if (!STAGE_KEYS.includes(s.key as StageKey)) continue;
    byKey.set(s.key as StageKey, { key: s.key as StageKey, state: oneOf(s.state, ['done', 'pending', 'failed', 'unknown'] as const, 'unknown'), at: str(s.at), detail: str(s.detail) ?? '' });
  }
  // Always five stages in pipeline order, so the timeline never has holes.
  const stages = STAGE_KEYS.map((key) => byKey.get(key) ?? { key, state: 'unknown' as const, at: null, detail: '' });
  const deposit = normDeposit(r.deposit, 0);
  if (!deposit.chain) deposit.chain = chain;
  if (!deposit.txid) deposit.txid = txid;
  return {
    deposit,
    project: str(r.project) ?? deposit.tenant,
    stages,
    verdict: str(r.verdict) ?? '',
    verdictLevel: oneOf(r.verdictLevel, ['ok', 'delay', 'risk'] as const, 'delay'),
  };
}
