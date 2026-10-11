// Extra project endpoints (delivery). Owned by the projects pages.
// Convention: import { request, enc, isObj, str, num, list } from '../api' and normalise every response.
import { enc, isObj, list, num, pick, request, str } from '../api';
import { type ChainId, isChain } from '../chains';
import type { ReaderState } from './health';

export type StreamReader = { name: string; pending: number; idleMs: number };
export type DeliveryChain = {
  chain: ChainId;
  stream: string;
  detected24h: number;
  pending: number;
  oldestPendingMs: number | null;
  state: ReaderState;
  readers: StreamReader[];
  credited24h: number | null;
  ignored24h: number | null;
  watched: number | null;
  inDb: number | null;
};
export type NotCredited = { chain: ChainId; txid: string; logIndex: number; to: string; asset: string; amountRaw: string; decimals: number; detectedAt: string; reason: string };
export type Delivery = { chains: DeliveryChain[]; notCredited: NotCredited[]; creditCheck: 'ok' | 'no_table' | 'error' | 'off'; creditError: string | null };

const STATES: ReaderState[] = ['ok', 'stalled', 'no_reader', 'unknown'];
const readerState = (v: unknown): ReaderState => (STATES.includes(v as ReaderState) ? (v as ReaderState) : 'unknown');

function normChain(v: unknown): DeliveryChain | null {
  const o = isObj(v) ? v : {};
  if (!isChain(o.chain)) return null;
  return {
    chain: o.chain,
    stream: str(o.stream) ?? '',
    detected24h: num(o.detected24h) ?? 0,
    pending: num(o.pending) ?? 0,
    oldestPendingMs: num(o.oldestPendingMs),
    state: readerState(o.state),
    readers: list(o.readers).map((r) => {
      const x = isObj(r) ? r : {};
      return { name: str(x.name) ?? '?', pending: num(x.pending) ?? 0, idleMs: num(x.idleMs) ?? 0 };
    }),
    credited24h: num(o.credited24h),
    ignored24h: num(o.ignored24h),
    watched: num(o.watched),
    inDb: num(pick(o, 'inDb', 'in_db')),
  };
}

function normNotCredited(v: unknown): NotCredited | null {
  const o = isObj(v) ? v : {};
  if (!isChain(o.chain) || !str(o.txid)) return null;
  return {
    chain: o.chain,
    txid: str(o.txid)!,
    logIndex: num(o.logIndex) ?? 0,
    to: str(o.to) ?? '',
    asset: str(o.asset) ?? '',
    amountRaw: str(o.amountRaw) ?? String(num(o.amountRaw) ?? ''),
    decimals: num(o.decimals) ?? 0,
    detectedAt: str(o.detectedAt) ?? '',
    reason: str(o.reason) ?? '',
  };
}

export async function getDelivery(slug: string): Promise<Delivery> {
  const r = await request<unknown>('GET', `/projects/${enc(slug)}/delivery`);
  const o = isObj(r) ? r : {};
  const cc = str(o.creditCheck);
  return {
    chains: list(o.chains).map(normChain).filter((x): x is DeliveryChain => x !== null),
    notCredited: list(o.notCredited).map(normNotCredited).filter((x): x is NotCredited => x !== null),
    creditCheck: cc === 'ok' || cc === 'no_table' || cc === 'error' || cc === 'off' ? cc : 'off',
    creditError: str(o.creditError),
  };
}
