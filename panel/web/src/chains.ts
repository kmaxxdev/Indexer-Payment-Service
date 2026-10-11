// The nine chains of the v2 contract (docs/PLAN.md, "v2 contract"): ids, indexer components, explorers
// and the per-chain defaults the panel uses for new project chains.

export const CHAINS = ['tron', 'solana', 'ton', 'ethereum', 'bsc', 'polygon', 'base', 'arbitrum', 'optimism'] as const;
export type ChainId = (typeof CHAINS)[number];

export const isChain = (v: unknown): v is ChainId => typeof v === 'string' && (CHAINS as readonly string[]).includes(v);

type Meta = {
  label: string;
  component: string;
  /** badge colour class (styles.css) */
  badge: string;
  addr: (a: string) => string;
  tx: (t: string) => string;
};

const evm = (host: string) => ({ addr: (a: string) => `https://${host}/address/${a}`, tx: (t: string) => `https://${host}/tx/${t}` });

export const CHAIN_META: Record<ChainId, Meta> = {
  tron: { label: 'TRON', component: 'tron-indexer', badge: 'badge-red', addr: (a) => `https://tronscan.org/#/address/${a}`, tx: (t) => `https://tronscan.org/#/transaction/${t}` },
  solana: { label: 'Solana', component: 'sol-indexer', badge: 'badge-violet', addr: (a) => `https://solscan.io/account/${a}`, tx: (t) => `https://solscan.io/tx/${t}` },
  ton: { label: 'TON', component: 'ton-indexer', badge: 'badge-blue', addr: (a) => `https://tonviewer.com/${a}`, tx: (t) => `https://tonviewer.com/transaction/${t}` },
  ethereum: { label: 'Ethereum', component: 'ethereum-indexer', badge: 'badge-grey', ...evm('etherscan.io') },
  bsc: { label: 'BNB Chain', component: 'bsc-indexer', badge: 'badge-amber', ...evm('bscscan.com') },
  polygon: { label: 'Polygon', component: 'polygon-indexer', badge: 'badge-violet', ...evm('polygonscan.com') },
  base: { label: 'Base', component: 'base-indexer', badge: 'badge-blue', ...evm('basescan.org') },
  arbitrum: { label: 'Arbitrum', component: 'arbitrum-indexer', badge: 'badge-blue', ...evm('arbiscan.io') },
  optimism: { label: 'Optimism', component: 'optimism-indexer', badge: 'badge-red', ...evm('optimistic.etherscan.io') },
};

export const defaultSql = (c: ChainId) => `SELECT address FROM deposit_address WHERE network='${c}' AND status='ACTIVE'`;
export const defaultWalletsSql = (c: ChainId) => `SELECT address, "createdAt" AS created_at, label, status FROM deposit_address WHERE network='${c}'`;
export const defaultServiceSql = (c: ChainId) => `SELECT "type", address FROM service_wallet WHERE network='${c}'`;
export const defaultStream = (c: ChainId, slug: string) => `${c}:deposits:${slug}`;

/** Project slug (= tenant name, stream suffix, Dragonfly ACL user). */
export const SLUG_RE = /^[a-z][a-z0-9]{1,31}$/;

const NNBSP = ' ';

/**
 * Scale an integer amount string by `decimals` without going through floats: "1234500000", 6 → "1 234.5".
 * Trailing zeros of the fraction are dropped; `decimals` null or a non-integer input → the raw string.
 */
export function formatUnits(raw: string, decimals: number | null, sep = '.'): string {
  const m = /^(-?)0*(\d+)$/.exec(raw.trim());
  if (!m || decimals === null || !Number.isInteger(decimals) || decimals < 0 || decimals > 255) return raw;
  const neg = m[1] === '-';
  const digits = m[2];
  const padded = digits.padStart(decimals + 1, '0');
  const int = padded.slice(0, padded.length - decimals) || '0';
  const frac = decimals ? padded.slice(padded.length - decimals).replace(/0+$/, '') : '';
  const intFmt = int.replace(/^0+(?=\d)/, '').replace(/\B(?=(\d{3})+(?!\d))/g, NNBSP);
  const out = frac ? `${intFmt}${sep}${frac}` : intFmt;
  return neg && out !== '0' ? `−${out}` : out;
}

/** "TXyz…abcd" for long addresses / hashes. */
export function shortHash(s: string, head = 6, tail = 4): string {
  return s.length > head + tail + 1 ? `${s.slice(0, head)}…${s.slice(-tail)}` : s;
}
