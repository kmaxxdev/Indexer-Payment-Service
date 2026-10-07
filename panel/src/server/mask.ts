// Which env keys are secret, and how secret values are shown.

const SECRET_SUFFIX = /(KEY|TOKEN|SECRET|PASSWORD|PASS)$/;
const SECRET_KEYS = new Set([
  'EVM_RPC_URLS',
  'HELIUS_RPC_URL',
  'HELIUS_WS_URL',
  'DATABASE_URL',
  'DRAGONFLY_URL',
  'CLICKHOUSE_URL',
  'CLICKHOUSE_MIGRATION_URL',
  'RABBIT_URL',
]);

export function isSecretKey(key: string): boolean {
  return SECRET_SUFFIX.test(key) || SECRET_KEYS.has(key) || key.endsWith('_DATABASE_URL') || key.endsWith('_DRAGONFLY_URL');
}

export const MASK = '••••';

/** `••••` + the last 4 characters; values of 8 characters or fewer show no characters at all. */
export function maskValue(v: string): string;
export function maskValue(v: string | null): string | null;
export function maskValue(v: string | null): string | null {
  if (v === null) return null;
  if (v === '') return '';
  return v.length <= 8 ? MASK : MASK + v.slice(-4);
}

export function maskIf(secret: boolean, v: string | null): string | null {
  return secret ? maskValue(v) : v;
}

export function isMasked(v: string): boolean {
  return v.startsWith(MASK);
}
