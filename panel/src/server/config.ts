// Panel configuration from the environment. Invalid or missing required values refuse to start.

import path from 'node:path';
import { fileURLToPath } from 'node:url';
import { DEFAULT_TRUSTED_PROXIES, parseCidrList } from './net.ts';
import type { ChainId } from '../shared/types.ts';

export type Config = {
  masterKey: Buffer; // 32 bytes
  internalToken: string;
  dbPath: string;
  port: number;
  internalPort: number;
  host: string;
  webDir: string;
  insecureCookie: boolean;
  dockerSocket: string;
  edgeAdminSocket: string;
  /** The admin listen address written into the pushed Caddy config (as seen inside the edge). */
  edgeAdminListen: string;
  nodeHost: string | null;
  hooksHost: string | null;
  /** Explicit compose project, else null = detect from the panel's own container labels. */
  project: string | null;
  /** Env tokens: NODE_TOKEN and HUB_TOKEN_<NAME>. */
  envTokens: { envKey: string; name: string; value: string }[];
  /** CIDRs whose X-Forwarded-For is believed (panel client IP and the edge's trusted_proxies). */
  trustedProxies: string[];
  version: string;
  /** HUB_PUBLIC_HOST (e.g. hub.example.com): the public connect snippet; null = no public snippet. */
  publicHost: string | null;
  /** HUB_PRIVATE_ADDR (default 10.0.5.1): the address payments services reach the published ports on. */
  privateAddr: string;
  /** HUB_DRAGONFLY_URL: the shared Dragonfly as `default` (ACL admin, deposit recorder, dragonfly import). */
  dragonflyUrl: string;
  /** HUB_DEPOSITS_STREAM (default hub:deposits): the stream the recorder consumes. */
  depositsStream: string;
  /** Host ports the indexers are published on (<NAME>_INDEXER_PUBLISH_PORT, as in compose). */
  publishPorts: Record<ChainId, number>;
  /** DRAGONFLY_PUBLISH_PORT (default 21640). */
  dragonflyPublishPort: number;
  /** HUB_PANEL_UPSTREAM (default panel:8080): the panel's upstream on the edge's public server. */
  panelUpstream: string;
  /** EDGE_PRIVATE_PUBLISH_PORT (default 21000): the edge's private listener on HUB_PRIVATE_ADDR (connect snippets). */
  edgePrivatePort: number;
  /**
   * HUB_PANEL_MASK: the admin mask. Set = the panel lives under /<mask>/ on the public server only (the
   * edge strips the prefix; the panel writes the base into index.html and scopes its cookie to it) and
   * every request that matches no route answers the decoy. null = the panel at / (as before).
   */
  panelMask: string | null;
  /** HUB_MASK_DECOY: what "no route" answers with a mask, like Traefik: 503 "no available server" (default) or 404. */
  maskDecoy: 503 | 404;
  /** HUB_TELEGRAM_BOT_TOKEN + HUB_TELEGRAM_CHAT_ID: health alerts; null (off) unless both are set. */
  telegram: { token: string; chatId: string } | null;
};

/** First path segments the edge's system routes own (docs/PLAN.md "Edge v2"); a mask may not be one of them. */
export const RESERVED_SEGMENTS = ['v1', 'hooks', 'node', 'healthz'];
const MASK_RE = /^[A-Za-z0-9_-]{8,64}$/;

/** HUB_PANEL_MASK → the mask (one path segment, without slashes) or null; anything else refuses to start. */
export function parsePanelMask(raw: string | undefined): string | null {
  const v = raw?.trim() ?? '';
  if (!v) return null;
  if (!MASK_RE.test(v)) throw new ConfigError('HUB_PANEL_MASK must be one path segment of 8-64 characters A-Z a-z 0-9 _ - (e.g. openssl rand -hex 12), without slashes');
  if (RESERVED_SEGMENTS.includes(v.toLowerCase())) throw new ConfigError(`HUB_PANEL_MASK must not be a reserved path (${RESERVED_SEGMENTS.join(', ')})`);
  return v;
}

export function parseMaskDecoy(raw: string | undefined): 503 | 404 {
  const v = raw?.trim() ?? '';
  if (v === '' || v === '503') return 503;
  if (v === '404') return 404;
  throw new ConfigError(`HUB_MASK_DECOY must be 503 or 404, got ${JSON.stringify(raw)}`);
}

/** Published host ports per chain: env name and default (docs/PLAN.md, "v2 contract"). */
export const PUBLISH_PORTS: Record<ChainId, { env: string; port: number }> = {
  tron: { env: 'TRON_INDEXER_PUBLISH_PORT', port: 20040 },
  solana: { env: 'SOL_INDEXER_PUBLISH_PORT', port: 21041 },
  ton: { env: 'TON_INDEXER_PUBLISH_PORT', port: 21042 },
  ethereum: { env: 'ETHEREUM_INDEXER_PUBLISH_PORT', port: 21043 },
  bsc: { env: 'BSC_INDEXER_PUBLISH_PORT', port: 21044 },
  polygon: { env: 'POLYGON_INDEXER_PUBLISH_PORT', port: 21045 },
  base: { env: 'BASE_INDEXER_PUBLISH_PORT', port: 21046 },
  arbitrum: { env: 'ARBITRUM_INDEXER_PUBLISH_PORT', port: 21047 },
  optimism: { env: 'OPTIMISM_INDEXER_PUBLISH_PORT', port: 21048 },
};

export function dragonflyUrlFromEnv(env: NodeJS.ProcessEnv): string {
  const explicit = env.HUB_DRAGONFLY_URL?.trim();
  if (explicit) return explicit;
  const pw = env.HUB_DRAGONFLY_PASSWORD?.trim();
  return pw ? `redis://default:${encodeURIComponent(pw)}@dragonfly:6379` : 'redis://dragonfly:6379';
}

export class ConfigError extends Error {}

/** The app root: <app>/dist/server/config.js or <app>/src/server/config.ts → <app>. */
export function appRoot(): string {
  return path.resolve(path.dirname(fileURLToPath(import.meta.url)), '..', '..');
}

function int(env: NodeJS.ProcessEnv, key: string, def: number): number {
  const raw = env[key];
  if (raw === undefined || raw === '') return def;
  const n = Number(raw);
  if (!Number.isInteger(n) || n <= 0 || n > 65535) throw new ConfigError(`${key} must be a port number, got ${JSON.stringify(raw)}`);
  return n;
}

export function parseMasterKey(raw: string | undefined): Buffer {
  if (!raw) throw new ConfigError('HUB_MASTER_KEY is required (64 hex characters: openssl rand -hex 32)');
  const v = raw.trim();
  if (!/^[0-9a-fA-F]{64}$/.test(v)) throw new ConfigError('HUB_MASTER_KEY must be exactly 64 hex characters (32 bytes)');
  return Buffer.from(v, 'hex');
}

export function envTokens(env: NodeJS.ProcessEnv): Config['envTokens'] {
  const out: Config['envTokens'] = [];
  const node = env.NODE_TOKEN?.trim();
  if (node) out.push({ envKey: 'NODE_TOKEN', name: 'node', value: node });
  for (const [k, v] of Object.entries(env)) {
    const m = /^HUB_TOKEN_([A-Z0-9_]+)$/.exec(k);
    if (!m || !v?.trim()) continue;
    out.push({ envKey: k, name: m[1]!.toLowerCase(), value: v.trim() });
  }
  return out.sort((a, b) => a.envKey.localeCompare(b.envKey));
}

export function dbPathFromEnv(env: NodeJS.ProcessEnv = process.env): string {
  return env.HUB_DB_PATH || '/data/hub.db';
}

export function loadConfig(env: NodeJS.ProcessEnv = process.env, version = '0.0.0'): Config {
  const masterKey = parseMasterKey(env.HUB_MASTER_KEY);
  const internalToken = env.HUB_INTERNAL_TOKEN?.trim() ?? '';
  if (!internalToken) throw new ConfigError('HUB_INTERNAL_TOKEN is required');
  if (internalToken.length < 16) throw new ConfigError('HUB_INTERNAL_TOKEN must be at least 16 characters');
  const edgeAdminSocket = env.HUB_EDGE_ADMIN_SOCKET || '/run/edge/admin.sock';
  const host = (v: string | undefined) => (v?.trim() ? v.trim().toLowerCase() : null);
  return {
    masterKey,
    internalToken,
    dbPath: dbPathFromEnv(env),
    port: int(env, 'HUB_PORT', 8080),
    internalPort: int(env, 'HUB_INTERNAL_PORT', 8081),
    host: env.HUB_LISTEN_HOST || '0.0.0.0',
    webDir: env.HUB_WEB_DIR || path.join(appRoot(), 'web', 'dist'),
    insecureCookie: env.HUB_INSECURE_COOKIE === '1' || env.HUB_INSECURE_COOKIE === 'true',
    dockerSocket: env.DOCKER_SOCKET || '/var/run/docker.sock',
    edgeAdminSocket,
    edgeAdminListen: env.HUB_EDGE_ADMIN_LISTEN || 'unix//run/edge/admin.sock',
    nodeHost: host(env.HUB_NODE_HOST),
    hooksHost: host(env.HUB_HOOKS_HOST),
    project: env.HUB_PROJECT?.trim() || null,
    envTokens: envTokens(env),
    trustedProxies: (() => {
      try {
        return parseCidrList(env.HUB_TRUSTED_PROXIES, DEFAULT_TRUSTED_PROXIES);
      } catch (e) {
        throw new ConfigError(`HUB_TRUSTED_PROXIES: ${(e as Error).message}`);
      }
    })(),
    version,
    publicHost: host(env.HUB_PUBLIC_HOST)?.replace(/^https?:\/\//, '').replace(/\/+$/, '') || null,
    privateAddr: env.HUB_PRIVATE_ADDR?.trim() || '10.0.5.1',
    dragonflyUrl: dragonflyUrlFromEnv(env),
    telegram: env.HUB_TELEGRAM_BOT_TOKEN?.trim() && env.HUB_TELEGRAM_CHAT_ID?.trim() ? { token: env.HUB_TELEGRAM_BOT_TOKEN.trim(), chatId: env.HUB_TELEGRAM_CHAT_ID.trim() } : null,
    depositsStream: env.HUB_DEPOSITS_STREAM?.trim() || 'hub:deposits',
    publishPorts: Object.fromEntries(Object.entries(PUBLISH_PORTS).map(([c, p]) => [c, int(env, p.env, p.port)])) as Record<ChainId, number>,
    dragonflyPublishPort: int(env, 'DRAGONFLY_PUBLISH_PORT', 21640),
    panelUpstream: env.HUB_PANEL_UPSTREAM?.trim() || 'panel:8080',
    edgePrivatePort: int(env, 'EDGE_PRIVATE_PUBLISH_PORT', 21000),
    panelMask: parsePanelMask(env.HUB_PANEL_MASK),
    maskDecoy: parseMaskDecoy(env.HUB_MASK_DECOY),
  };
}
