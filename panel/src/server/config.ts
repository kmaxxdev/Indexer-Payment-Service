// Panel configuration from the environment. Invalid or missing required values refuse to start.

import path from 'node:path';
import { fileURLToPath } from 'node:url';
import { DEFAULT_TRUSTED_PROXIES, parseCidrList } from './net.ts';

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
};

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
  };
}
