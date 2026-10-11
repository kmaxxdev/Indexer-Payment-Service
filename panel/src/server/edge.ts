// The edge (Caddy) configuration: built from routes + tokens, pushed to the admin API over the
// shared unix socket (POST /load). docs/PLAN.md, "Edge (Caddy) contract".

import http from 'node:http';
import { createHash } from 'node:crypto';
import { DEFAULT_TRUSTED_PROXIES } from './net.ts';

export type EdgeRoute = {
  id: string;
  host: string;
  path_prefix: string;
  strip_prefix: boolean;
  /** Strip this instead of the whole path_prefix (system routes: /v1/<chain>/watch strips /v1/<chain>). */
  strip_path?: string;
  upstream: string;
  auth: 'none' | 'token';
  auth_header: string;
  token_ids: string[];
  allow_ips: string[];
  enabled: boolean;
};

export const TRUSTED_PROXIES = DEFAULT_TRUSTED_PROXIES;

/** "service:port" → dial "service:port"; "http(s)://host:port" → dial + tls flag. */
export function parseUpstream(u: string): { dial: string; tls: boolean } {
  const m = /^(https?):\/\/([^/?#]+)\/?$/.exec(u.trim());
  if (m) {
    const tls = m[1] === 'https';
    const hostPort = m[2]!;
    const hasPort = /:\d+$/.test(hostPort) && !hostPort.endsWith(']');
    return { dial: hasPort ? hostPort : `${hostPort}:${tls ? 443 : 80}`, tls };
  }
  return { dial: u.trim(), tls: false };
}

function sortRoutes(routes: EdgeRoute[]): EdgeRoute[] {
  // longest prefix first; with the same prefix, a route bound to a host before a catch-all host
  return [...routes].sort(
    (a, b) =>
      b.path_prefix.length - a.path_prefix.length ||
      (b.host ? 1 : 0) - (a.host ? 1 : 0) ||
      a.host.toLowerCase().localeCompare(b.host.toLowerCase()) ||
      a.path_prefix.toLowerCase().localeCompare(b.path_prefix.toLowerCase()) ||
      a.id.localeCompare(b.id),
  );
}

function stripPrefixOf(prefix: string): string {
  return prefix.replace(/\/+$/, '');
}

/** Caddy's header matcher treats a leading/trailing * as a wildcard and {…} as a placeholder. */
export function usableToken(v: string): boolean {
  return !v.startsWith('*') && !v.endsWith('*') && !/[{}]/.test(v) && v.length >= 8;
}

export type BuildOptions = {
  adminListen: string;
  publicListen?: string;
  privateListen?: string;
  trustedProxies?: string[];
  /** Generated routes (any host) placed after the host-bound user routes. */
  system?: EdgeRoute[];
  /** The public server's catch-all (the panel UI + /api); null = none. */
  panelUpstream?: string | null;
};

function compileRoute(r: EdgeRoute, tokenValues: Map<string, string>): Record<string, unknown> {
  const match: Record<string, unknown> = {};
  if (r.host) match.host = [r.host.toLowerCase()];
  if (r.path_prefix && r.path_prefix !== '/') match.path = [`${r.path_prefix}*`];
  const sub: unknown[] = [];
  if (r.allow_ips.length) {
    sub.push({
      match: [{ not: [{ client_ip: { ranges: r.allow_ips } }] }],
      handle: [{ handler: 'static_response', status_code: 403, body: 'forbidden' }],
      terminal: true,
    });
  }
  if (r.auth === 'token') {
    const header = r.auth_header || 'X-Hub-Token';
    const values = r.token_ids.map((id) => tokenValues.get(id)).filter((v): v is string => !!v && usableToken(v));
    sub.push(
      values.length
        ? {
            match: [{ not: [{ header: { [header]: values } }] }],
            handle: [{ handler: 'static_response', status_code: 401, body: 'unauthorized' }],
            terminal: true,
          }
        : { handle: [{ handler: 'static_response', status_code: 401, body: 'unauthorized' }], terminal: true },
    );
  }
  const handle: unknown[] = [];
  if (r.auth === 'token') handle.push({ handler: 'headers', request: { delete: [r.auth_header || 'X-Hub-Token'] } });
  const strip = r.strip_path !== undefined ? stripPrefixOf(r.strip_path) : r.strip_prefix ? stripPrefixOf(r.path_prefix) : '';
  if (strip) handle.push({ handler: 'rewrite', strip_path_prefix: strip });
  const up = parseUpstream(r.upstream);
  handle.push({
    handler: 'reverse_proxy',
    upstreams: [{ dial: up.dial }],
    ...(up.tls ? { transport: { protocol: 'http', tls: {} }, headers: { request: { set: { Host: ['{http.reverse_proxy.upstream.host}'] } } } } : {}),
  });
  sub.push({ handle });
  return {
    ...(Object.keys(match).length ? { match: [match] } : {}),
    handle: [{ handler: 'subroute', routes: sub }],
    terminal: true,
  };
}

const HEALTHZ = { match: [{ path: ['/healthz'] }], handle: [{ handler: 'static_response', status_code: 200, body: 'ok' }], terminal: true };
const NOT_FOUND = { handle: [{ handler: 'static_response', status_code: 404, body: 'not found' }], terminal: true };
/** Prefixes owned by the system routes: anything under them that no system route took is a 404, never the
 *  panel or a host-less user route (e.g. /v1/ethereum/status). */
const RESERVED_NOT_FOUND = { match: [{ path: ['/v1/*', '/hooks/*', '/tron-node/*'] }], ...NOT_FOUND };

/**
 * Caddy JSON config with two servers (docs/PLAN.md, "Edge v2"):
 * - `public` (:8080, the Coolify domain): /healthz, host-bound user routes, system routes, 404 for the
 *   rest of /v1/, /hooks/, /tron-node/, host-less user routes, the panel catch-all, 404;
 * - `private` (:8081, published on HUB_BIND_IP): the same without the panel catch-all.
 * User routes are sorted longest prefix first. `tokenValues` maps a token id to its plain value; a
 * token route whose tokens are all unknown answers 401 to everyone (fail closed).
 */
export function buildCaddyConfig(routes: EdgeRoute[], tokenValues: Map<string, string>, opts: BuildOptions): Record<string, unknown> {
  const user = sortRoutes(routes.filter((x) => x.enabled));
  const common = [
    HEALTHZ,
    ...user.filter((r) => r.host).map((r) => compileRoute(r, tokenValues)),
    ...sortRoutes((opts.system ?? []).filter((x) => x.enabled)).map((r) => compileRoute(r, tokenValues)),
    ...(opts.system?.length ? [RESERVED_NOT_FOUND] : []),
    ...user.filter((r) => !r.host).map((r) => compileRoute(r, tokenValues)),
  ];
  const panel = opts.panelUpstream ? [{ handle: [{ handler: 'reverse_proxy', upstreams: [{ dial: parseUpstream(opts.panelUpstream).dial }] }], terminal: true }] : [];
  const server = (listen: string, list: unknown[]) => ({
    listen: [listen],
    automatic_https: { disable: true },
    trusted_proxies: { source: 'static', ranges: opts.trustedProxies ?? TRUSTED_PROXIES },
    client_ip_headers: ['X-Forwarded-For'],
    trusted_proxies_strict: 1,
    routes: list,
  });
  return {
    admin: { listen: opts.adminListen, config: { persist: true } },
    apps: {
      http: {
        servers: {
          public: server(opts.publicListen ?? ':8080', [...common, ...panel, NOT_FOUND]),
          private: server(opts.privateListen ?? ':8081', [...common, NOT_FOUND]),
        },
      },
    },
  };
}

export function configHash(cfg: unknown): string {
  return createHash('sha256').update(JSON.stringify(cfg)).digest('hex').slice(0, 16);
}

/** POST /load over the admin unix socket. */
export function pushCaddyConfig(socketPath: string, cfg: unknown, timeoutMs = 15_000): Promise<void> {
  const body = Buffer.from(JSON.stringify(cfg));
  return new Promise((resolve, reject) => {
    const req = http.request(
      { socketPath, method: 'POST', path: '/load', headers: { Host: 'edge', 'Content-Type': 'application/json', 'Content-Length': body.length } },
      (res) => {
        const chunks: Buffer[] = [];
        res.on('data', (c: Buffer) => chunks.push(c));
        res.on('end', () => {
          if (res.statusCode === 200) return resolve();
          const text = Buffer.concat(chunks).toString('utf8').slice(0, 500);
          let msg = text;
          try {
            msg = (JSON.parse(text) as { error?: string }).error ?? text;
          } catch {
            /* plain */
          }
          reject(new Error(`caddy /load: HTTP ${res.statusCode} ${msg}`));
        });
        res.on('error', reject);
      },
    );
    req.setTimeout(timeoutMs, () => req.destroy(new Error('caddy /load: timed out')));
    req.on('error', (e) => reject(new Error(`edge admin socket ${socketPath}: ${e.message}`)));
    req.end(body);
  });
}
