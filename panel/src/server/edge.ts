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
  /** Put this where the stripped prefix was (system routes: /hooks/solana/… → /sol/…). */
  replace_with?: string;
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
  /** The panel UI + /api on the public server; null = none. */
  panelUpstream?: string | null;
  /**
   * The admin mask (one path segment, validated by config.ts): the panel only under /<mask>/ (prefix
   * stripped), /<mask> → 308, and every public request that matches no route answers `decoy`. null =
   * the panel is the public catch-all.
   */
  panelMask?: string | null;
  /** What "no route" answers on the public server with a mask (default 503). */
  decoy?: 503 | 404;
};

const escapeRe = (v: string) => v.replace(/[.*+?^${}()|[\]\\]/g, '\\$&');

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
  if (strip && r.replace_with) handle.push({ handler: 'rewrite', path_regexp: [{ find: `^${escapeRe(strip)}`, replace: stripPrefixOf(r.replace_with) }] });
  else if (strip) handle.push({ handler: 'rewrite', strip_path_prefix: strip });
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

const ok = { handler: 'static_response', status_code: 200, body: 'ok' };
const HEALTHZ = { match: [{ path: ['/healthz'] }], handle: [ok], terminal: true };
/** The public /healthz answers only the edge's own HEALTHCHECK (wget 127.0.0.1:8080, edge/Dockerfile); the
 *  immediate peer, never X-Forwarded-For. Anything else asking is "no route". */
const HEALTHZ_LOOPBACK = { match: [{ path: ['/healthz'], remote_ip: { ranges: ['127.0.0.0/8', '::1/128'] } }], handle: [ok], terminal: true };
const NOT_FOUND = { handle: [{ handler: 'static_response', status_code: 404, body: 'not found' }], terminal: true };
/** Prefixes owned by the system routes: anything under them that no system route took is "no route", never
 *  the panel or a host-less user route (e.g. /v1/ethereum/status). */
export const RESERVED_PATHS = ['/v1/*', '/hooks/*', '/node/*'];

/** Exactly what Traefik answers (Go's http.Error): an empty proxy, nothing behind it. */
export const DECOYS = {
  503: 'no available server\n',
  404: '404 page not found\n',
} as const;
function decoy(status: 503 | 404): Record<string, unknown> {
  return {
    handle: [
      {
        handler: 'static_response',
        status_code: status,
        headers: { 'Content-Type': ['text/plain; charset=utf-8'], 'X-Content-Type-Options': ['nosniff'] },
        body: DECOYS[status],
      },
    ],
    terminal: true,
  };
}

/** Caddy's own `Server: Caddy` (and an upstream's) would tell the decoy apart from Traefik's answer. */
const NO_SERVER_HEADER = { handle: [{ handler: 'headers', response: { delete: ['Server'], deferred: true } }] };

/** The panel under /<mask>/: /<mask> → 308 /<mask>/, /<mask>/… → the panel with /<mask> stripped. Matched
 *  with a case-sensitive regexp (Caddy's `path` matcher ignores case). */
function maskedPanel(mask: string, dial: string): Record<string, unknown>[] {
  return [
    {
      match: [{ path_regexp: { pattern: `^/${escapeRe(mask)}$` } }],
      handle: [{ handler: 'static_response', status_code: 308, headers: { Location: [`/${mask}/`] } }],
      terminal: true,
    },
    {
      match: [{ path_regexp: { pattern: `^/${escapeRe(mask)}/` } }],
      handle: [
        { handler: 'rewrite', strip_path_prefix: `/${mask}` },
        { handler: 'reverse_proxy', upstreams: [{ dial }] },
      ],
      terminal: true,
    },
  ];
}

/**
 * Caddy JSON config with two servers (docs/PLAN.md, "Edge v2"):
 * - `public` (:8080, the Coolify domain), in order: /healthz (loopback only), host-bound user routes,
 *   system routes, "no route" for the rest of /v1/, /hooks/, /node/, then
 *   - with a mask: the panel under /<mask>/, host-less user routes, the decoy (503/404 like Traefik);
 *   - without: host-less user routes, the panel catch-all, 404;
 * - `private` (:8081, published on HUB_BIND_IP): /healthz, host-bound user routes, system routes, 404 for
 *   the rest of the reserved prefixes, host-less user routes, 404 (no panel, no decoy).
 * User routes are sorted longest prefix first. `tokenValues` maps a token id to its plain value; a
 * token route whose tokens are all unknown answers 401 to everyone (fail closed).
 */
export function buildCaddyConfig(routes: EdgeRoute[], tokenValues: Map<string, string>, opts: BuildOptions): Record<string, unknown> {
  const user = sortRoutes(routes.filter((x) => x.enabled));
  const hostBound = user.filter((r) => r.host).map((r) => compileRoute(r, tokenValues));
  const system = sortRoutes((opts.system ?? []).filter((x) => x.enabled)).map((r) => compileRoute(r, tokenValues));
  const anyHost = user.filter((r) => !r.host).map((r) => compileRoute(r, tokenValues));
  const reserved = (miss: Record<string, unknown>) => (opts.system?.length ? [{ match: [{ path: RESERVED_PATHS }], ...miss }] : []);
  const mask = opts.panelMask || null;
  const dial = opts.panelUpstream ? parseUpstream(opts.panelUpstream).dial : null;
  const miss = mask ? decoy(opts.decoy ?? 503) : NOT_FOUND;
  const publicRoutes = [
    ...(mask ? [NO_SERVER_HEADER] : []),
    HEALTHZ_LOOPBACK,
    ...hostBound,
    ...system,
    ...reserved(miss),
    ...(mask && dial ? maskedPanel(mask, dial) : []),
    ...anyHost,
    ...(!mask && dial ? [{ handle: [{ handler: 'reverse_proxy', upstreams: [{ dial }] }], terminal: true }] : []),
    miss,
  ];
  const privateRoutes = [HEALTHZ, ...hostBound, ...system, ...reserved(NOT_FOUND), ...anyHost, NOT_FOUND];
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
          public: server(opts.publicListen ?? ':8080', publicRoutes),
          private: server(opts.privateListen ?? ':8081', privateRoutes),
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
