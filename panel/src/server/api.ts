// HTTP: the public app (UI + /api on HUB_PORT) and the internal app (/internal on HUB_INTERNAL_PORT).

import { createReadStream, readFileSync, statSync } from 'node:fs';
import path from 'node:path';
import { Readable } from 'node:stream';
import { Hono, type Context } from 'hono';
import { bodyLimit } from 'hono/body-limit';
import { deleteCookie, getCookie, setCookie } from 'hono/cookie';
import { getConnInfo } from '@hono/node-server/conninfo';
import { clientIp, FailureLimiter, Gate, LOGIN_RE, SESSION_TTL_MS, sessionCookieName, type SessionUser, type Users } from './auth.ts';
import { cidrSet, ipBucket, normIp } from './net.ts';
import type { Config } from './config.ts';
import { safeEqual } from './crypto.ts';
import { audit, type DB } from './db.ts';
import { DockerError } from './docker.ts';
import { HttpError } from './errors.ts';
import type { Hub } from './hub.ts';
import type { Logger } from './log.ts';
import type { EdgeService } from './routes.ts';
import { CHAINS, chainInfo, getComponent, isChainId, upstreamChoices } from './components.ts';
import { HealthService } from './health.ts';
import { buildConnectInfo, type ProjectService } from './projects.ts';
import type { ProjectDb } from './projectdb.ts';
import { depositCounts, depositPage, type RecorderStatus } from './recorder.ts';
import type { ChainStats, ProjectsApplyResult, ProjectStats, RoutesList, WalletPage } from '../shared/types.ts';

export type Deps = {
  cfg: Config;
  db: DB;
  hub: Hub;
  edge: EdgeService;
  users: Users;
  log: Logger;
  projects: ProjectService;
  projectDb: ProjectDb;
  recorder: { status(): RecorderStatus };
  limits?: LoginLimits;
  /** Health, delivery, search, trace; default: one without Dragonfly stream inspection (readers unknown). */
  health?: HealthService;
};

export type LoginLimits = {
  /** hard: attempts per client address (IPv6 by /64) */
  ip: FailureLimiter;
  /** hard: attempts per login from one address (a stranger cannot lock the owner out) */
  loginIp: FailureLimiter;
  /** soft: attempts per login from everywhere; beyond it every attempt waits softDelayMs */
  login: FailureLimiter;
  softDelayMs: number;
  /** at most 2 password checks (scrypt, 32 MiB each) at once, 8 queued */
  gate: Gate;
};

export function defaultLoginLimits(): LoginLimits {
  const w = 15 * 60_000;
  return { ip: new FailureLimiter(10, w), loginIp: new FailureLimiter(10, w), login: new FailureLimiter(50, w), softDelayMs: 2000, gate: new Gate(2, 8) };
}

type Env = { Variables: { user: SessionUser; ip: string } };

function remoteAddr(c: Context): string | undefined {
  try {
    return getConnInfo(c).remote.address;
  } catch {
    return undefined; // app.request() in tests
  }
}

function errorBody(c: Context, err: unknown, log: Logger) {
  if (err instanceof HttpError) return c.json({ error: err.code, message: err.message }, err.status as 400);
  if (err instanceof DockerError) {
    const status = err.status === 404 ? 404 : err.status === 409 || err.status === 304 ? 409 : 502;
    return c.json({ error: 'docker_error', message: err.message }, status);
  }
  log.error(`${c.req.method} ${c.req.path}: ${(err as Error)?.stack ?? String(err)}`);
  return c.json({ error: 'internal', message: 'internal error' }, 500);
}

async function body(c: Context): Promise<Record<string, unknown>> {
  try {
    const v = await c.req.json();
    if (!v || typeof v !== 'object' || Array.isArray(v)) throw new Error();
    return v as Record<string, unknown>;
  } catch {
    throw new HttpError(400, 'bad_json', 'JSON object body expected');
  }
}

const MIME: Record<string, string> = {
  '.html': 'text/html; charset=utf-8',
  '.js': 'text/javascript; charset=utf-8',
  '.mjs': 'text/javascript; charset=utf-8',
  '.css': 'text/css; charset=utf-8',
  '.json': 'application/json',
  '.svg': 'image/svg+xml',
  '.png': 'image/png',
  '.jpg': 'image/jpeg',
  '.ico': 'image/x-icon',
  '.webp': 'image/webp',
  '.woff2': 'font/woff2',
  '.woff': 'font/woff',
  '.txt': 'text/plain; charset=utf-8',
  '.map': 'application/json',
  '.webmanifest': 'application/manifest+json',
};

const SECURITY_HEADERS: Record<string, string> = {
  'X-Content-Type-Options': 'nosniff',
  'X-Frame-Options': 'DENY',
  'Referrer-Policy': 'no-referrer',
  'Content-Security-Policy':
    "default-src 'self'; script-src 'self'; style-src 'self' 'unsafe-inline' https://fonts.googleapis.com; img-src 'self' data:; font-src 'self' data: https://fonts.gstatic.com; connect-src 'self'; frame-ancestors 'none'; base-uri 'self'; form-action 'self'",
};

function serveFile(file: string, cache: string): Response {
  const ext = path.extname(file).toLowerCase();
  const stream = Readable.toWeb(createReadStream(file)) as ReadableStream;
  return new Response(stream, { headers: { 'Content-Type': MIME[ext] ?? 'application/octet-stream', 'Cache-Control': cache, ...SECURITY_HEADERS } });
}

const BASE_TAG_RE = /<base\b[^>]*>/i;

/**
 * index.html with the panel's base path as `<base href>` (`/<mask>/` under the admin mask, else `/`).
 * The build references its assets relatively (vite `base: './'`) and the web app derives its router
 * and API base from this tag, so one build works under any mask.
 */
export function withBase(html: string, basePath: string): string {
  const tag = `<base href="${basePath.replace(/[^A-Za-z0-9_\-/]/g, '')}" />`;
  if (BASE_TAG_RE.test(html)) return html.replace(BASE_TAG_RE, tag);
  return html.replace(/<head(\s[^>]*)?>/i, (m) => `${m}\n    ${tag}`);
}

/** Static files of the SPA with a fallback to index.html (base path written in) for client routes. */
export function staticHandler(webDir: string, basePath = '/') {
  const root = path.resolve(webDir);
  const isFile = (p: string) => {
    try {
      return statSync(p).isFile();
    } catch {
      return false;
    }
  };
  const index = path.join(root, 'index.html');
  const serveIndex = (c: Context): Response => {
    let html: string;
    try {
      html = readFileSync(index, 'utf8');
    } catch {
      return c.text('web UI not built (panel/web/dist missing)', 503);
    }
    return new Response(withBase(html, basePath), { headers: { 'Content-Type': MIME['.html']!, 'Cache-Control': 'no-cache', ...SECURITY_HEADERS } });
  };
  return (c: Context): Response => {
    let rel: string;
    try {
      rel = decodeURIComponent(new URL(c.req.url).pathname);
    } catch {
      return c.text('bad path', 400);
    }
    const file = path.resolve(root, '.' + rel);
    if (file !== root && !file.startsWith(root + path.sep)) return c.text('not found', 404);
    if (file === index) return serveIndex(c);
    if (rel !== '/' && isFile(file)) {
      const immutable = rel.startsWith('/assets/');
      return serveFile(file, immutable ? 'public, max-age=31536000, immutable' : 'no-cache');
    }
    if (path.extname(rel)) return c.text('not found', 404); // a missing asset, not a client route
    return serveIndex(c);
  };
}

export function createApp(d: Deps): Hono<Env> {
  const app = new Hono<Env>();
  const limits = d.limits ?? defaultLoginLimits();
  // under the admin mask the browser sees the panel at /<mask>/ (the edge strips the prefix)
  const basePath = d.cfg.panelMask ? `/${d.cfg.panelMask}/` : '/';
  const cookieName = sessionCookieName(d.cfg.insecureCookie, basePath !== '/');
  const trusted = cidrSet(d.cfg.trustedProxies);
  const cookieOpts = {
    path: basePath,
    httpOnly: true,
    secure: !d.cfg.insecureCookie,
    sameSite: 'Strict' as const,
  };

  app.onError((err, c) => errorBody(c, err, d.log));

  const api = new Hono<Env>();
  api.use('*', bodyLimit({ maxSize: 256 * 1024, onError: (c) => c.json({ error: 'too_large', message: 'request body too large' }, 413) }));
  api.use('*', async (c, next) => {
    c.set('ip', clientIp(remoteAddr(c), c.req.header('x-forwarded-for'), trusted));
    c.header('Cache-Control', 'no-store');
    if (c.req.method !== 'GET' && c.req.method !== 'HEAD' && c.req.header('x-requested-with') !== 'hub') {
      return c.json({ error: 'csrf', message: 'missing X-Requested-With: hub' }, 403);
    }
    if (c.req.path === '/api/login' && c.req.method === 'POST') return next();
    const user = d.users.session(getCookie(c, cookieName));
    if (!user) return c.json({ error: 'unauthorized', message: 'log in first' }, 401);
    c.set('user', user);
    return next();
  });

  const who = (c: Context<Env>) => ({ actor: c.get('user')?.login ?? null, ip: c.get('ip') ?? null });
  const log = (c: Context<Env>, action: string, target: string | null, detail?: unknown) => audit(d.db, { ...who(c), action, target, detail });
  /** Run an action and audit it with its outcome (a failure is audited too, then rethrown). */
  const audited = async <T>(c: Context<Env>, action: string, target: string | null, detail: Record<string, unknown> | undefined, fn: () => Promise<T>): Promise<T> => {
    try {
      const r = await fn();
      log(c, action, target, detail);
      return r;
    } catch (e) {
      log(c, action, target, { ...detail, failed: (e as Error).message.slice(0, 200) });
      throw e;
    }
  };

  /** Like `audited`, with the detail built from the result (never pass values that are secrets). */
  const auditedResult = async <T>(c: Context<Env>, action: string, target: string | null, fn: () => Promise<T>, detail: (r: T) => Record<string, unknown>): Promise<T> => {
    let r: T;
    try {
      r = await fn();
    } catch (e) {
      log(c, action, target, { failed: (e as Error).message.slice(0, 200) });
      throw e;
    }
    log(c, action, target, detail(r));
    return r;
  };

  // ── session ──
  api.post('/login', async (c) => {
    const b = await body(c);
    const login = typeof b.login === 'string' ? b.login.trim().toLowerCase() : '';
    const password = typeof b.password === 'string' ? b.password : '';
    const ip = c.get('ip');
    const ipKey = ipBucket(ip);
    const loginName = LOGIN_RE.test(login) ? login : '~invalid';
    const loginIpKey = `${loginName}|${ipKey}`;
    const tooMany = () => {
      const wait = Math.max(limits.ip.retryAfter(ipKey), limits.loginIp.retryAfter(loginIpKey), 1);
      c.header('Retry-After', String(wait));
      return c.json({ error: 'rate_limited', message: `too many failed logins, try again in ${Math.ceil(wait / 60)} min` }, 429);
    };
    if (limits.ip.blocked(ipKey) || limits.loginIp.blocked(loginIpKey)) return tooMany();
    // the attempt is counted BEFORE the password is checked, and given back on success
    limits.ip.fail(ipKey);
    limits.loginIp.fail(loginIpKey);
    limits.login.fail(loginName);
    const refund = () => {
      limits.ip.refund(ipKey);
      limits.loginIp.refund(loginIpKey);
      limits.login.refund(loginName);
    };
    if (!login || !password || password.length > 1024) return c.json({ error: 'invalid_credentials', message: 'wrong login or password' }, 401);
    // many failures for one login from everywhere: slow down (never lock the owner out)
    if (limits.login.blocked(loginName)) await new Promise((r) => setTimeout(r, limits.softDelayMs));
    const res = await limits.gate.run(() => d.users.verify(login, password));
    if (!res) {
      refund();
      c.header('Retry-After', '1');
      return c.json({ error: 'busy', message: 'too many logins at once, try again' }, 429);
    }
    const user = res.value;
    if (!user) {
      audit(d.db, { actor: null, ip, action: 'login.failed', target: login.slice(0, 64) });
      return c.json({ error: 'invalid_credentials', message: 'wrong login or password' }, 401);
    }
    refund();
    limits.loginIp.reset(loginIpKey);
    const token = d.users.createSession(user, ip, c.req.header('user-agent') ?? '');
    setCookie(c, cookieName, token, { ...cookieOpts, maxAge: SESSION_TTL_MS / 1000 });
    audit(d.db, { actor: user.login, ip, action: 'login', target: user.login });
    return c.json({ user: { login: user.login } });
  });

  api.post('/logout', (c) => {
    d.users.endSession(getCookie(c, cookieName));
    deleteCookie(c, cookieName, cookieOpts);
    log(c, 'logout', c.get('user').login);
    return c.body(null, 204);
  });

  api.get('/me', (c) => c.json({ login: c.get('user').login }));

  // ── components ──
  api.get('/overview', (c) => c.json(d.hub.overview()));

  api.get('/components/:id', async (c) => c.json(await d.hub.detail(c.req.param('id'))));

  /** ?force=1 (or "force": true in the body) overrides the prune guard. */
  const force = (c: Context<Env>, b?: Record<string, unknown>) => ['1', 'true'].includes(c.req.query('force') ?? '') || b?.force === true;
  const optionalBody = async (c: Context<Env>): Promise<Record<string, unknown>> => {
    const text = await c.req.text();
    if (!text.trim()) return {};
    try {
      const v = JSON.parse(text);
      return v && typeof v === 'object' && !Array.isArray(v) ? (v as Record<string, unknown>) : {};
    } catch {
      throw new HttpError(400, 'bad_json', 'JSON object body expected');
    }
  };

  for (const action of ['start', 'stop', 'restart'] as const) {
    api.post(`/components/:id/${action}`, async (c) => {
      const id = c.req.param('id');
      d.hub.scope.def(id);
      const b = await optionalBody(c);
      if (action !== 'start') await d.hub.assertNoPrune(id, force(c, b));
      await audited(c, `component.${action}`, id, undefined, () => d.hub.action(id, action));
      return c.json({ ok: true });
    });
  }

  api.put('/components/:id/enabled', async (c) => {
    const id = c.req.param('id');
    d.hub.scope.def(id);
    const b = await body(c);
    if (typeof b.enabled !== 'boolean') throw new HttpError(400, 'bad_request', 'enabled must be true or false');
    if (!b.enabled) await d.hub.assertNoPrune(id, force(c, b));
    await audited(c, 'component.enabled', id, { enabled: b.enabled }, () => d.hub.setEnabled(id, b.enabled as boolean, c.get('user').login));
    return c.json({ ok: true });
  });

  const maybeRestart = async (c: Context<Env>, id: string): Promise<boolean> => {
    if (c.req.query('apply') !== 'restart') return false;
    const def = d.hub.scope.def(id);
    if (def.wrapped && !d.hub.enabled(id)) return false;
    try {
      const { container } = await d.hub.scope.resolve(id);
      if (container.State !== 'running') return false;
    } catch {
      return false;
    }
    await audited(c, 'component.restart', id, { reason: 'apply' }, () => d.hub.action(id, 'restart'));
    return true;
  };

  api.put('/components/:id/mode', async (c) => {
    const id = c.req.param('id');
    const def = d.hub.scope.def(id);
    const b = await body(c);
    const mode = b.mode === null || b.mode === undefined || b.mode === '' ? null : b.mode;
    if (mode !== null && typeof mode !== 'string') throw new HttpError(400, 'bad_request', 'mode must be a string or null');
    const fields = b.fields ?? {};
    if (typeof fields !== 'object' || Array.isArray(fields)) throw new HttpError(400, 'bad_request', 'fields must be an object');
    if (c.req.query('apply') === 'restart') await d.hub.assertNoPrune(id, force(c, b));
    const changed = d.hub.state.setMode(def, mode, fields as Record<string, unknown>, c.get('user').login);
    log(c, 'component.mode', id, { mode, changedFields: changed });
    const restarted = await maybeRestart(c, id);
    return c.json({ ok: true, restarted });
  });

  api.put('/components/:id/env', async (c) => {
    const id = c.req.param('id');
    d.hub.scope.def(id);
    const b = await body(c);
    if (!b.set || typeof b.set !== 'object' || Array.isArray(b.set)) throw new HttpError(400, 'bad_request', 'set must be an object of KEY: value|null');
    if (c.req.query('apply') === 'restart') await d.hub.assertNoPrune(id, force(c, b));
    const r = d.hub.state.setOverrides(id, b.set as Record<string, unknown>, c.get('user').login);
    log(c, 'component.env', id, r);
    const restarted = await maybeRestart(c, id);
    return c.json({ ok: true, restarted });
  });

  api.post('/components/:id/reveal', async (c) => {
    const id = c.req.param('id');
    d.hub.scope.def(id);
    const b = await body(c);
    await d.hub.refreshOne(id);
    if (typeof b.field === 'string') {
      log(c, 'component.reveal', id, { field: b.field });
      return c.json({ value: d.hub.revealModeField(id, b.field) });
    }
    if (typeof b.key !== 'string') throw new HttpError(400, 'bad_request', 'key (or field) expected');
    log(c, 'component.reveal', id, { key: b.key });
    return c.json({ value: d.hub.revealEnv(id, b.key) });
  });

  api.get('/components/:id/logs', async (c) => {
    const id = c.req.param('id');
    const tail = Math.min(5000, Math.max(1, Number(c.req.query('tail') ?? 300) || 300));
    return c.json({ lines: await d.hub.scope.logs(id, tail) });
  });

  // ── TRON node ──
  api.get('/nodes/tron', async (c) => c.json(await d.hub.tronNode()));

  api.post('/nodes/tron/prune', async (c) => {
    await audited(c, 'node.prune', 'tron-node', undefined, () => d.hub.requestPrune());
    return c.json({ ok: true });
  });

  api.post('/nodes/tron/measure', async (c) => {
    d.hub.scope.def('tron-node');
    await d.hub.scope.resolve('tron-node');
    log(c, 'node.measure', 'tron-node');
    d.hub.measure('tron-node', true).catch((e) => d.log.warn(`measure tron-node: ${(e as Error).message}`));
    return c.json({ ok: true });
  });

  // ── edge routes / tokens ──
  const applyAfter = async (c: Context<Env>) => {
    const r = await d.edge.apply();
    log(c, 'routes.apply', null, { ok: r.ok, ...(r.error ? { error: r.error.slice(0, 200) } : {}) });
    return r;
  };

  api.get('/routes', (c) => {
    const la = d.edge.lastApply();
    const list: RoutesList = {
      routes: d.edge.routes(),
      system: d.edge.systemRoutes(),
      upstreams: upstreamChoices(),
      lastApply: la ? { ok: la.ok, at: la.at, error: la.error, dirty: la.dirty } : null,
      warnings: d.edge.warnings(),
    };
    return c.json(list);
  });

  api.post('/routes', async (c) => {
    const r = d.edge.createRoute(await body(c));
    log(c, 'route.create', r.id, { host: r.host, path_prefix: r.path_prefix, upstream: r.upstream });
    return c.json({ route: r, apply: await applyAfter(c), warnings: d.edge.warnings() });
  });

  api.put('/routes/:id', async (c) => {
    const r = d.edge.updateRoute(c.req.param('id'), await body(c));
    log(c, 'route.update', r.id, { host: r.host, path_prefix: r.path_prefix, upstream: r.upstream, enabled: r.enabled });
    return c.json({ route: r, apply: await applyAfter(c), warnings: d.edge.warnings() });
  });

  api.delete('/routes/:id', async (c) => {
    const id = c.req.param('id');
    d.edge.deleteRoute(id);
    log(c, 'route.delete', id);
    return c.json({ ok: true, apply: await applyAfter(c) });
  });

  api.post('/routes/apply', async (c) => {
    const r = await applyAfter(c);
    return c.json(r, r.ok ? 200 : 502);
  });

  api.get('/tokens', (c) => c.json({ tokens: d.edge.tokens() }));

  api.post('/tokens', async (c) => {
    const b = await body(c);
    const r = d.edge.createToken(b.name, b.value, c.get('user').login);
    log(c, 'token.create', r.token.id, { name: r.token.name, pasted: typeof b.value === 'string' && b.value !== '' });
    return c.json(r);
  });

  api.delete('/tokens/:id', async (c) => {
    const id = c.req.param('id');
    d.edge.deleteToken(id);
    log(c, 'token.delete', id);
    return c.json({ ok: true });
  });

  // ── projects (tenants) ──
  const slugOf = (c: Context<Env>) => c.req.param('slug') ?? '';
  const intQuery = (c: Context<Env>, k: string, def: number, min: number, max: number): number => {
    const raw = c.req.query(k);
    if (raw === undefined || raw === '') return def;
    const n = Number(raw);
    if (!Number.isInteger(n) || n < min) throw new HttpError(400, 'bad_request', `${k} must be an integer ≥ ${min}`);
    return Math.min(n, max);
  };
  const isoQuery = (c: Context<Env>, k: string): string | null => {
    const raw = c.req.query(k);
    if (!raw) return null;
    const t = Date.parse(raw);
    if (!Number.isFinite(t)) throw new HttpError(400, 'bad_request', `${k} must be an ISO date`);
    return new Date(t).toISOString();
  };
  const chainQuery = (c: Context<Env>, required: boolean) => {
    const v = c.req.query('chain');
    if (!v) {
      if (required) throw new HttpError(400, 'bad_request', 'chain is required');
      return null;
    }
    if (!isChainId(v)) throw new HttpError(400, 'unknown_chain', `unknown chain ${JSON.stringify(v)}`);
    return v;
  };

  api.get('/projects', (c) => c.json(d.projects.list()));

  api.post('/projects', async (c) => {
    const b = await body(c);
    const target = typeof b.slug === 'string' ? b.slug.slice(0, 40) : null;
    const r = await auditedResult(c, 'project.create', target, () => d.projects.create(b.slug, b.name, c.get('user').login), (x) => ({ name: x.project.name }));
    return c.json(r);
  });

  api.get('/projects/:slug', (c) => c.json(d.projects.detail(slugOf(c))));

  api.put('/projects/:slug', async (c) => {
    const slug = slugOf(c);
    const b = await body(c);
    await auditedResult(
      c,
      'project.update',
      slug,
      () => d.projects.update(slug, b, c.get('user').login),
      (r) => ({ changed: r.changed, pending: r.components, ...(r.dragonfly ? { dragonfly: r.dragonfly } : {}) }),
    );
    return c.json(d.projects.detail(slug));
  });

  api.delete('/projects/:slug', async (c) => {
    const slug = slugOf(c);
    await auditedResult(c, 'project.delete', slug, () => d.projects.remove(slug), (r) => ({ pending: r.components, dragonfly: r.dragonfly }));
    return c.json({ ok: true });
  });

  api.put('/projects/:slug/chains/:chain', async (c) => {
    const slug = slugOf(c);
    const chain = c.req.param('chain');
    const b = await body(c);
    await auditedResult(c, 'project.chain', `${slug}/${chain}`, async () => d.projects.setChain(slug, chain, b), (r) => ({ changed: r.changed, pending: r.components }));
    return c.json(d.projects.detail(slug));
  });

  api.post('/projects/:slug/chains/:chain/test', async (c) => {
    const cfg = d.projects.chainConfig(slugOf(c), c.req.param('chain'));
    return c.json(await d.projectDb.test(cfg.projectId, cfg.chain, cfg.url, cfg.sql, cfg.walletsSql, cfg.serviceSql));
  });

  api.post('/projects/:slug/rotate', async (c) => {
    const slug = slugOf(c);
    const b = await body(c);
    const what = b.what === 'token' || b.what === 'dragonfly' ? b.what : null;
    if (!what) throw new HttpError(400, 'bad_request', "what must be 'token' or 'dragonfly'");
    const r = await auditedResult(c, 'project.rotate', slug, () => d.projects.rotate(slug, what), (x) => ({ what, pending: x.components }));
    return c.json({ value: r.value });
  });

  api.get('/projects/:slug/connect', (c) => c.json(buildConnectInfo(d.projects.detail(slugOf(c)), d.cfg)));

  api.get('/projects/:slug/wallets', async (c) => {
    const chain = chainQuery(c, true)!;
    const q = (c.req.query('q') ?? '').trim().slice(0, 200) || null;
    const since = isoQuery(c, 'since');
    const limit = intQuery(c, 'limit', 50, 1, 200);
    const offset = intQuery(c, 'offset', 0, 0, 10_000_000);
    const cfg = d.projects.chainConfig(slugOf(c), chain);
    const page: WalletPage = { chain, total: null, items: [], error: null };
    if (!cfg.url) return c.json({ ...page, error: 'no database URL is set for this chain' });
    try {
      const r = await d.projectDb.wallets(cfg.projectId, chain, cfg.url, cfg.walletsSql, { q, since, limit, offset });
      return c.json({ ...page, total: r.total, items: r.items });
    } catch (e) {
      return c.json({ ...page, error: (e as Error).message });
    }
  });

  api.get('/projects/:slug/deposits', (c) => {
    const slug = slugOf(c);
    d.projects.detail(slug); // 404 for an unknown project
    const chain = chainQuery(c, false);
    const since = isoQuery(c, 'since');
    const before = c.req.query('before') ? intQuery(c, 'before', 0, 1, Number.MAX_SAFE_INTEGER) : null;
    const limit = intQuery(c, 'limit', 50, 1, 200);
    return c.json(depositPage(d.db, slug, { chain, since, before, limit }));
  });

  api.get('/projects/:slug/stats', async (c) => {
    const slug = slugOf(c);
    const p = d.projects.detail(slug);
    const chains = await Promise.all(
      p.chains.map(async ({ chain, enabled }): Promise<ChainStats> => {
        const cfg = d.projects.chainConfig(slug, chain);
        const dep = depositCounts(d.db, slug, chain);
        const errors: string[] = [];
        let wallets: number | null = null;
        let wallets24h: number | null = null;
        let watched: Record<string, number> | null = null;
        const jobs: Promise<void>[] = [];
        if (cfg.url) {
          jobs.push(
            d.projectDb.walletStats(cfg.projectId, chain, cfg.url, cfg.walletsSql).then(
              (r) => void ((wallets = r.total), (wallets24h = r.last24h)),
              (e) => void errors.push(`wallets: ${(e as Error).message}`),
            ),
          );
        }
        if (enabled && p.enabled) {
          jobs.push(
            d.hub.indexerCall(chainInfo(chain).component, `/watch/count?name=${encodeURIComponent(slug)}`).then(
              (r) => {
                if (!r.ok) return void errors.push(`watch/count: HTTP ${r.status}`);
                const out: Record<string, number> = {};
                for (const [k, v] of Object.entries((r.body ?? {}) as Record<string, unknown>)) if (typeof v === 'number' && Number.isFinite(v)) out[k] = v;
                watched = out;
              },
              (e) => void errors.push(`watch/count: ${(e as Error).name === 'TimeoutError' ? 'timed out' : (e as Error).message}`),
            ),
          );
        }
        await Promise.all(jobs);
        return { chain, wallets, wallets24h, deposits24h: dep.d1, deposits7d: dep.d7, watched, error: errors.length ? errors.join('; ') : null };
      }),
    );
    const stats: ProjectStats = { chains, recorder: d.recorder.status() };
    return c.json(stats);
  });

  // ── health, delivery, search, deposit trace ──
  const health = d.health ?? new HealthService({ db: d.db, hub: d.hub, projects: d.projects, projectDb: d.projectDb, streams: null, log: d.log });

  api.get('/health', async (c) => c.json(await health.health()));

  api.get('/projects/:slug/delivery', async (c) => c.json(await health.delivery(slugOf(c))));

  api.get('/search', (c) => c.json(health.search(c.req.query('q') ?? '')));

  api.get('/deposits/:chain/:txid', async (c) =>
    c.json(await health.trace(c.req.param('chain'), c.req.param('txid'), { logIndex: c.req.query('logIndex') ?? null, to: c.req.query('to') ?? null })),
  );

  // ── apply (restart indexers whose tenants changed) ──
  api.get('/apply', (c) => c.json({ pending: d.projects.pending() }));

  api.post('/apply', async (c) => {
    const b = await optionalBody(c);
    let ids: string[];
    if (b.components === undefined || b.components === null) ids = d.projects.pending();
    else if (Array.isArray(b.components) && b.components.every((x) => typeof x === 'string')) ids = [...new Set(b.components as string[])];
    else throw new HttpError(400, 'bad_request', 'components must be a list of component ids');
    const indexers = new Set(CHAINS.map((x) => x.component));
    for (const id of ids) if (!indexers.has(id)) throw new HttpError(400, 'bad_request', `${id} is not an indexer`);
    const restarted: string[] = [];
    const failed: { component: string; error: string }[] = [];
    // In parallel: the request goes through Cloudflare, which gives up after 100 s.
    await Promise.all(
      ids.map(async (id) => {
        const at = new Date().toISOString();
        try {
          const { container } = await d.hub.scope.resolve(id);
          if (container.State !== 'running') throw new HttpError(409, 'not_running', 'not running: it picks the change up when it starts');
          await d.hub.action(id, 'restart');
          d.projects.markApplied([id], at);
          restarted.push(id);
        } catch (e) {
          failed.push({ component: id, error: (e as Error).message.slice(0, 300) });
        }
      }),
    );
    restarted.sort((a, b) => ids.indexOf(a) - ids.indexOf(b));
    failed.sort((a, b) => ids.indexOf(a.component) - ids.indexOf(b.component));
    log(c, 'projects.apply', null, { restarted, failed: failed.map((f) => f.component) });
    const res: ProjectsApplyResult = { restarted, failed };
    return c.json(res);
  });

  // ── users / audit ──
  api.get('/users', (c) => c.json({ users: d.users.list() }));

  api.post('/users/:login/revoke', (c) => {
    const login = c.req.param('login');
    if (!d.users.exists(login)) throw new HttpError(404, 'not_found', 'no such user');
    const n = d.users.revokeSessions(login);
    log(c, 'user.revoke', login, { sessions: n });
    return c.json({ ok: true, revoked: n });
  });

  api.get('/audit', (c) => {
    const limit = Math.min(1000, Math.max(1, Number(c.req.query('limit') ?? 200) || 200));
    const rows = d.db.prepare('SELECT id, at, actor, ip, action, target, detail FROM audit ORDER BY id DESC LIMIT ?').all(limit) as {
      id: number;
      at: string;
      actor: string | null;
      ip: string | null;
      action: string;
      target: string | null;
      detail: string | null;
    }[];
    return c.json({ entries: rows.map((r) => ({ id: String(r.id), at: r.at, user: r.actor, ip: r.ip, action: r.action, target: r.target, detail: r.detail })) });
  });

  api.all('*', (c) => c.json({ error: 'not_found', message: 'no such endpoint' }, 404));

  app.route('/api', api);
  app.get('*', staticHandler(d.cfg.webDir, basePath));
  app.all('*', (c) => c.text('method not allowed', 405));
  return app;
}

/** HUB_INTERNAL_PORT: what the wrappers and the healthcheck call. */
export function createInternalApp(d: Pick<Deps, 'cfg' | 'hub' | 'log'>): Hono {
  const refused = new Map<string, number>(); // log a refused source once a minute
  const app = new Hono();
  app.onError((err, c) => errorBody(c, err, d.log));
  app.get('/internal/health', (c) => c.json({ ok: true }));
  app.get('/internal/env/:id', async (c) => {
    const token = c.req.header('x-hub-token') ?? '';
    if (!safeEqual(token, d.cfg.internalToken)) return c.text('unauthorized\n', 401);
    const id = c.req.param('id');
    if (!getComponent(id)) return c.text('unknown component\n', 404);
    // only the container of this component gets its overlay
    const src = normIp(remoteAddr(c) ?? '');
    if (!(await d.hub.isComponentAddress(id, src))) {
      const k = `${id}|${src}`;
      if (Date.now() - (refused.get(k) ?? 0) > 60_000) {
        refused.set(k, Date.now());
        if (refused.size > 1000) refused.clear();
        d.log.warn(`internal env ${id}: refused for ${src || 'unknown address'} (not an address of that container)`);
      }
      return c.text('forbidden: not this component\'s container\n', 403);
    }
    let text: string;
    try {
      text = d.hub.wrapperEnv(id);
    } catch (e) {
      if (e instanceof HttpError && e.status === 404) return c.text('unknown component\n', 404);
      throw e;
    }
    d.log.info(`overlay served to ${id}`);
    return c.text(text, 200, { 'Cache-Control': 'no-store' });
  });
  app.all('*', (c) => c.text('not found\n', 404));
  return app;
}
