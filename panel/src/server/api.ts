// HTTP: the public app (UI + /api on HUB_PORT) and the internal app (/internal on HUB_INTERNAL_PORT).

import { createReadStream, statSync } from 'node:fs';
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
import { getComponent, upstreamChoices } from './components.ts';

export type Deps = {
  cfg: Config;
  db: DB;
  hub: Hub;
  edge: EdgeService;
  users: Users;
  log: Logger;
  limits?: LoginLimits;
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
    "default-src 'self'; script-src 'self'; style-src 'self' 'unsafe-inline'; img-src 'self' data:; font-src 'self' data:; connect-src 'self'; frame-ancestors 'none'; base-uri 'none'; form-action 'self'",
};

function serveFile(file: string, cache: string): Response {
  const ext = path.extname(file).toLowerCase();
  const stream = Readable.toWeb(createReadStream(file)) as ReadableStream;
  return new Response(stream, { headers: { 'Content-Type': MIME[ext] ?? 'application/octet-stream', 'Cache-Control': cache, ...SECURITY_HEADERS } });
}

/** Static files of the SPA with a fallback to index.html for client routes. */
export function staticHandler(webDir: string) {
  const root = path.resolve(webDir);
  const isFile = (p: string) => {
    try {
      return statSync(p).isFile();
    } catch {
      return false;
    }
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
    if (rel !== '/' && isFile(file)) {
      const immutable = rel.startsWith('/assets/');
      return serveFile(file, immutable ? 'public, max-age=31536000, immutable' : 'no-cache');
    }
    if (path.extname(rel)) return c.text('not found', 404); // a missing asset, not a client route
    const index = path.join(root, 'index.html');
    if (!isFile(index)) return c.text('web UI not built (panel/web/dist missing)', 503);
    return serveFile(index, 'no-cache');
  };
}

export function createApp(d: Deps): Hono<Env> {
  const app = new Hono<Env>();
  const limits = d.limits ?? defaultLoginLimits();
  const cookieName = sessionCookieName(d.cfg.insecureCookie);
  const trusted = cidrSet(d.cfg.trustedProxies);
  const cookieOpts = {
    path: '/',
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

  api.get('/routes', (c) => c.json({ routes: d.edge.routes(), upstreams: upstreamChoices(), lastApply: d.edge.lastApply(), warnings: d.edge.warnings() }));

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
  app.get('*', staticHandler(d.cfg.webDir));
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
