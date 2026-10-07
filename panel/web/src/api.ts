// Typed client for the panel HTTP API (docs/PLAN.md, "Panel HTTP API").
// Every response goes through a normaliser so the UI survives missing or null fields.

export type Kind = 'node' | 'indexer' | 'observer' | 'store' | 'edge';

export type ContainerInfo = {
  state: string;
  health: string | null;
  startedAt: string;
  image: string;
  restartCount: number;
  version: string | null;
};

export type ComponentSummary = {
  id: string;
  label: string;
  kind: Kind;
  enabled: boolean;
  mode: string | null;
  container: ContainerInfo | null;
  stats: { cpuPct: number; memBytes: number; memLimit: number } | null;
  disk: { bytes: number; measuredAt: string } | null;
  health: { ok: boolean; summary: string } | null;
};

export type ModeField = { name: string; label: string; secret: boolean; required: boolean; placeholder: string | null };
export type Mode = { id: string; label: string; fields: ModeField[] };
export type EnvSource = 'compose' | 'mode' | 'override';
export type EnvRow = {
  key: string;
  default: string | null;
  override: string | null;
  effective: string | null;
  secret: boolean;
  source: EnvSource;
  description: string | null;
};

export type ComponentDetail = ComponentSummary & {
  modes: Mode[];
  modeFields: Record<string, string>;
  env: EnvRow[];
  status: unknown;
  statusError: string | null;
  statusAt: string | null;
};

export type OverviewDisk = {
  /** bytes used by node data (sum of measured data paths) */
  usedBytes: number | null;
  freeBytes: number | null;
  totalBytes: number | null;
};

export type OverviewVersions = {
  tronNode: { running: string | null; latest: string | null; updateAvailable: boolean; mandatory: boolean } | null;
};

export type Overview = { components: ComponentSummary[]; disk: OverviewDisk; versions: OverviewVersions };

export type Release = { tag: string; name: string | null; publishedAt: string | null; mandatory: boolean; body: string; url: string | null };
export type PruneState = 'idle' | 'requested' | 'running' | 'pending' | 'rollback';
export type PruneEvent = { at: string; event: string; db_gb: number | null; free_gb: number | null; detail: string };

export type TronNode = {
  db: { bytes: number | null; measuredAt: string | null; measuring: boolean };
  fs: { freeBytes: number | null; totalBytes: number | null };
  head: { block: number | null; tronGrid: number | null; lag: number | null };
  version: {
    running: string | null;
    latest: string | null;
    updateAvailable: boolean;
    mandatory: boolean;
    releases: Release[];
    checkedAt: string | null;
    error: string | null;
  };
  prune: { state: PruneState; pending: Record<string, string> | null; error: string | null };
  history: PruneEvent[];
  /** PRUNE_* env rows of tron-node (empty when the server does not send them) */
  settings: EnvRow[];
};

export type RouteAuth = 'none' | 'token';
export type Route = {
  id: string;
  host: string;
  path_prefix: string;
  strip_prefix: boolean;
  upstream: string;
  auth: RouteAuth;
  auth_header: string;
  token_ids: string[];
  allow_ips: string[];
  enabled: boolean;
  note: string;
};
export type RouteInput = Omit<Route, 'id'>;
export type ApplyResult = { ok: boolean; at: string | null; error: string | null };
export type RoutesList = { routes: Route[]; lastApply: ApplyResult | null; upstreams: string[] };

export type Token = { id: string; name: string; source: 'panel' | 'env'; createdAt: string | null; last4: string | null; usedBy: string[] };
export type User = { login: string; createdAt: string | null; lastLoginAt: string | null; disabled: boolean; sessions: number | null };
export type AuditEntry = { id: string; at: string; user: string | null; ip: string | null; action: string; target: string | null; detail: string | null };

export class ApiError extends Error {
  constructor(
    public status: number,
    message: string,
  ) {
    super(message);
  }
}

let unauthorizedHandler: (() => void) | null = null;
export function onUnauthorized(fn: () => void) {
  unauthorizedHandler = fn;
}

async function request<T = unknown>(method: string, path: string, body?: unknown, opts: { noAuthRedirect?: boolean } = {}): Promise<T> {
  const headers: Record<string, string> = { 'X-Requested-With': 'hub', Accept: 'application/json' };
  if (body !== undefined) headers['Content-Type'] = 'application/json';
  let res: Response;
  try {
    res = await fetch(`/api${path}`, {
      method,
      headers,
      credentials: 'same-origin',
      body: body === undefined ? undefined : JSON.stringify(body),
    });
  } catch (e) {
    throw new ApiError(0, e instanceof Error ? e.message : String(e));
  }
  if (res.status === 401 && !opts.noAuthRedirect) unauthorizedHandler?.();
  const text = res.status === 204 ? '' : await res.text();
  let data: unknown = null;
  if (text) {
    try {
      data = JSON.parse(text);
    } catch {
      data = text;
    }
  }
  if (!res.ok) {
    const msg =
      (isObj(data) && (str(data.message) || str(data.error))) || (typeof data === 'string' && data.slice(0, 300)) || `${res.status} ${res.statusText}`;
    throw new ApiError(res.status, msg);
  }
  return data as T;
}

// ---------- normalisers ----------

type Obj = Record<string, unknown>;
function isObj(v: unknown): v is Obj {
  return typeof v === 'object' && v !== null && !Array.isArray(v);
}
function str(v: unknown): string | null {
  return typeof v === 'string' ? v : typeof v === 'number' ? String(v) : null;
}
function num(v: unknown): number | null {
  if (typeof v === 'number' && Number.isFinite(v)) return v;
  if (typeof v === 'string' && v.trim() !== '' && Number.isFinite(Number(v))) return Number(v);
  return null;
}
function bool(v: unknown, d = false): boolean {
  return typeof v === 'boolean' ? v : v === 1 || v === '1' || v === 'true' ? true : v === 0 || v === '0' || v === 'false' ? false : d;
}
function pick(o: Obj, ...keys: string[]): unknown {
  for (const k of keys) if (o[k] !== undefined) return o[k];
  return undefined;
}
/** Accept a bare array or `{<key>: [...]}` / `{items: [...]}`. */
function list(v: unknown, ...keys: string[]): unknown[] {
  if (Array.isArray(v)) return v;
  if (isObj(v)) {
    for (const k of [...keys, 'items', 'data', 'rows']) if (Array.isArray(v[k])) return v[k] as unknown[];
  }
  return [];
}

const KINDS: Kind[] = ['node', 'indexer', 'observer', 'store', 'edge'];

function normSummary(v: unknown): ComponentSummary {
  const o = isObj(v) ? v : {};
  const c = isObj(o.container) ? o.container : null;
  const s = isObj(o.stats) ? o.stats : null;
  const d = isObj(o.disk) ? o.disk : null;
  const h = isObj(o.health) ? o.health : null;
  const kind = KINDS.includes(o.kind as Kind) ? (o.kind as Kind) : 'store';
  return {
    id: str(o.id) ?? '?',
    label: str(o.label) ?? str(o.id) ?? '?',
    kind,
    enabled: bool(o.enabled, true),
    mode: str(o.mode),
    container: c
      ? {
          state: str(c.state) ?? 'unknown',
          health: str(c.health) || null,
          startedAt: str(c.startedAt) ?? '',
          image: str(c.image) ?? '',
          restartCount: num(c.restartCount) ?? 0,
          version: str(c.version),
        }
      : null,
    stats: s ? { cpuPct: num(s.cpuPct) ?? 0, memBytes: num(s.memBytes) ?? 0, memLimit: num(s.memLimit) ?? 0 } : null,
    disk: d && num(d.bytes) !== null ? { bytes: num(d.bytes)!, measuredAt: str(d.measuredAt) ?? '' } : null,
    health: h ? { ok: bool(h.ok), summary: str(h.summary) ?? '' } : null,
  };
}

function normDetail(v: unknown): ComponentDetail {
  const o = isObj(v) ? v : {};
  const modes: Mode[] = list(o.modes, 'modes').map((m) => {
    const mo = isObj(m) ? m : {};
    return {
      id: str(mo.id) ?? '?',
      label: str(mo.label) ?? str(mo.id) ?? '?',
      fields: list(mo.fields, 'fields').map((f) => {
        const fo = isObj(f) ? f : {};
        return {
          name: str(fo.name) ?? '?',
          label: str(fo.label) ?? str(fo.name) ?? '?',
          secret: bool(fo.secret),
          required: bool(fo.required),
          placeholder: str(fo.placeholder),
        };
      }),
    };
  });
  const modeFields: Record<string, string> = {};
  if (isObj(o.modeFields)) for (const [k, val] of Object.entries(o.modeFields)) if (val != null) modeFields[k] = String(val);
  const env: EnvRow[] = list(o.env, 'env').map(normEnvRow);
  return {
    ...normSummary(o),
    modes,
    modeFields,
    env,
    status: o.status ?? null,
    statusError: str(o.statusError),
    statusAt: str(o.statusAt),
  };
}

function normEnvRow(r: unknown): EnvRow {
  const ro = isObj(r) ? r : {};
  const src = str(ro.source);
  return {
    key: str(ro.key) ?? '?',
    default: str(ro.default),
    override: str(ro.override),
    effective: str(ro.effective),
    secret: bool(ro.secret),
    source: src === 'mode' || src === 'override' ? src : 'compose',
    description: str(ro.description),
  };
}

function normOverview(v: unknown): Overview {
  const o = isObj(v) ? v : {};
  const components = list(o.components, 'components').map(normSummary);
  const d = isObj(o.disk) ? o.disk : {};
  const ver = isObj(o.versions) ? o.versions : {};
  const tn = pick(ver, 'tronNode', 'tron-node', 'tron');
  const tno = isObj(tn) ? tn : null;
  const running = tno ? str(pick(tno, 'running', 'current')) : null;
  const latest = tno ? str(pick(tno, 'latest')) : null;
  const ua = tno ? pick(tno, 'updateAvailable', 'update') : undefined;
  let usedBytes = num(pick(d, 'usedBytes', 'nodeDataBytes', 'dataBytes', 'used'));
  if (usedBytes === null) {
    const sum = components.reduce((a, c) => a + (c.disk?.bytes ?? 0), 0);
    usedBytes = components.some((c) => c.disk) ? sum : null;
  }
  return {
    components,
    disk: { usedBytes, freeBytes: num(pick(d, 'freeBytes', 'free')), totalBytes: num(pick(d, 'totalBytes', 'total')) },
    versions: {
      tronNode: tno
        ? {
            running,
            latest,
            updateAvailable: ua !== undefined ? bool(ua) : !!(running && latest && versionLess(running, latest)),
            mandatory: bool(tno.mandatory),
          }
        : null,
    },
  };
}

/** Compare dotted versions like "GreatVoyage-v4.7.6" vs "4.8.0". */
export function versionLess(a: string, b: string): boolean {
  const pa = a.match(/\d+/g)?.map(Number) ?? [];
  const pb = b.match(/\d+/g)?.map(Number) ?? [];
  for (let i = 0; i < Math.max(pa.length, pb.length); i++) {
    const x = pa[i] ?? 0;
    const y = pb[i] ?? 0;
    if (x !== y) return x < y;
  }
  return false;
}

const PRUNE_STATES: PruneState[] = ['idle', 'requested', 'running', 'pending', 'rollback'];

function normTron(v: unknown): TronNode {
  const o = isObj(v) ? v : {};
  const db = isObj(o.db) ? o.db : {};
  const fs = isObj(o.fs) ? o.fs : isObj(o.disk) ? o.disk : {};
  const head = isObj(o.head) ? o.head : {};
  const ver = isObj(o.version) ? o.version : {};
  const prune = isObj(o.prune) ? o.prune : {};
  const running = str(pick(ver, 'running', 'current'));
  const latest = str(ver.latest);
  const releases: Release[] = list(ver.releases, 'releases').map((r) => {
    const ro = isObj(r) ? r : {};
    return {
      tag: str(pick(ro, 'tag', 'tag_name')) ?? '?',
      name: str(ro.name),
      publishedAt: str(pick(ro, 'publishedAt', 'published_at', 'date')),
      mandatory: bool(ro.mandatory),
      body: str(ro.body) ?? '',
      url: str(pick(ro, 'url', 'html_url')),
    };
  });
  const block = num(pick(head, 'block', 'number', 'head'));
  const tronGrid = num(pick(head, 'tronGrid', 'trongrid', 'remote'));
  let lag = num(head.lag);
  if (lag === null && block !== null && tronGrid !== null) lag = tronGrid - block;
  const state = str(prune.state) as PruneState | null;
  const pending = isObj(prune.pending) ? Object.fromEntries(Object.entries(prune.pending).map(([k, x]) => [k, String(x)])) : null;
  return {
    db: { bytes: num(db.bytes), measuredAt: str(db.measuredAt), measuring: bool(db.measuring) },
    fs: { freeBytes: num(pick(fs, 'freeBytes', 'free')), totalBytes: num(pick(fs, 'totalBytes', 'total')) },
    head: { block, tronGrid, lag },
    version: {
      running,
      latest,
      updateAvailable: ver.updateAvailable !== undefined ? bool(ver.updateAvailable) : !!(running && latest && versionLess(running, latest)),
      mandatory: bool(ver.mandatory) || releases.some((r) => r.mandatory),
      releases,
      checkedAt: str(ver.checkedAt),
      error: str(ver.error),
    },
    prune: { state: state && PRUNE_STATES.includes(state) ? state : 'idle', pending, error: str(prune.error) },
    settings: list(o.settings, 'settings').map(normEnvRow),
    history: list(o.history, 'history').map((h) => {
      const ho = isObj(h) ? h : {};
      return {
        at: str(ho.at) ?? '',
        event: str(ho.event) ?? '?',
        db_gb: num(pick(ho, 'db_gb', 'dbGb')),
        free_gb: num(pick(ho, 'free_gb', 'freeGb')),
        detail: str(ho.detail) ?? '',
      };
    }),
  };
}

function strList(v: unknown): string[] {
  if (Array.isArray(v)) return v.map((x) => String(x)).filter(Boolean);
  if (typeof v === 'string') return v.split(/[\s,]+/).filter(Boolean);
  return [];
}

function normRoute(v: unknown): Route {
  const o = isObj(v) ? v : {};
  return {
    id: str(o.id) ?? '',
    host: str(o.host) ?? '',
    path_prefix: str(pick(o, 'path_prefix', 'pathPrefix')) ?? '/',
    strip_prefix: bool(pick(o, 'strip_prefix', 'stripPrefix')),
    upstream: str(o.upstream) ?? '',
    auth: str(o.auth) === 'token' ? 'token' : 'none',
    auth_header: str(pick(o, 'auth_header', 'authHeader')) || 'X-Hub-Token',
    token_ids: strList(pick(o, 'token_ids', 'tokenIds', 'tokens')),
    allow_ips: strList(pick(o, 'allow_ips', 'allowIps')),
    enabled: bool(o.enabled, true),
    note: str(o.note) ?? '',
  };
}

function normApply(v: unknown): ApplyResult | null {
  if (!isObj(v)) return null;
  return { ok: bool(v.ok), at: str(pick(v, 'at', 'appliedAt')), error: str(v.error) };
}

function normToken(v: unknown): Token {
  const o = isObj(v) ? v : {};
  return {
    id: str(o.id) ?? str(o.name) ?? '?',
    name: str(o.name) ?? '?',
    source: str(o.source) === 'env' ? 'env' : 'panel',
    createdAt: str(pick(o, 'createdAt', 'created_at')),
    last4: str(o.last4),
    usedBy: strList(pick(o, 'usedBy', 'used_by')),
  };
}

function normUser(v: unknown): User {
  const o = isObj(v) ? v : {};
  return {
    login: str(o.login) ?? '?',
    createdAt: str(pick(o, 'createdAt', 'created_at')),
    lastLoginAt: str(pick(o, 'lastLoginAt', 'last_login_at', 'lastLogin')),
    disabled: bool(o.disabled),
    sessions: num(o.sessions),
  };
}

function normAudit(v: unknown, i: number): AuditEntry {
  const o = isObj(v) ? v : {};
  const detail = o.detail;
  return {
    id: str(o.id) ?? String(i),
    at: str(o.at) ?? '',
    user: str(pick(o, 'user', 'login')),
    ip: str(o.ip),
    action: str(o.action) ?? '?',
    target: str(o.target),
    detail: detail == null ? null : typeof detail === 'string' ? detail : JSON.stringify(detail),
  };
}

// ---------- endpoints ----------

const enc = encodeURIComponent;
const q = (restart?: boolean) => (restart ? '?apply=restart' : '');

export const api = {
  login: (login: string, password: string) =>
    request<{ user: { login: string } }>('POST', '/login', { login, password }, { noAuthRedirect: true }),
  logout: () => request('POST', '/logout', undefined, { noAuthRedirect: true }),
  me: async () => {
    const r = await request<unknown>('GET', '/me');
    const o = isObj(r) ? (isObj(r.user) ? r.user : r) : {};
    return { login: str(o.login) ?? '?' };
  },

  overview: async () => normOverview(await request('GET', '/overview')),
  component: async (id: string) => normDetail(await request('GET', `/components/${enc(id)}`)),
  action: (id: string, action: 'start' | 'stop' | 'restart') => request('POST', `/components/${enc(id)}/${action}`),
  setEnabled: (id: string, enabled: boolean) => request('PUT', `/components/${enc(id)}/enabled`, { enabled }),
  setMode: (id: string, mode: string | null, fields: Record<string, string>, restart?: boolean) =>
    request('PUT', `/components/${enc(id)}/mode${q(restart)}`, { mode, fields }),
  setEnv: (id: string, set: Record<string, string | null>, restart?: boolean) =>
    request('PUT', `/components/${enc(id)}/env${q(restart)}`, { set }),
  reveal: async (id: string, key: string) => {
    const r = await request<unknown>('POST', `/components/${enc(id)}/reveal`, { key });
    return isObj(r) ? (str(r.value) ?? '') : '';
  },
  logs: async (id: string, tail = 300) => {
    const r = await request<unknown>('GET', `/components/${enc(id)}/logs?tail=${tail}`);
    if (isObj(r) && typeof r.lines === 'string') return r.lines.split('\n');
    return list(r, 'lines').map((l) => (typeof l === 'string' ? l : JSON.stringify(l)));
  },

  tron: async () => normTron(await request('GET', '/nodes/tron')),
  prune: () => request('POST', '/nodes/tron/prune'),
  measure: () => request('POST', '/nodes/tron/measure'),

  routes: async (): Promise<RoutesList> => {
    const r = await request<unknown>('GET', '/routes');
    return {
      routes: list(r, 'routes').map(normRoute),
      lastApply: isObj(r) ? normApply(pick(r, 'lastApply', 'last_apply')) : null,
      upstreams: isObj(r) ? strList(pick(r, 'upstreams', 'upstreamChoices')) : [],
    };
  },
  createRoute: (r: RouteInput) => request('POST', '/routes', r),
  updateRoute: (id: string, r: RouteInput) => request('PUT', `/routes/${enc(id)}`, r),
  deleteRoute: (id: string) => request('DELETE', `/routes/${enc(id)}`),
  applyRoutes: async () => {
    const r = await request<unknown>('POST', '/routes/apply');
    return normApply(r) ?? { ok: true, at: new Date().toISOString(), error: null };
  },

  tokens: async () => list(await request('GET', '/tokens'), 'tokens').map(normToken),
  /** value omitted = the server generates one. Returns the value exactly once. */
  createToken: async (name: string, value?: string) => {
    const r = await request<unknown>('POST', '/tokens', value ? { name, value } : { name });
    const o = isObj(r) ? r : {};
    const tok = isObj(o.token) ? o.token : o;
    return { token: normToken(tok), value: str(o.value) ?? str(tok.value) ?? value ?? '' };
  },
  deleteToken: (id: string) => request('DELETE', `/tokens/${enc(id)}`),

  users: async () => list(await request('GET', '/users'), 'users').map(normUser),
  revokeSessions: (login: string) => request('POST', `/users/${enc(login)}/revoke`),
  audit: async (limit = 200) => list(await request('GET', `/audit?limit=${limit}`), 'entries', 'audit', 'events').map(normAudit),
};
