// A fake Docker and a wired-up panel for API tests.
import { randomBytes } from 'node:crypto';
import { createApp, createInternalApp, defaultLoginLimits } from '../src/server/api.ts';
import { Users } from '../src/server/auth.ts';
import { loadConfig } from '../src/server/config.ts';
import { openDb } from '../src/server/db.ts';
import type { ContainerInspect, ContainerListItem, DockerApi, ExecResult, Stats } from '../src/server/docker.ts';
import { Hub } from '../src/server/hub.ts';
import { silentLogger } from '../src/server/log.ts';
import type { AclAdmin } from '../src/server/dragonfly.ts';
import { ProjectDb, type PgClientLike, type PgPoolLike } from '../src/server/projectdb.ts';
import { ProjectService } from '../src/server/projects.ts';
import type { RecorderStatus } from '../src/server/recorder.ts';
import { EdgeService } from '../src/server/routes.ts';
import { Scope } from '../src/server/scope.ts';
import { StateStore } from '../src/server/state.ts';

export type FakeContainer = { id: string; project: string; service: string; state: string; env: string[]; ip?: string; oneoff?: boolean; startedAt?: string };

export class FakeDocker implements DockerApi {
  containers: FakeContainer[] = [];
  calls: string[] = [];
  execs: { id: string; cmd: string[] }[] = [];
  execAnswer: (cmd: string[]) => ExecResult = () => ({ stdout: '', stderr: '', exitCode: 0 });

  add(c: FakeContainer) {
    this.containers.push(c);
  }
  private get(id: string) {
    const c = this.containers.find((x) => x.id === id);
    if (!c) throw new Error(`no container ${id}`);
    return c;
  }
  async listContainers(filters: string[]): Promise<ContainerListItem[]> {
    const want = filters.map((f) => f.split('='));
    return this.containers
      .filter((c) => want.every(([k, v]) => k === 'com.docker.compose.project' && c.project === v))
      .map((c) => ({
        Id: c.id,
        Names: [`/${c.service}`],
        Image: 'img:1.0',
        State: c.state,
        Status: c.state,
        Created: 1,
        Labels: { 'com.docker.compose.project': c.project, 'com.docker.compose.service': c.service, ...(c.oneoff ? { 'com.docker.compose.oneoff': 'True' } : {}) },
      }));
  }
  async inspect(id: string): Promise<ContainerInspect> {
    const c = this.get(id);
    return {
      Id: c.id,
      Name: `/${c.service}`,
      Created: '',
      RestartCount: 0,
      State: { Status: c.state, Running: c.state === 'running', StartedAt: c.startedAt ?? '2026-10-07T00:00:00Z', FinishedAt: '', ExitCode: 0 },
      Config: { Image: 'img:1.0', Env: c.env, Labels: { 'com.docker.compose.project': c.project }, Tty: false },
      NetworkSettings: { Networks: { hub: { IPAddress: c.ip ?? '' } } },
    };
  }
  async start(id: string) {
    this.calls.push(`start ${id}`);
    this.get(id).state = 'running';
  }
  async stop(id: string, t: number) {
    this.calls.push(`stop ${id} ${t}`);
    this.get(id).state = 'exited';
  }
  async restart(id: string, t: number) {
    this.calls.push(`restart ${id} ${t}`);
    if (this.restartUpdatesStart) this.get(id).startedAt = new Date().toISOString();
  }
  /** Off by default: the panel must not rely on the start time alone (markApplied). */
  restartUpdatesStart = false;
  async exec(id: string, cmd: string[]): Promise<ExecResult> {
    this.execs.push({ id, cmd });
    return this.execAnswer(cmd);
  }
  async logs(id: string, tail: number): Promise<string[]> {
    return [`log of ${id} tail ${tail}`];
  }
  async stats(): Promise<Stats> {
    return { cpuPct: 1, memBytes: 2, memLimit: 3 };
  }
}

export const INTERNAL_TOKEN = 'internal-token-0123456789';

/** Records ACL calls; `fail` makes the next calls throw (Dragonfly down). Passwords are kept to check they never leak. */
export class FakeAcl implements AclAdmin {
  calls: string[] = [];
  passwords = new Map<string, string>();
  enabled = new Map<string, boolean>();
  fail: string | null = null;
  private check() {
    if (this.fail) throw new Error(this.fail);
  }
  async setUser(slug: string, password: string, enabled: boolean) {
    this.check();
    this.calls.push(`setUser ${slug} ${enabled ? 'on' : 'off'}`);
    this.passwords.set(slug, password);
    this.enabled.set(slug, enabled);
  }
  async setEnabled(slug: string, enabled: boolean) {
    this.check();
    this.calls.push(`setEnabled ${slug} ${enabled ? 'on' : 'off'}`);
    this.enabled.set(slug, enabled);
  }
  async deleteUser(slug: string) {
    this.check();
    this.calls.push(`deleteUser ${slug}`);
    this.passwords.delete(slug);
    this.enabled.delete(slug);
  }
  async users() {
    this.check();
    return ['default', ...this.enabled.keys()];
  }
}

/** A fake pg pool: `answer(text, values)` gives the rows; every query is recorded. */
export class FakePg {
  queries: { url: string; text: string; values: unknown[] }[] = [];
  ended: string[] = [];
  answer: (text: string, values: unknown[]) => Record<string, unknown>[] = () => [];
  factory = (url: string): PgPoolLike => ({
    connect: async (): Promise<PgClientLike> => ({
      query: async (cfg) => {
        this.queries.push({ url, text: cfg.text, values: cfg.values ?? [] });
        return { rows: this.answer(cfg.text, cfg.values ?? []) };
      },
      release: () => {},
    }),
    end: async () => void this.ended.push(url),
  });
}

export function makePanel(env: Record<string, string> = {}) {
  const docker = new FakeDocker();
  const cfg = loadConfig({ HUB_MASTER_KEY: randomBytes(32).toString('hex'), HUB_INTERNAL_TOKEN: INTERNAL_TOKEN, HUB_DB_PATH: ':memory:', HUB_WEB_DIR: '/nonexistent', ...env });
  const db = openDb(':memory:');
  const users = new Users(db);
  const state = new StateStore(db, cfg.masterKey);
  const scope = new Scope(docker, 'hubtest', silentLogger);
  const hub = new Hub({ db, scope, state, log: silentLogger, version: 'test' });
  hub.fetchFn = (async () => new Response('{}', { status: 503 })) as typeof fetch;
  const edge = new EdgeService(db, cfg, silentLogger);
  const pushed: unknown[] = [];
  edge.push = async (c) => void pushed.push(c);
  const acl = new FakeAcl();
  const projects = new ProjectService({ db, masterKey: cfg.masterKey, log: silentLogger, acl });
  const pg = new FakePg();
  const projectDb = new ProjectDb(silentLogger, pg.factory);
  projects.lastStart = (id) => hub.startedAt(id);
  projects.pools = projectDb;
  hub.tenants = projects;
  const recorderStatus: RecorderStatus = { ok: true, lastAt: '2026-10-09T00:00:00.000Z', error: null };
  const recorder = { status: () => recorderStatus };
  const limits = defaultLoginLimits();
  const app = createApp({ cfg, db, hub, edge, users, log: silentLogger, limits, projects, projectDb, recorder });
  const internal = createInternalApp({ cfg, hub, log: silentLogger });
  return { docker, cfg, db, users, state, scope, hub, edge, pushed, app, internal, acl, projects, pg, projectDb, recorderStatus };
}

/** A logged-in client: returns fetch-like helpers carrying the session cookie and the CSRF header. */
export async function login(app: ReturnType<typeof makePanel>['app'], user: string, password: string) {
  const res = await app.request('/api/login', {
    method: 'POST',
    headers: { 'Content-Type': 'application/json', 'X-Requested-With': 'hub' },
    body: JSON.stringify({ login: user, password }),
  });
  const cookie = res.headers.get('set-cookie')?.split(';')[0] ?? '';
  const call = (method: string, path: string, body?: unknown, headers: Record<string, string> = {}) =>
    app.request(path, {
      method,
      headers: { Cookie: cookie, 'X-Requested-With': 'hub', ...(body !== undefined ? { 'Content-Type': 'application/json' } : {}), ...headers },
      body: body === undefined ? undefined : JSON.stringify(body),
    });
  return { res, cookie, call };
}

/** GET /internal/env/:id as if from `ip` (the node-server connection info the app reads). */
export function internalGet(internal: ReturnType<typeof makePanel>['internal'], id: string, ip: string, token = INTERNAL_TOKEN) {
  return internal.request(`/internal/env/${id}`, { headers: { 'X-Hub-Token': token } }, { incoming: { socket: { remoteAddress: ip, remotePort: 1, remoteFamily: 'IPv4' } } });
}
