// The panel's view of the stack: polls containers, statuses, stats and disk; builds the API shapes;
// runs component actions. Everything Docker goes through Scope (own project + registry ids only).

import { COMPONENTS, getComponent, isTenantKey, type ComponentDef } from './components.ts';
import { containerIps, type ContainerInspect, type ContainerListItem, type Stats } from './docker.ts';
import { normIp } from './net.ts';
import { kvGet, kvSet, type DB } from './db.ts';
import { HttpError } from './errors.ts';
import type { Logger } from './log.ts';
import { isSecretKey, maskValue } from './mask.ts';
import { effectiveEnv, envRows, parseContainerEnv, wrapperBody, type EffectiveEntry } from './overlay.ts';
import type { Scope } from './scope.ts';
import type { StateStore } from './state.ts';
import { summarizeIndexer, summarizeObserver, summarizeTronNode, type Health } from './status.ts';
import {
  blockNumber,
  javaTronReleases,
  newerReleases,
  nodeInfoSummary,
  parseDf,
  parseDu,
  parseHistory,
  parsePruneFlags,
  tronGridHead,
  type PruneFlags,
} from './tron.ts';
import type { ComponentDetail, ComponentSummary, ContainerInfo, Overview, TronNode } from '../shared/types.ts';

type Live = {
  list: ContainerListItem | null;
  inspect: ContainerInspect | null;
  stats: Stats | null;
  health: Health | null;
  status: unknown;
  statusError: string | null;
  statusAt: string | null;
  version: string | null;
};

type DiskEntry = { bytes: number; measuredAt: string };
type DfEntry = { totalBytes: number; usedBytes: number; freeBytes: number; measuredAt: string };

export const POLL_MS = 15_000;
export const STATS_MS = 30_000;
export const DISK_MS = 30 * 60_000;
export const DF_MS = 5 * 60_000;

/** The tenants layer of the overlay (projects.ts): null for a component without a chain. */
export type TenantSource = {
  tenantEnv(componentId: string): Record<string, string> | null;
  tenantNotes(componentId: string): Record<string, string>;
};

const emptyLive = (): Live => ({ list: null, inspect: null, stats: null, health: null, status: null, statusError: null, statusAt: null, version: null });

export class Hub {
  readonly db: DB;
  readonly scope: Scope;
  readonly state: StateStore;
  private readonly log: Logger;
  readonly version: string;
  private live = new Map<string, Live>();
  private measuring = new Set<string>();
  private prune: { flags: PruneFlags | null; error: string | null; head: number | null; gridHead: number | null } = {
    flags: null,
    error: null,
    head: null,
    gridHead: null,
  };
  private timers: NodeJS.Timeout[] = [];
  private stopped = false;
  private lastDfAt = 0;
  /** fetch used for component status calls (tests replace it). */
  fetchFn: typeof fetch = fetch;
  /** Projects → TENANT_* keys of the indexers (set after construction; null = no tenants layer). */
  tenants: TenantSource | null = null;

  constructor(opts: { db: DB; scope: Scope; state: StateStore; log: Logger; version: string }) {
    this.db = opts.db;
    this.scope = opts.scope;
    this.state = opts.state;
    this.log = opts.log;
    this.version = opts.version;
    for (const c of COMPONENTS) this.live.set(c.id, emptyLive());
  }

  private l(id: string): Live {
    let v = this.live.get(id);
    if (!v) this.live.set(id, (v = emptyLive()));
    return v;
  }

  // ── loops ──
  start(): void {
    const loop = (name: string, ms: number, fn: () => Promise<void>, firstDelay = 0) => {
      const tick = async () => {
        if (this.stopped) return;
        try {
          await fn();
        } catch (e) {
          this.log.warn(`${name}: ${(e as Error).message}`);
        }
        if (!this.stopped) this.timers.push(setTimeout(tick, ms));
      };
      this.timers.push(setTimeout(tick, firstDelay));
    };
    loop('poll', POLL_MS, () => this.poll());
    loop('stats', STATS_MS, () => this.pollStats(), 5_000);
    loop('disk', DISK_MS, () => this.measureAll(), 60_000);
    loop('releases', 3600_000, async () => void (await javaTronReleases(this.db)), 10_000);
  }

  stop(): void {
    this.stopped = true;
    for (const t of this.timers) clearTimeout(t);
  }

  /** Container list + inspect + status calls for every component. */
  async poll(): Promise<void> {
    const containers = await this.scope.containers();
    await Promise.all(
      COMPONENTS.map(async (def) => {
        const live = this.l(def.id);
        const c = containers.get(def.service) ?? null;
        live.list = c;
        if (!c) {
          Object.assign(live, emptyLive());
          return;
        }
        try {
          live.inspect = await this.scope.docker.inspect(c.Id);
        } catch (e) {
          this.log.warn(`inspect ${def.id}: ${(e as Error).message}`);
        }
        try {
          await this.pollStatus(def, live);
        } catch (e) {
          live.statusError = (e as Error).message;
        }
      }),
    );
  }

  private running(live: Live): boolean {
    return live.inspect ? live.inspect.State.Running : live.list?.State === 'running';
  }

  private async getJson(url: string, init: RequestInit = {}): Promise<{ ok: boolean; status: number; body: unknown }> {
    const res = await this.fetchFn(url, { ...init, signal: AbortSignal.timeout(5000) });
    const text = await res.text();
    let body: unknown = text;
    try {
      body = JSON.parse(text);
    } catch {
      /* plain text */
    }
    return { ok: res.ok, status: res.status, body };
  }

  private async pollStatus(def: ComponentDef, live: Live): Promise<void> {
    if (!def.statusKind || !def.url) return;
    if (!this.running(live) || !this.enabled(def.id)) {
      live.health = null;
      live.status = null;
      live.statusError = null;
      if (def.id === 'tron-node') this.prune.head = null;
      if (def.id === 'tron-node' && this.running(live)) await this.pollPruneFlags();
      return;
    }
    const at = new Date().toISOString();
    try {
      if (def.statusKind === 'indexer') {
        const r = await this.indexerCall(def.id, '/status');
        if (!r.ok) throw new Error(`status: HTTP ${r.status}`);
        live.status = r.body;
        live.health = summarizeIndexer(r.body);
        live.version = typeof (r.body as any)?.version === 'string' ? (r.body as any).version : null;
      } else if (def.statusKind === 'tron-node') {
        const post = { method: 'POST', headers: { 'Content-Type': 'application/json' }, body: '{}' };
        const [info, now, grid] = await Promise.all([
          this.getJson(`${def.url}/wallet/getnodeinfo`, post),
          this.getJson(`${def.url}/wallet/getnowblock`, post),
          tronGridHead(),
        ]);
        if (!info.ok) throw new Error(`getnodeinfo: HTTP ${info.status}`);
        const head = now.ok ? blockNumber(now.body) : null;
        this.prune.head = head;
        this.prune.gridHead = grid;
        const sum = nodeInfoSummary(info.body);
        live.status = { nodeInfo: sum, head, tronGridHead: grid, lag: head !== null && grid !== null ? Math.max(0, grid - head) : null };
        live.version = typeof sum.codeVersion === 'string' ? sum.codeVersion : null;
        live.health = summarizeTronNode(head, grid);
      } else if (def.statusKind === 'observer') {
        const r = await this.getJson(`${def.url}/health`);
        const eff = this.effective(def.id);
        const token = eff.get('HEALTH_INTERNAL_TOKEN')?.value || eff.get('OBSERVER_API_KEY')?.value;
        let stats: unknown = null;
        if (token) {
          try {
            const s = await this.getJson(`${def.url}/internal/health-stats`, { headers: { Authorization: `Bearer ${token}` } });
            if (s.ok) stats = s.body;
          } catch {
            /* optional */
          }
        }
        live.status = { health: typeof r.body === 'string' ? r.body.slice(0, 200) : r.body, stats };
        live.version = typeof (stats as any)?.version === 'string' ? (stats as any).version : null;
        live.health = summarizeObserver(r.ok, stats);
      }
      live.statusError = null;
    } catch (e) {
      const msg = (e as Error).name === 'TimeoutError' ? 'status call timed out' : (e as Error).message;
      live.statusError = msg;
      live.status = null;
      live.health = { ok: false, summary: msg.slice(0, 200) };
      if (def.id === 'tron-node') this.prune.head = null;
    } finally {
      live.statusAt = at;
    }
    if (def.id === 'tron-node') await this.pollPruneFlags();
  }

  /** GET <indexer>/<path> with its admin token (effective env) as X-Indexer-Token. */
  async indexerCall(id: string, pathAndQuery: string): Promise<{ ok: boolean; status: number; body: unknown }> {
    const def = this.scope.def(id);
    if (def.statusKind !== 'indexer' || !def.url) throw new HttpError(400, 'not_an_indexer', `${id} is not an indexer`);
    const eff = this.effective(def.id);
    const token = (def.adminTokenKeys ?? []).map((k) => eff.get(k)?.value).find((v) => v);
    return this.getJson(`${def.url}${pathAndQuery}`, { headers: token ? { 'X-Indexer-Token': token } : {} });
  }

  /** The last raw /status JSON of a component (null when none / not running). */
  liveStatus(id: string): unknown {
    return this.l(id).status;
  }

  /** When the component's container last started (docker inspect), null when unknown. */
  startedAt(id: string): string | null {
    const ins = this.l(id).inspect;
    if (!ins?.State.StartedAt || ins.State.StartedAt.startsWith('0001-')) return null;
    return ins.State.StartedAt;
  }

  private async pollPruneFlags(): Promise<void> {
    const before = this.prune.flags?.state ?? null;
    try {
      const r = await this.scope.exec('tron-node', ['sh', '-c', 'ls -a /snapshot; echo "#--pending--#"; cat /snapshot/.prune-pending 2>/dev/null; true'], 20_000);
      const [ls, pending] = r.stdout.split('#--pending--#');
      this.prune.flags = parsePruneFlags(ls ?? '', pending ?? '');
      this.prune.error = null;
    } catch (e) {
      this.prune.error = (e as Error).message;
      return;
    }
    const after = this.prune.flags.state;
    if (before && before !== 'idle' && after === 'idle') {
      this.log.info('tron-node: prune finished, measuring the database again');
      void this.measure('tron-node', true);
    }
    if (Date.now() - this.lastDfAt > DF_MS) await this.measureDf().catch(() => {});
  }

  async pollStats(): Promise<void> {
    await Promise.all(
      COMPONENTS.map(async (def) => {
        const live = this.l(def.id);
        if (!live.list || !this.running(live)) {
          live.stats = null;
          return;
        }
        try {
          live.stats = await this.scope.docker.stats(live.list.Id);
        } catch (e) {
          live.stats = null;
          this.log.warn(`stats ${def.id}: ${(e as Error).message}`);
        }
      }),
    );
  }

  // ── disk ──
  async measureAll(): Promise<void> {
    for (const def of COMPONENTS) if (def.dataPaths.length) await this.measure(def.id).catch((e) => this.log.warn(`du ${def.id}: ${(e as Error).message}`));
  }

  isMeasuring(id: string): boolean {
    return this.measuring.has(id);
  }

  /** du -sk of the data paths (and df of /snapshot for the node), cached in kv. */
  async measure(id: string, withDf = false): Promise<void> {
    const def = this.scope.def(id);
    if (!def.dataPaths.length || this.measuring.has(id)) return;
    this.measuring.add(id);
    try {
      let total = 0;
      for (const p of def.dataPaths) {
        const r = await this.scope.exec(id, ['du', '-sk', p], 20 * 60_000);
        const b = parseDu(r.stdout);
        if (b === null) throw new Error(`du ${p}: ${(r.stderr || r.stdout).trim().slice(0, 200) || 'no output'}`);
        total += b;
      }
      kvSet(this.db, `disk:${id}`, { bytes: total, measuredAt: new Date().toISOString() } satisfies DiskEntry);
      if (id === 'tron-node' || withDf) await this.measureDf();
    } finally {
      this.measuring.delete(id);
    }
  }

  async measureDf(): Promise<void> {
    this.lastDfAt = Date.now();
    const r = await this.scope.exec('tron-node', ['df', '-Pk', '/snapshot'], 30_000);
    const d = parseDf(r.stdout);
    if (d) kvSet(this.db, 'df:tron-node:/snapshot', { ...d, measuredAt: new Date().toISOString() } satisfies DfEntry);
  }

  private disk(id: string): DiskEntry | null {
    return kvGet<DiskEntry>(this.db, `disk:${id}`)?.value ?? null;
  }

  // ── state ──
  /** The compose default: off when the container env has HUB_DISABLED=1; without an inspectable
   *  container, the registry default (the observer off, everything else on). */
  enabledDefault(id: string): boolean {
    const ins = this.l(id).inspect;
    if (!ins) return getComponent(id)?.defaultEnabled ?? true;
    return parseContainerEnv(ins.Config.Env).HUB_DISABLED !== '1';
  }

  enabled(id: string): boolean {
    return this.state.get(id)?.enabled ?? this.enabledDefault(id);
  }

  composeEnv(id: string): Record<string, string> {
    return parseContainerEnv(this.l(id).inspect?.Config.Env);
  }

  /** The generated TENANT_* layer ({} for a component without a chain or without projects wired). */
  tenantEnv(id: string): Record<string, string> {
    return this.tenants?.tenantEnv(id) ?? {};
  }

  /** Manual overrides; on an indexer, stale TENANT_* overrides (from before v2) are inert. */
  overrides(def: ComponentDef): Record<string, string> {
    const o = this.state.overrides(def.id);
    if (def.chain) for (const k of Object.keys(o)) if (isTenantKey(k)) delete o[k];
    return o;
  }

  effective(id: string): Map<string, EffectiveEntry> {
    const def = this.scope.def(id);
    const s = this.state.get(id);
    return effectiveEnv(this.composeEnv(id), this.state.modeEnv(def, s), this.overrides(def), this.tenantEnv(id));
  }

  /** Body of GET /internal/env/:id. */
  wrapperEnv(id: string): string {
    const def = getComponent(id);
    if (!def) throw new HttpError(404, 'unknown_component', 'unknown component');
    const s = this.state.get(id);
    return wrapperBody(id, s?.mode ?? null, this.state.modeEnv(def, s), this.overrides(def), s && s.enabled !== null ? !s.enabled : null, this.tenantEnv(id));
  }

  /** Fresh inspect for a detail view (env changes after a redeploy show at once). */
  async refreshOne(id: string): Promise<void> {
    const def = this.scope.def(id);
    const live = this.l(id);
    try {
      const c = (await this.scope.containers()).get(def.service) ?? null;
      live.list = c;
      live.inspect = c ? await this.scope.docker.inspect(c.Id) : null;
    } catch (e) {
      this.log.warn(`refresh ${id}: ${(e as Error).message}`);
    }
  }

  // ── shapes ──
  private containerInfo(def: ComponentDef, live: Live): ContainerInfo | null {
    if (!live.list) return null;
    const ins = live.inspect;
    const image = ins?.Config.Image ?? live.list.Image;
    const labels = ins?.Config.Labels ?? live.list.Labels ?? {};
    const tag = image.includes(':') && !image.includes('@') ? image.slice(image.lastIndexOf(':') + 1) : null;
    const version = live.version ?? labels['org.opencontainers.image.version'] ?? (tag && tag !== 'latest' ? tag : null);
    return {
      id: live.list.Id.slice(0, 12),
      name: (ins?.Name ?? live.list.Names[0] ?? '').replace(/^\//, ''),
      state: ins?.State.Status ?? live.list.State,
      health: ins?.State.Health?.Status ?? null,
      startedAt: ins?.State.StartedAt ?? '',
      image,
      restartCount: ins?.RestartCount ?? 0,
      version,
    };
  }

  summary(def: ComponentDef): ComponentSummary {
    const live = this.l(def.id);
    const s = this.state.get(def.id);
    return {
      id: def.id,
      label: def.label,
      kind: def.kind,
      enabled: s?.enabled ?? this.enabledDefault(def.id),
      mode: s?.mode ?? null,
      container: this.containerInfo(def, live),
      stats: live.stats,
      disk: this.disk(def.id),
      health: live.health,
    };
  }

  overview(): Overview {
    const df = kvGet<DfEntry>(this.db, 'df:tron-node:/snapshot')?.value ?? null;
    const releases = kvGet<{ releases: TronNode['version']['releases'] }>(this.db, 'gh:java-tron:releases')?.value.releases ?? [];
    const running = this.l('tron-node').version;
    const newer = newerReleases(releases, running);
    return {
      components: COMPONENTS.map((d) => this.summary(d)),
      disk: {
        usedBytes: this.disk('tron-node')?.bytes ?? null,
        freeBytes: df?.freeBytes ?? null,
        totalBytes: df?.totalBytes ?? null,
        measuredAt: df?.measuredAt ?? null,
      },
      versions: {
        panel: this.version,
        tronNode: {
          running,
          latest: releases[0]?.version ?? null,
          updateAvailable: newer.length > 0,
          mandatory: newer.some((r) => r.mandatory),
        },
      },
    };
  }

  async detail(id: string): Promise<ComponentDetail> {
    const def = this.scope.def(id);
    await this.refreshOne(id);
    const live = this.l(id);
    const s = this.state.get(id);
    const modeFields: Record<string, string> = {};
    if (s?.mode) {
      const mdef = def.modes.find((m) => m.id === s.mode);
      for (const f of mdef?.fields ?? []) {
        const v = s.fields[s.mode]?.[f.name];
        if (v !== undefined) modeFields[f.name] = f.secret ? maskValue(v) : v;
      }
    }
    return {
      ...this.summary(def),
      modes: def.modes.map((m) => ({ id: m.id, label: m.label, ...(m.default ? { default: true } : {}), fields: m.fields, env: m.env })),
      modeFields,
      env: envRows(def, this.composeEnv(id), this.state.modeEnv(def, s), this.overrides(def), this.tenantEnv(id), this.tenants?.tenantNotes(id) ?? {}),
      status: live.status,
      statusError: live.statusError,
      statusAt: live.statusAt,
    };
  }

  /** The unmasked effective value of one key (for the audited reveal). */
  revealEnv(id: string, key: string): string | null {
    return this.effective(id).get(key)?.value ?? null;
  }

  revealModeField(id: string, field: string): string | null {
    const s = this.state.get(id);
    if (!s?.mode) return null;
    return s.fields[s.mode]?.[field] ?? null;
  }

  async tronNode(): Promise<TronNode> {
    const def = this.scope.def('tron-node');
    const live = this.l('tron-node');
    let history: TronNode['history'] = [];
    let historyError: string | null = null;
    if (live.list && this.running(live)) {
      await this.pollPruneFlags();
      try {
        const r = await this.scope.exec('tron-node', ['sh', '-c', 'tail -n 50 /snapshot/.prune-history.jsonl 2>/dev/null; true'], 20_000);
        history = parseHistory(r.stdout);
      } catch (e) {
        historyError = (e as Error).message;
      }
    }
    const rel = await javaTronReleases(this.db);
    const running = live.version;
    const newer = newerReleases(rel.releases, running);
    const disk = this.disk('tron-node');
    const df = kvGet<DfEntry>(this.db, 'df:tron-node:/snapshot')?.value ?? null;
    const s = this.state.get('tron-node');
    const head = this.prune.head;
    const grid = this.prune.gridHead ?? (await tronGridHead());
    return {
      db: { bytes: disk?.bytes ?? null, measuredAt: disk?.measuredAt ?? null, measuring: this.measuring.has('tron-node') },
      fs: { freeBytes: df?.freeBytes ?? null, totalBytes: df?.totalBytes ?? null, usedBytes: df?.usedBytes ?? null, measuredAt: df?.measuredAt ?? null },
      head: { block: head, tronGrid: grid, lag: head !== null && grid !== null ? Math.max(0, grid - head) : null },
      version: {
        running,
        latest: rel.releases[0]?.version ?? null,
        updateAvailable: newer.length > 0,
        mandatory: newer.some((r) => r.mandatory),
        releases: newer,
        checkedAt: rel.checkedAt,
        error: rel.error,
      },
      prune: {
        state: this.prune.flags?.state ?? 'idle',
        pending: this.prune.flags?.pending ?? null,
        flags: this.prune.flags?.flags ?? [],
        error: this.prune.error ?? historyError,
      },
      history,
      settings: envRows(def, this.composeEnv('tron-node'), this.state.modeEnv(def, s), this.state.overrides('tron-node')).filter((r) =>
        r.key.startsWith('PRUNE_'),
      ),
    };
  }

  /** touch /snapshot/.prune-requested, unless a prune is already requested, running or pending. */
  async requestPrune(): Promise<void> {
    const r = await this.scope.exec('tron-node', ['sh', '-c', 'ls -a /snapshot; echo "#--pending--#"; cat /snapshot/.prune-pending 2>/dev/null; true'], 20_000);
    const [ls, pending] = r.stdout.split('#--pending--#');
    const flags = parsePruneFlags(ls ?? '', pending ?? '');
    this.prune.flags = flags;
    if (flags.state !== 'idle') throw new HttpError(409, 'prune_busy', `a prune is already ${flags.state}`);
    const t = await this.scope.exec('tron-node', ['touch', '/snapshot/.prune-requested'], 20_000);
    if (t.exitCode !== 0) throw new HttpError(502, 'exec_failed', `touch failed: ${t.stderr.trim().slice(0, 200)}`);
    this.prune.flags = { ...flags, state: 'requested', flags: [...flags.flags, 'requested'] };
  }

  // ── actions ──
  async action(id: string, action: 'start' | 'stop' | 'restart'): Promise<void> {
    const def = this.scope.def(id);
    if (action !== 'stop' && def.wrapped && !this.enabled(id)) {
      throw new HttpError(409, 'disabled', `${id} is switched off: switch it on first`);
    }
    if (action === 'start') await this.scope.start(id);
    else if (action === 'stop') await this.scope.stop(id);
    else await this.scope.restart(id);
    await this.refreshOne(id);
  }

  /** Save the flag, then start (on) or stop (off) the container. */
  async setEnabled(id: string, enabled: boolean, actor: string | null): Promise<void> {
    this.scope.def(id);
    await this.refreshOne(id);
    this.state.setEnabled(id, enabled, actor);
    const live = this.l(id);
    if (!live.list) return;
    if (enabled) {
      // a wrapped component idling in the wrapper picks the flag up on its next fetch (≤ 30 s);
      // a stopped container is started.
      if (!this.running(live)) await this.scope.start(id);
    } else if (this.running(live)) {
      await this.scope.stop(id);
    }
    await this.refreshOne(id);
  }

  secretKeys(id: string): string[] {
    return [...this.effective(id).keys()].filter(isSecretKey);
  }

  /** 409 prune_in_progress when tron-node has a prune requested/running/pending (unless forced). */
  async assertNoPrune(id: string, force: boolean): Promise<void> {
    if (id !== 'tron-node' || force) return;
    const live = this.l('tron-node');
    if (!live.list || !this.running(live)) return; // nothing can be checked (or stopped)
    try {
      await this.pollPruneFlags();
    } catch {
      /* keep the last known state */
    }
    const st = this.prune.flags?.state ?? 'idle';
    if (st === 'requested' || st === 'running' || st === 'pending' || st === 'rollback')
      throw new HttpError(409, 'prune_in_progress', `a prune is ${st} on tron-node; stopping or restarting it now can break the swap (pass force to do it anyway)`);
  }

  // ── /internal/env source check ──
  private ipCache = new Map<string, { ips: string[]; at: number }>();

  /** Is `ip` an address of the container of component `id` (own project)? Cached 30 s, re-resolved on a miss. */
  async isComponentAddress(id: string, ip: string): Promise<boolean> {
    const def = getComponent(id);
    if (!def || !this.scope.project) return false;
    const want = normIp(ip);
    const lookup = async () => {
      const c = (await this.scope.containers()).get(def.service);
      const ips = c ? containerIps(await this.scope.docker.inspect(c.Id)).map(normIp) : [];
      this.ipCache.set(id, { ips, at: Date.now() });
      return ips;
    };
    const cached = this.ipCache.get(id);
    if (cached && Date.now() - cached.at < 30_000 && cached.ips.includes(want)) return true;
    if (cached && Date.now() - cached.at < 1_000) return false; // just resolved: no hammering
    try {
      return (await lookup()).includes(want);
    } catch (e) {
      this.log.warn(`internal env ${id}: cannot resolve the container (${(e as Error).message})`);
      return false;
    }
  }
}
