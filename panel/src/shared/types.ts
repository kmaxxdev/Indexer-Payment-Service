// JSON shapes of the panel HTTP API (docs/PLAN.md, "Panel HTTP API"). The server builds these;
// the web UI (panel/web) mirrors them in its own api.ts.

export type Kind = 'node' | 'indexer' | 'observer' | 'store' | 'edge';

export type ContainerInfo = {
  id: string; // short container id
  name: string;
  state: string; // running | exited | restarting | created | paused | dead
  health: string | null; // healthy | unhealthy | starting | null (no healthcheck)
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

export type ModeFieldDef = { name: string; label: string; secret: boolean; required: boolean; placeholder?: string };
export type ModeDef = { id: string; label: string; default?: boolean; fields: ModeFieldDef[]; env: Record<string, string> };

export type EnvRow = {
  key: string;
  default: string | null; // the container (compose) value, masked when secret
  override: string | null; // the manual override ('' = unset), masked when secret
  effective: string | null; // what the component gets on its next start (null = unset), masked when secret
  secret: boolean;
  source: 'compose' | 'mode' | 'override';
  description: string | null; // one line, for keys the panel knows
};

export type ComponentDetail = ComponentSummary & {
  modes: ModeDef[]; // env = the templates ({field}, {public}; '' = unset)
  modeFields: Record<string, string>; // secrets masked as "••••last4"
  env: EnvRow[];
  status: unknown; // raw status JSON from the component (null when none / unreachable)
  statusError: string | null;
  statusAt: string | null;
};

export type Overview = {
  components: ComponentSummary[];
  disk: { usedBytes: number | null; freeBytes: number | null; totalBytes: number | null; measuredAt: string | null };
  versions: { panel: string; tronNode: { running: string | null; latest: string | null; updateAvailable: boolean; mandatory: boolean } | null };
};

export type Release = { tag: string; version: string; name: string | null; publishedAt: string | null; mandatory: boolean; body: string; url: string | null };
export type PruneState = 'idle' | 'requested' | 'running' | 'pending' | 'rollback';
export type PruneEvent = { at: string; event: string; db_gb: number | null; free_gb: number | null; detail: string };

export type TronNode = {
  db: { bytes: number | null; measuredAt: string | null; measuring: boolean };
  fs: { freeBytes: number | null; totalBytes: number | null; usedBytes: number | null; measuredAt: string | null };
  head: { block: number | null; tronGrid: number | null; lag: number | null };
  version: {
    running: string | null;
    latest: string | null;
    updateAvailable: boolean;
    mandatory: boolean; // a newer release is flagged "Mandatory upgrade"
    releases: Release[]; // newer than the running version, newest first
    checkedAt: string | null;
    error: string | null;
  };
  prune: { state: PruneState; pending: Record<string, string> | null; flags: string[]; error: string | null };
  history: PruneEvent[]; // newest first, at most 50
  settings: EnvRow[]; // PRUNE_* (edit through PUT /api/components/tron-node/env)
};

export type Route = {
  id: string;
  host: string; // '' = any host
  path_prefix: string;
  strip_prefix: boolean;
  upstream: string; // "service:port" or "http(s)://host:port"
  auth: 'none' | 'token';
  auth_header: string;
  token_ids: string[];
  allow_ips: string[];
  enabled: boolean;
  note: string;
  updated_at: string;
};
export type RouteInput = Omit<Route, 'id' | 'updated_at'>;
export type ApplyResult = { ok: boolean; at: string | null; error: string | null };

export type Token = { id: string; name: string; source: 'panel' | 'env'; createdAt: string | null; last4: string | null; usedBy: string[] };
export type User = { login: string; createdAt: string | null; lastLoginAt: string | null; disabled: boolean; sessions: number };
export type AuditEntry = { id: string; at: string; user: string | null; ip: string | null; action: string; target: string | null; detail: string | null };
