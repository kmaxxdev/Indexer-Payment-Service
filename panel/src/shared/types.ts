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
  source: 'compose' | 'mode' | 'tenants' | 'override'; // tenants = generated from the Projects page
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

// ── v2: projects (docs/PLAN.md, "v2 contract") ──
export type ChainId = 'tron' | 'solana' | 'ton' | 'ethereum' | 'bsc' | 'polygon' | 'base' | 'arbitrum' | 'optimism';

export type ProjectChain = {
  chain: ChainId;
  component: string; // indexer component id, e.g. "tron-indexer"
  enabled: boolean;
  tenantId: number | null; // null = never configured for this chain
  databaseUrl: string | null; // masked ("postgres://••••last4"), null = not set
  sql: string; // the indexer's cold-load query
  walletsSql: string; // the panel's wallets query (columns: address, created_at, label, status)
  serviceSql: string; // the indexer's service wallets query (columns: type, address); '' = off
  stream: string; // "<chain>:deposits:<slug>"
  pending: boolean; // changed since the indexer last started
};
export type ProjectChainInput = {
  enabled?: boolean;
  tenantId?: number | null; // only while the chain has no tenant id yet
  databaseUrl?: string | null; // plain; null = keep, '' = clear
  sql?: string;
  walletsSql?: string;
  serviceSql?: string | null; // null = reset to the default, '' = off (unlike sql/walletsSql, where '' = default)
  stream?: string;
};

export type ProjectSummary = {
  slug: string;
  name: string;
  enabled: boolean;
  createdAt: string;
  tokenLast4: string | null;
  chains: { chain: ChainId; enabled: boolean }[]; // configured chains only
  deposits24h: number; // from the recorder
};
export type ProjectDetail = ProjectSummary & {
  chainsDetail: ProjectChain[]; // all nine chains, in the order of ChainId above
  dragonflyUser: string;
  pending: string[]; // component ids waiting for "Apply"
};
export type ProjectCreated = { project: ProjectDetail; credentials: { token: string; dragonflyPassword: string } };

// `ok`/`error` cover sql and walletsSql only; the service wallets query reports on its own (absent from
// older servers): `service` = its row count (null when off or failed), `serviceError` = why it failed,
// or a warning about rows whose type is not treasury|hotwallet|gaswallet or that have no address.
export type ChainTest = {
  ok: boolean;
  watched: number | null;
  wallets: number | null;
  error: string | null;
  ms: number;
  service?: number | null;
  serviceError?: string | null;
};

export type ConnectInfo = {
  // .env text for the project's payments service; secrets as placeholders <PROJECT_TOKEN>, <DRAGONFLY_PASSWORD>,
  // <NODE_TOKEN>. With TRON enabled, TRON_HTTP_ENDPOINTS points at the hub's node through the edge (/node/tron).
  private: string; // 10.0.5.1 (same server): indexers on their published ports, Dragonfly, the node on the edge's private port
  public: string | null; // https://hub.<domain>/v1/<chain>, /node/tron (null when HUB_PUBLIC_HOST is unset); no Dragonfly line
  notes: string[];
};

export type Wallet = { address: string; createdAt: string | null; label: string | null; status: string | null };
export type WalletPage = { chain: ChainId; total: number | null; items: Wallet[]; error: string | null };

export type Deposit = {
  id: number; // recorder row id (paging cursor)
  chain: ChainId;
  tenant: string;
  txid: string;
  logIndex: string;
  to: string;
  from: string;
  asset: string;
  contract: string;
  amountRaw: string;
  decimals: number | null;
  block: string;
  blockTsMs: number | null;
  recordedAt: string;
};
export type DepositPage = { items: Deposit[]; nextBefore: number | null };

export type ChainStats = {
  chain: ChainId;
  wallets: number | null; // from the project's Postgres (wallets_sql)
  wallets24h: number | null;
  deposits24h: number; // from the recorder
  deposits7d: number;
  watched: Record<string, number> | null; // the indexer's /watch/count for this tenant
  error: string | null;
};
export type ProjectStats = { chains: ChainStats[]; recorder: { ok: boolean; lastAt: string | null; error: string | null } };

// GET /api/apply → ApplyPending; POST /api/apply {components?} → ProjectsApplyResult (a component that
// could not be restarted, e.g. not running or switched off, is in `failed` and stays pending)
export type ApplyPending = { pending: string[] };
export type ProjectsApplyResult = { restarted: string[]; failed: { component: string; error: string }[] };
// GET /api/routes → RoutesList (`system`: generated, read-only, ids "sys:…", updated_at '')
export type RoutesList = {
  routes: Route[];
  system: Route[];
  upstreams: string[];
  lastApply: (ApplyResult & { dirty: boolean }) | null;
  warnings: string[];
};

// ── health, delivery, search, deposit trace (GET /api/health, /api/projects/:slug/delivery,
// /api/search?q=, /api/deposits/:chain/:txid) ──
export type Severity = 'risk' | 'delay' | 'info';
export type Problem = { id: string; severity: Severity; title: string; detail: string; since: string | null; href: string | null };
export type PipelineRow = {
  chain: ChainId;
  component: string;
  enabled: boolean;
  running: boolean;
  provider: string | null; // the component's mode id (null = compose default)
  source: string; // human label of where blocks come from
  lastEventAt: string | null; // last deposit the recorder saw on this chain
  behindSec: number | null; // from the indexer's /status (null = unknown)
  published24h: number;
  readers: { total: number; ok: number; stalled: number }; // project streams on this chain
};
export type ReaderState = 'ok' | 'stalled' | 'no_reader' | 'unknown';
export type ProjectHealth = {
  slug: string;
  name: string;
  enabled: boolean;
  chains: ChainId[];
  readers: { state: ReaderState; pending: number; oldestPendingMs: number | null; detail: string };
  detected24h: number;
  credited24h: number | null;
  notCredited: number | null; // detected > 10 min ago and not credited (null = credit check off/failed)
  lastDepositAt: string | null;
};
export type CapacityRow = { id: string; name: string; used: number | null; total: number | null; unit: string; note: string; level: 'ok' | 'warn' | 'risk' };
export type Health = { verdict: 'ok' | 'degraded' | 'at_risk'; checkedAt: string; problems: Problem[]; pipeline: PipelineRow[]; projects: ProjectHealth[]; capacity: CapacityRow[] };

export type StreamReader = { name: string; pending: number; idleMs: number };
export type DeliveryChain = {
  chain: ChainId;
  stream: string;
  detected24h: number;
  pending: number;
  oldestPendingMs: number | null;
  state: ReaderState;
  readers: StreamReader[];
  credited24h: number | null;
  ignored24h: number | null;
  watched: number | null; // the indexer's /watch/count (deposits)
  inDb: number | null; // count of the chain's cold-load sql in the project's Postgres
};
export type NotCredited = { chain: ChainId; txid: string; logIndex: number; to: string; asset: string; amountRaw: string; decimals: number; detectedAt: string; reason: string };
export type Delivery = { chains: DeliveryChain[]; notCredited: NotCredited[]; creditCheck: 'ok' | 'no_table' | 'error' | 'off'; creditError: string | null };

export type SearchHit = { kind: 'deposit' | 'wallet' | 'project'; project: string | null; chain: ChainId | null; title: string; detail: string; href: string; deposit?: Deposit };
export type SearchResult = { q: string; hits: SearchHit[] };

export type TraceStage = { key: 'block' | 'detected' | 'published' | 'read' | 'credited'; state: 'done' | 'pending' | 'failed' | 'unknown'; at: string | null; detail: string };
export type DepositTrace = { deposit: Deposit; project: string; stages: TraceStage[]; verdict: string; verdictLevel: 'ok' | 'delay' | 'risk' };
