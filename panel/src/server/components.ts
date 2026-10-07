// The components registry (docs/PLAN.md, "Components registry"). The panel only ever acts on these
// ids, and only on containers of its own compose project whose service label matches `service`.

import type { Kind, ModeDef } from '../shared/types.ts';

export type EnvDoc = Record<string, string>;

export type StatusKind = 'indexer' | 'tron-node' | 'observer';

export type ComponentDef = {
  id: string;
  label: string;
  kind: Kind;
  service: string;
  url: string | null;
  statusKind: StatusKind | null;
  /** Env keys holding the indexer admin token, first set wins. */
  adminTokenKeys?: string[];
  dataPaths: string[];
  stopTimeoutS: number;
  /** Started through hub/with-config.sh (reads /internal/env). */
  wrapped: boolean;
  /** On/off when neither the panel nor the container env says (container not inspectable). */
  defaultEnabled?: boolean;
  modes: ModeDef[];
  /** Keys the component reads, with one-line descriptions (shown even when unset). */
  env: EnvDoc;
  /** Ports offered as edge route upstreams ("service:port"). */
  ports: number[];
};

/** Public RPC endpoints (the evm-indexer's own defaults, indexers/evm/src/config.rs). */
export const PUBLIC_RPC: Record<'ethereum' | 'bsc', string> = {
  ethereum: 'https://ethereum-rpc.publicnode.com',
  bsc: 'https://bsc-rpc.publicnode.com',
};

/** Env keys whose value is a comma list: empty elements are dropped after the template fills it. */
export const LIST_KEYS = new Set(['EVM_RPC_URLS', 'TRON_HTTP_ENDPOINTS']);

/** Keys owned by the wrapper protocol: never overridden from the panel. */
export const RESERVED_KEYS = new Set(['HUB_COMPONENT', 'HUB_PANEL_URL', 'HUB_INTERNAL_TOKEN', 'HUB_DISABLED']);

/** Keys that change how a shell, the dynamic loader or a runtime starts: never overridden. */
export const DANGEROUS_KEYS = new Set([
  'BASH_ENV',
  'ENV',
  'JAVA_TOOL_OPTIONS',
  '_JAVA_OPTIONS',
  'JDK_JAVA_OPTIONS',
  'PATH',
  'IFS',
  'PS4',
  'SHELLOPTS',
  'BASHOPTS',
  'PROMPT_COMMAND',
  'HOME',
  'TMPDIR',
  'NODE_OPTIONS',
  'GODEBUG',
]);

export function isReservedKey(key: string): boolean {
  return RESERVED_KEYS.has(key) || key.startsWith('HUB_') || DANGEROUS_KEYS.has(key) || key.startsWith('LD_');
}

const NON_NEG_INT = /^(0|[1-9][0-9]{0,8})$/;

/** Value rules for settings a script parses (null = fine). */
export function validateSetting(component: string, key: string, value: string): string | null {
  if (value === '' || component !== 'tron-node') return null;
  switch (key) {
    case 'PRUNE_AT_GB':
    case 'PRUNE_MIN_FREE_GB':
    case 'PRUNE_SYNC_TIMEOUT_S':
      return NON_NEG_INT.test(value) ? null : 'must be a non-negative integer';
    case 'PRUNE_HOUR':
      return NON_NEG_INT.test(value) && Number(value) <= 23 ? null : 'must be an hour 0-23';
    case 'PRUNE_HEAP':
      return /^[0-9]+[mMgG]$/.test(value) ? null : 'must look like 8g or 4096m';
  }
  return null;
}

const WRAPPER_ENV: EnvDoc = {
  HUB_COMPONENT: 'Component id the wrapper asks the panel for (set by compose).',
  HUB_PANEL_URL: 'Panel internal URL the wrapper fetches the overlay from (default http://panel:8081).',
  HUB_INTERNAL_TOKEN: 'Shared token the wrapper sends as X-Hub-Token.',
  HUB_DISABLED: 'Compose default on/off: 1 = off until switched on in the panel.',
};

const TENANT_ENV: EnvDoc = {
  TENANT_IDS: 'Comma list of tenant ids (one Postgres + one output stream each).',
  TENANT_0_NAME: 'Tenant 0 name (stream suffix, /watch?name=).',
  TENANT_0_DATABASE_URL: "Tenant 0 Postgres URL (read-only: the watched addresses query).",
  TENANT_0_SQL: 'Tenant 0 watched-address query (default per chain).',
  TENANT_0_STREAM: 'Tenant 0 output stream (default <chain>:deposits:<name>).',
};

const INDEXER_COMMON: EnvDoc = {
  DRAGONFLY_URL: "The indexer's own Dragonfly: cursor, registry and every tenant's output stream.",
  INDEXER_ADMIN_TOKEN: 'If set, /status, /watch, /reload require it in X-Indexer-Token (payments sends it).',
  INDEXER_RELOAD_INTERVAL_MS: 'Tenant SQL re-run interval, ms (the backstop behind /watch).',
};

const BACKFILL_ENV = (p: string): EnvDoc => ({
  INDEXER_BACKFILL_INTERVAL_MS: 'Backfill pass interval, ms.',
  INDEXER_BACKFILL_MAX_ADDRESSES: 'Recent (hot) addresses walked per backfill pass.',
  INDEXER_BACKFILL_SWEEP_ADDRESSES: 'Idle addresses swept per backfill pass.',
  INDEXER_BACKFILL_RECENT_HOURS: 'Addresses registered within this many hours count as recent.',
  INDEXER_BACKFILL_SINCE_MS: 'Ignore history older than this unix ms (0 = no limit).',
  [`${p}_INDEXER_ADMIN_TOKEN`]: `Wins over INDEXER_ADMIN_TOKEN for this indexer.`,
  [`${p}_INDEXER_PORT`]: 'HTTP port of the registry / status API.',
});

const EVM_ENV = (chain: 'ethereum' | 'bsc'): EnvDoc => ({
  EVM_CHAIN: 'ethereum | bsc: the network label on every deposit and every default.',
  EVM_RPC_URLS: `JSON-RPC endpoints, comma list, first preferred (unset: ${PUBLIC_RPC[chain]}).`,
  EVM_RPS: 'Requests per second across all endpoints (unset: no throttle).',
  EVM_TOKENS: 'SYMBOL:0xCONTRACT:DECIMALS list (default: USDT).',
  EVM_FINALITY: 'finalized (default) | safe | N (latest − N).',
  EVM_NATIVE: 'Watch native ETH / BNB transfers (true/false).',
  EVM_NATIVE_MODE: 'blocks | balances (default: ethereum blocks, bsc balances).',
  EVM_BALANCE_SCAN_SECS: 'balances mode: seconds between rounds.',
  EVM_BALANCE_BATCH: 'balances mode: addresses per eth_call (1..15000).',
  EVM_POLL_MS: 'Head poll interval, ms (ethereum 12000, bsc 3000).',
  EVM_MAX_RANGE: 'Max blocks per eth_getLogs (ethereum 50, bsc 100).',
  EVM_RECENT_BLOCKS: 'Recent-block window kept for late registrations (ethereum 600, bsc 8000).',
  EVM_BOOT_REWIND: 'Blocks re-read before the saved cursor after a restart (0 disables).',
  EVM_FETCH_CONCURRENCY: 'Parallel block fetches while catching up.',
  EVM_START_BLOCK: 'First block on a first boot only (default: the finalized head).',
  EVM_HEALTH_STALE_SECS: '/health turns 503 when the cursor has not moved for this long.',
  EVM_INDEXER_PORT: 'HTTP port (ethereum 21043, bsc 21044).',
  EVM_INDEXER_ADMIN_TOKEN: 'Wins over INDEXER_ADMIN_TOKEN.',
  EVM_RELOAD_INTERVAL_MS: 'Wins over INDEXER_RELOAD_INTERVAL_MS.',
  EVM_TENANT_IDS: 'Wins over TENANT_IDS (EVM_TENANT_<n>_* wins over TENANT_<n>_*).',
  ...INDEXER_COMMON,
  ...TENANT_ENV,
});

const evmModes = (chain: 'ethereum' | 'bsc'): ModeDef[] => [
  {
    id: 'quicknode',
    label: 'QuickNode + public fallback',
    fields: [{ name: 'url', label: 'QuickNode URL', secret: true, required: true, placeholder: 'https://….quiknode.pro/<key>/' }],
    env: { EVM_RPC_URLS: '{url},{public}' },
  },
  {
    id: 'own',
    label: 'Own node',
    fields: [{ name: 'url', label: 'RPC URL', secret: false, required: true, placeholder: 'http://host:8545' }],
    env: { EVM_RPC_URLS: '{url}' },
  },
  { id: 'public', label: `Public node (${new URL(PUBLIC_RPC[chain]).host})`, fields: [], env: { EVM_RPC_URLS: '{public}' } },
];

const DRAGONFLY_ENV: EnvDoc = {};

const dragonfly = (chain: string, label: string): ComponentDef => ({
  id: `${chain}-dragonfly`,
  label: `Dragonfly (${label})`,
  kind: 'store',
  service: `${chain}-dragonfly`,
  url: null,
  statusKind: null,
  dataPaths: ['/data'],
  stopTimeoutS: 30,
  wrapped: false,
  modes: [],
  env: DRAGONFLY_ENV,
  ports: [6379],
});

export const COMPONENTS: ComponentDef[] = [
  {
    id: 'tron-node',
    label: 'TRON node (java-tron Lite)',
    kind: 'node',
    service: 'tron-node',
    url: 'http://tron-node:8090',
    statusKind: 'tron-node',
    dataPaths: ['/snapshot/output-directory/database'],
    stopTimeoutS: 180,
    wrapped: true,
    modes: [],
    env: {
      ...WRAPPER_ENV,
      SNAPSHOT_URL: 'Lite snapshot tarball URL for the first boot (default: the latest from SNAPSHOT_BASE).',
      SNAPSHOT_BASE: 'Snapshot server the latest lite snapshot is picked from.',
      CONFIG_URL: 'java-tron mainnet config fetched on the first boot.',
      P2P_PORT: 'P2P listen port (must match the host port mapping).',
      NODE_HTTP_QPS: 'Per-API HTTP rate limit the node grants (qps).',
      PRUNE_AT_GB: 'Prune automatically when the database exceeds this many GB (0 = only on request).',
      PRUNE_HOUR: 'UTC hour of the daily automatic prune check.',
      PRUNE_MIN_FREE_GB: 'Free space required on /snapshot before a prune starts (GB).',
      PRUNE_HEAP: 'Java heap of the Toolkit while splitting the lite snapshot (e.g. 8g).',
      PRUNE_SYNC_TIMEOUT_S: 'Seconds the pruned database has to follow the chain before a rollback.',
    },
    ports: [8090, 8091],
  },
  {
    id: 'tron-indexer',
    label: 'TRON indexer',
    kind: 'indexer',
    service: 'tron-indexer',
    url: 'http://tron-indexer:21040',
    statusKind: 'indexer',
    adminTokenKeys: ['INDEXER_ADMIN_TOKEN'],
    dataPaths: [],
    stopTimeoutS: 30,
    wrapped: true,
    modes: [
      {
        id: 'own',
        label: 'Own node (tron-node)',
        default: true,
        fields: [],
        env: { TRON_HTTP_ENDPOINTS: 'http://tron-node:8090', TRON_API_KEY: '', TRON_NODE_TOKEN: '' },
      },
      {
        id: 'trongrid',
        label: 'TronGrid',
        fields: [{ name: 'api_key', label: 'TronGrid API key', secret: true, required: false }],
        env: { TRON_HTTP_ENDPOINTS: 'https://api.trongrid.io', TRON_API_KEY: '{api_key}' },
      },
      {
        id: 'custom',
        label: 'Custom endpoints',
        fields: [
          { name: 'endpoints', label: 'Endpoints (comma list)', secret: false, required: true, placeholder: 'https://node.example.com,https://api.trongrid.io' },
          { name: 'api_key', label: 'TronGrid API key', secret: true, required: false },
          { name: 'node_token', label: 'Node token (X-Node-Token)', secret: true, required: false },
        ],
        env: { TRON_HTTP_ENDPOINTS: '{endpoints}', TRON_API_KEY: '{api_key}', TRON_NODE_TOKEN: '{node_token}' },
      },
    ],
    env: {
      ...WRAPPER_ENV,
      TRON_NETWORK: 'mainnet | nile | shasta (default endpoint, tokens, cursor key).',
      TRON_HTTP_ENDPOINTS: 'Node HTTP endpoints, comma list, first preferred.',
      TRON_API_KEY: 'TronGrid key (TRON-PRO-API-KEY header).',
      TRON_NODE_TOKEN: 'X-Node-Token for an own gated node.',
      TRON_CONFIRMATIONS: 'Blocks behind the head before a deposit is final (default 20).',
      TRON_TOKENS: 'SYMBOL:CONTRACT_BASE58:DECIMALS list (default USDT).',
      TRON_CHAIN_LABEL: 'Network label on emitted deposits (must equal deposit_address.network, "tron").',
      TRON_POLL_INTERVAL_MS: 'Head poll interval, ms (default 1500).',
      TRON_CATCHUP_CONCURRENCY: 'Parallel block fetches while catching up (default 8).',
      TRON_MAX_QPS: 'Local request ceiling towards the node (default 12).',
      TRON_START_BLOCK: 'First block on a first boot only.',
      TRON_BLOOM_CAPACITY: 'Bloom filter capacity of the address matcher.',
      INDEXER_PORT: 'HTTP port (21040 in the stack).',
      INDEXER_HEALTH_STALE_SECS: '/health turns 503 when the cursor has not moved for this long.',
      INDEXER_BACKFILL_BLOCKS: 'Blocks re-scanned for a newly watched address.',
      WATCHED_QUERY: 'Legacy single-tenant watched-address query.',
      DATABASE_URL: 'Legacy single-tenant Postgres URL.',
      ...INDEXER_COMMON,
      ...TENANT_ENV,
    },
    ports: [21040],
  },
  {
    id: 'ton-indexer',
    label: 'TON indexer',
    kind: 'indexer',
    service: 'ton-indexer',
    url: 'http://ton-indexer:21042',
    statusKind: 'indexer',
    adminTokenKeys: ['TON_INDEXER_ADMIN_TOKEN', 'INDEXER_ADMIN_TOKEN'],
    dataPaths: [],
    stopTimeoutS: 30,
    wrapped: true,
    modes: [
      {
        id: 'tonapi',
        label: 'TonAPI',
        fields: [
          { name: 'api_key', label: 'TonAPI key', secret: true, required: true },
          { name: 'base', label: 'Base URL', secret: false, required: false, placeholder: 'https://tonapi.io' },
        ],
        env: { TONAPI_KEY: '{api_key}', TONAPI_BASE: '{base}' },
      },
    ],
    env: {
      ...WRAPPER_ENV,
      TONAPI_KEY: 'TonAPI key.',
      TONAPI_BASE: 'TonAPI base URL (default https://tonapi.io).',
      TONAPI_RPS: 'TonAPI requests per second (default 1).',
      TONAPI_WEBHOOK_URL: 'Public URL TonAPI pushes account events to (the edge hooks route).',
      TONAPI_WEBHOOK_SECRET: 'Path secret of the TonAPI webhook receiver.',
      TONAPI_SUBSCRIBE_MIN_INTERVAL_MS: 'Min interval between webhook subscription pushes, ms.',
      TONAPI_SUBSCRIBE_BATCH: 'Accounts per subscription push.',
      INDEXER_BACKFILL_RPS_SHARE: 'Share of the TonAPI budget the backfill may use (0..1).',
      ...BACKFILL_ENV('TON'),
      ...INDEXER_COMMON,
      ...TENANT_ENV,
    },
    ports: [21042],
  },
  {
    id: 'sol-indexer',
    label: 'Solana indexer',
    kind: 'indexer',
    service: 'sol-indexer',
    url: 'http://sol-indexer:21041',
    statusKind: 'indexer',
    adminTokenKeys: ['SOL_INDEXER_ADMIN_TOKEN', 'INDEXER_ADMIN_TOKEN'],
    dataPaths: [],
    stopTimeoutS: 30,
    wrapped: true,
    modes: [
      {
        id: 'helius',
        label: 'Helius',
        fields: [
          { name: 'api_key', label: 'Helius API key', secret: true, required: true },
          { name: 'rpc_url', label: 'RPC URL', secret: false, required: false, placeholder: 'https://mainnet.helius-rpc.com/' },
        ],
        env: { HELIUS_API_KEY: '{api_key}', HELIUS_RPC_URL: '{rpc_url}' },
      },
    ],
    env: {
      ...WRAPPER_ENV,
      HELIUS_API_KEY: 'Helius API key (webhooks + RPC backfill).',
      HELIUS_RPC_URL: 'Helius RPC URL for the backfill (the key is appended).',
      HELIUS_WEBHOOK_URL: 'Public URL Helius posts transactions to (the edge hooks route).',
      HELIUS_WEBHOOK_SECRET: 'Authorization header Helius sends with each webhook.',
      HELIUS_WEBHOOK_MIN_INTERVAL_MS: 'Min interval between webhook address-list edits, ms.',
      HELIUS_WEBHOOK_MAX: 'Max webhooks (shards) to create.',
      HELIUS_WEBHOOK_SHARD_SIZE: 'Addresses per webhook shard.',
      SOL_INDEXER_RPC_PACE_MS: 'Pause between backfill RPC calls, ms.',
      SOL_INDEXER_RELOAD_INTERVAL_MS: 'Wins over INDEXER_RELOAD_INTERVAL_MS.',
      SOL_TENANT_IDS: 'Wins over TENANT_IDS (SOL_TENANT_<n>_* wins over TENANT_<n>_*).',
      ...BACKFILL_ENV('SOL'),
      ...INDEXER_COMMON,
      ...TENANT_ENV,
    },
    ports: [21041],
  },
  {
    id: 'ethereum-indexer',
    label: 'Ethereum indexer',
    kind: 'indexer',
    service: 'ethereum-indexer',
    url: 'http://ethereum-indexer:21043',
    statusKind: 'indexer',
    adminTokenKeys: ['EVM_INDEXER_ADMIN_TOKEN', 'INDEXER_ADMIN_TOKEN'],
    dataPaths: [],
    stopTimeoutS: 30,
    wrapped: true,
    modes: evmModes('ethereum'),
    env: { ...WRAPPER_ENV, ...EVM_ENV('ethereum') },
    ports: [21043],
  },
  {
    id: 'bsc-indexer',
    label: 'BNB Chain indexer',
    kind: 'indexer',
    service: 'bsc-indexer',
    url: 'http://bsc-indexer:21044',
    statusKind: 'indexer',
    adminTokenKeys: ['EVM_INDEXER_ADMIN_TOKEN', 'INDEXER_ADMIN_TOKEN'],
    dataPaths: [],
    stopTimeoutS: 30,
    wrapped: true,
    modes: evmModes('bsc'),
    env: { ...WRAPPER_ENV, ...EVM_ENV('bsc') },
    ports: [21044],
  },
  {
    id: 'pumpfun-observer',
    label: 'pump.fun trades observer',
    kind: 'observer',
    service: 'pumpfun-observer',
    url: 'http://pumpfun-observer:9090',
    statusKind: 'observer',
    defaultEnabled: false,
    dataPaths: [],
    stopTimeoutS: 30,
    wrapped: true,
    modes: [
      {
        id: 'helius',
        label: 'Helius',
        fields: [{ name: 'api_key', label: 'Helius API key', secret: true, required: true }],
        env: { HELIUS_API_KEY: '{api_key}', HELIUS_WS_URL: 'wss://mainnet.helius-rpc.com/?api-key=' },
      },
      {
        id: 'custom',
        label: 'Custom WebSocket',
        fields: [
          { name: 'ws_url', label: 'WebSocket URL', secret: true, required: true, placeholder: 'wss://…' },
          { name: 'api_key', label: 'API key', secret: true, required: false },
        ],
        env: { HELIUS_WS_URL: '{ws_url}', HELIUS_API_KEY: '{api_key}' },
      },
    ],
    env: {
      ...WRAPPER_ENV,
      HELIUS_API_KEY: 'Helius API key (appended to HELIUS_WS_URL).',
      HELIUS_WS_URL: 'Helius WebSocket URL (default wss://mainnet.helius-rpc.com/?api-key=).',
      OBSERVER_MODE: 'all | ingest | projector.',
      CLICKHOUSE_URL: 'ClickHouse URL (trades storage).',
      CLICKHOUSE_MIGRATION_URL: 'ClickHouse URL for migrations.',
      RABBIT_URL: 'RabbitMQ URL.',
      DRAGONFLY_URL: 'App-plane Dragonfly (hot trades, wallet keys).',
      BUS_DRAGONFLY_URL: 'Bus Dragonfly carrying the firehose and the SOL price (default DRAGONFLY_URL).',
      DATABASE_URL: 'Tenant Postgres URL.',
      OBSERVER_PROJECTOR_GROUP: 'Firehose consumer group of the projector.',
      DEFAULT_SOLUSD_PRICE: 'SOL/USD price until the oracle has one.',
      HEALTH_PORT: 'Health server address (default :9090).',
      HEALTH_INTERNAL_TOKEN: 'Bearer token of /internal/health-stats.',
      OBSERVER_API_KEY: 'Alternative bearer token of /internal/health-stats.',
      OBSERVER_DISTRICT_ID: 'District id stamped on tenant rows.',
      FIREHOSE_ENABLED: 'Publish the full trade/event firehose (true/false).',
      FIREHOSE_STREAM_TRADES: 'Firehose trades stream (default fh:trades).',
      FIREHOSE_STREAM_EVENTS: 'Firehose events stream (default fh:events).',
      FIREHOSE_MAXLEN: 'Firehose trades stream max length.',
      FIREHOSE_EVENTS_MAXLEN: 'Firehose events stream max length.',
      ENV: 'development | production.',
    },
    ports: [9090],
  },
  dragonfly('tron', 'TRON'),
  dragonfly('ton', 'TON'),
  dragonfly('sol', 'Solana'),
  dragonfly('ethereum', 'Ethereum'),
  dragonfly('bsc', 'BNB Chain'),
  {
    id: 'edge',
    label: 'Edge router',
    kind: 'edge',
    service: 'edge',
    url: null,
    statusKind: null,
    dataPaths: [],
    stopTimeoutS: 30,
    wrapped: false,
    modes: [],
    env: {},
    ports: [],
  },
];

const BY_ID = new Map(COMPONENTS.map((c) => [c.id, c]));

export function getComponent(id: string): ComponentDef | undefined {
  return BY_ID.get(id);
}

export function publicRpcFor(id: string): string {
  if (id === 'ethereum-indexer') return PUBLIC_RPC.ethereum;
  if (id === 'bsc-indexer') return PUBLIC_RPC.bsc;
  return '';
}

/** "service:port" upstreams offered to edge routes. */
export function upstreamChoices(): string[] {
  return COMPONENTS.flatMap((c) => c.ports.map((p) => `${c.service}:${p}`));
}
