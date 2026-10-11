// The components registry (docs/PLAN.md, "Components registry"). The panel only ever acts on these
// ids, and only on containers of its own compose project whose service label matches `service`.

import type { ChainId, Kind, ModeDef } from '../shared/types.ts';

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
  /** Indexers: the chain whose tenants (projects) the panel generates into the overlay. */
  chain?: ChainId;
  /** Indexers: the crate's env prefix whose TENANT_* variants win over the plain ones (SOL, TON, EVM). */
  tenantPrefix?: string;
};

export type EvmChain = 'ethereum' | 'bsc' | 'polygon' | 'base' | 'arbitrum' | 'optimism';

/** The nine chains, their indexer component and its internal port (docs/PLAN.md, "v2 contract"). */
export const CHAINS: { chain: ChainId; component: string; port: number; net: string }[] = [
  { chain: 'tron', component: 'tron-indexer', port: 21040, net: 'TRON' },
  { chain: 'solana', component: 'sol-indexer', port: 21041, net: 'SOLANA' },
  { chain: 'ton', component: 'ton-indexer', port: 21042, net: 'TON' },
  { chain: 'ethereum', component: 'ethereum-indexer', port: 21043, net: 'ETHEREUM' },
  { chain: 'bsc', component: 'bsc-indexer', port: 21044, net: 'BSC' },
  { chain: 'polygon', component: 'polygon-indexer', port: 21045, net: 'POLYGON' },
  { chain: 'base', component: 'base-indexer', port: 21046, net: 'BASE' },
  { chain: 'arbitrum', component: 'arbitrum-indexer', port: 21047, net: 'ARBITRUM' },
  { chain: 'optimism', component: 'optimism-indexer', port: 21048, net: 'OPTIMISM' },
];
export const CHAIN_IDS: ChainId[] = CHAINS.map((c) => c.chain);

export function isChainId(v: unknown): v is ChainId {
  return typeof v === 'string' && (CHAIN_IDS as string[]).includes(v);
}

export function chainInfo(chain: ChainId): (typeof CHAINS)[number] {
  return CHAINS.find((c) => c.chain === chain)!;
}

/** Public RPC endpoints per EVM chain, first preferred (the first one is the evm-indexer's own default). */
export const PUBLIC_RPC: Record<EvmChain, string[]> = {
  ethereum: ['https://ethereum-rpc.publicnode.com', 'https://eth.drpc.org'],
  bsc: ['https://bsc-rpc.publicnode.com', 'https://bsc-dataseed.bnbchain.org'],
  polygon: ['https://polygon-bor-rpc.publicnode.com', 'https://polygon.drpc.org'],
  base: ['https://base-rpc.publicnode.com', 'https://mainnet.base.org'],
  arbitrum: ['https://arbitrum-one-rpc.publicnode.com', 'https://arb1.arbitrum.io/rpc'],
  optimism: ['https://optimism-rpc.publicnode.com', 'https://mainnet.optimism.io'],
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

/** TENANT_IDS and TENANT_<n>_* are generated from the Projects page (isTenantKey), never set here. */
const TENANT_ENV: EnvDoc = {
  TENANT_IDS: 'Generated from the Projects page: the tenant ids of every enabled project on this chain.',
};

/** Keys the tenants layer owns: manual overrides of them are refused (they would fight the generator). */
export function isTenantKey(key: string): boolean {
  return /^(?:(?:SOL|TON|EVM)_)?TENANT_(?:IDS|\d+_[A-Z0-9_]+)$/.test(key);
}

const INDEXER_COMMON: EnvDoc = {
  DRAGONFLY_URL: 'The shared Dragonfly (as default): cursor, registry, every tenant stream and hub:deposits.',
  HUB_DEPOSITS_STREAM: 'Every deposit is also written here for the panel recorder (unset = off).',
  HUB_DEPOSITS_MAXLEN: 'Approximate max length of the hub deposits stream (default 1000000).',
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

const EVM_ENV = (chain: EvmChain): EnvDoc => ({
  EVM_CHAIN: `${chain}: the network label on every deposit and every default.`,
  EVM_RPC_URLS: `JSON-RPC endpoints, comma list, first preferred (unset: ${PUBLIC_RPC[chain][0]}).`,
  EVM_RPS: 'Requests per second across all endpoints (unset: no throttle).',
  EVM_TOKENS: 'SYMBOL:0xCONTRACT:DECIMALS list (default: USDT).',
  EVM_FINALITY: 'finalized (default) | safe | N (latest − N).',
  EVM_NATIVE: 'Watch native coin transfers (true/false).',
  EVM_NATIVE_MODE: 'blocks | balances (default per chain).',
  EVM_BALANCE_SCAN_SECS: 'balances mode: seconds between rounds.',
  EVM_BALANCE_BATCH: 'balances mode: addresses per eth_call (1..15000).',
  EVM_POLL_MS: 'Head poll interval, ms (default per chain).',
  EVM_MAX_RANGE: 'Max blocks per eth_getLogs (default per chain).',
  EVM_RECENT_BLOCKS: 'Recent-block window kept for late registrations (default per chain).',
  EVM_BOOT_REWIND: 'Blocks re-read before the saved cursor after a restart (0 disables).',
  EVM_FETCH_CONCURRENCY: 'Parallel block fetches while catching up.',
  EVM_START_BLOCK: 'First block on a first boot only (default: the finalized head).',
  EVM_HEALTH_STALE_SECS: '/health turns 503 when the cursor has not moved for this long.',
  EVM_INDEXER_PORT: `HTTP port (${chainInfo(chain).port} in the stack).`,
  EVM_INDEXER_ADMIN_TOKEN: 'Wins over INDEXER_ADMIN_TOKEN.',
  EVM_RELOAD_INTERVAL_MS: 'Wins over INDEXER_RELOAD_INTERVAL_MS.',
  ...INDEXER_COMMON,
  ...TENANT_ENV,
});

/** The hub's own optional EVM nodes (compose eth-node / bsc-node, off by default) and their RPC. */
export const OWN_EVM_NODES: Partial<Record<EvmChain, { component: string; rpc: string }>> = {
  ethereum: { component: 'eth-node', rpc: 'http://eth-node:8545' },
  bsc: { component: 'bsc-node', rpc: 'http://bsc-node:8545' },
};

// Mode ids are stored in the panel DB: never rename them. 'own' predates the hub's own nodes and means
// "any RPC URL list you give"; the hub's own node is 'hub-node'.
const evmModes = (chain: EvmChain): ModeDef[] => {
  const node = OWN_EVM_NODES[chain];
  return [
    {
      id: 'public',
      label: `Public RPC (${PUBLIC_RPC[chain].map((u) => new URL(u).host).join(', ')})`,
      default: true,
      fields: [],
      env: { EVM_RPC_URLS: '{public}' },
    },
    {
      id: 'quicknode',
      label: 'QuickNode (+ public fallback)',
      fields: [{ name: 'url', label: 'QuickNode HTTP URL (with the key)', secret: true, required: true, placeholder: 'https://….quiknode.pro/<key>/' }],
      env: { EVM_RPC_URLS: '{url},{public}' },
    },
    {
      id: 'own',
      label: 'Custom RPC URL(s)',
      fields: [{ name: 'url', label: 'RPC URLs (comma list, first preferred)', secret: true, required: true, placeholder: 'https://rpc.example.com/<key>,http://host:8545' }],
      env: { EVM_RPC_URLS: '{url}' },
    },
    ...(node
      ? [{ id: 'hub-node', label: `Own node (${node.component}, start it on the Nodes page)`, fields: [], env: { EVM_RPC_URLS: node.rpc } } satisfies ModeDef]
      : []),
  ];
};

const evmIndexer = (chain: EvmChain, label: string): ComponentDef => {
  const { component, port } = chainInfo(chain);
  return {
    id: component,
    label,
    kind: 'indexer',
    service: component,
    url: `http://${component}:${port}`,
    statusKind: 'indexer',
    adminTokenKeys: ['EVM_INDEXER_ADMIN_TOKEN', 'INDEXER_ADMIN_TOKEN'],
    dataPaths: [],
    stopTimeoutS: 30,
    wrapped: true,
    modes: evmModes(chain),
    env: { ...WRAPPER_ENV, ...EVM_ENV(chain) },
    ports: [port],
    chain,
    tenantPrefix: 'EVM',
  };
};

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
    id: 'eth-node',
    label: 'Ethereum node (Erigon 3 + Caplin)',
    kind: 'node',
    service: 'eth-node',
    url: 'http://eth-node:8545',
    statusKind: null,
    defaultEnabled: false,
    dataPaths: ['/data'],
    stopTimeoutS: 300,
    wrapped: true,
    modes: [],
    env: {
      ...WRAPPER_ENV,
      ETH_NODE_CHAIN: 'Erigon --chain (default mainnet).',
      ETH_NODE_PRUNE_MODE: 'Erigon --prune.mode: full (default, recent state + all blocks) | minimal | archive. Set before the first sync.',
      ETH_NODE_P2P_PORT: 'Execution P2P port, tcp+udp (must match the host port mapping; default 30303).',
      ETH_NODE_TORRENT_PORT: 'Snapshot torrent port, tcp+udp (default 42069).',
      ETH_NODE_CL_PORT: 'Caplin (consensus) discovery port, udp (default 4000).',
      ETH_NODE_CL_TCP_PORT: 'Caplin (consensus) P2P port, tcp (default 4001).',
      ETH_NODE_MAX_PEERS: 'Max execution peers (default 100).',
      ETH_NODE_HTTP_API: 'JSON-RPC namespaces on :8545 (default eth,net,web3,erigon).',
      ETH_NODE_TORRENT_DOWNLOAD_RATE: 'Snapshot download cap, e.g. 512mb (empty = Erigon default).',
      ETH_NODE_LOG_LEVEL: 'Console log level (default info).',
      ETH_NODE_EXTRA_ARGS: 'Extra Erigon flags, space separated.',
    },
    ports: [],
  },
  {
    id: 'bsc-node',
    label: 'BNB Chain node (bsc geth, fast node)',
    kind: 'node',
    service: 'bsc-node',
    url: 'http://bsc-node:8545',
    statusKind: null,
    defaultEnabled: false,
    dataPaths: ['/data/node'],
    stopTimeoutS: 300,
    wrapped: true,
    modes: [],
    env: {
      ...WRAPPER_ENV,
      BSC_CONFIG_URL: 'mainnet.zip (config.toml + genesis.json) fetched on the first start (default: the image release).',
      BSC_NODE_P2P_PORT: 'P2P port, tcp+udp (must match the host port mapping; default 30311).',
      BSC_NODE_TRIES_VERIFY_MODE: 'none (default, fast node: no trie verification) | local | full | insecure.',
      BSC_NODE_TX_HISTORY: 'Recent blocks with a tx-hash index (0 = the whole chain, bigger; default 360000).',
      BSC_NODE_CACHE_MB: 'geth --cache, MB (default 8000).',
      BSC_NODE_MAX_PEERS: 'Max peers (default 200).',
      BSC_NODE_HTTP_API: 'JSON-RPC namespaces on :8545 (default eth,net,web3,parlia).',
      BSC_NODE_VERBOSITY: 'geth log verbosity 0-5 (default 3).',
      BSC_NODE_EXTRA_ARGS: 'Extra geth flags, space separated.',
    },
    ports: [],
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
    chain: 'tron',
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
        default: true,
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
      TONAPI_WEBHOOK_URL: 'Public URL TonAPI pushes account events to: https://<HUB_PUBLIC_HOST>/hooks/ton/tonapi (the edge sends it to /ton/tonapi/…).',
      TONAPI_WEBHOOK_SECRET: 'Path secret of the TonAPI webhook receiver.',
      TONAPI_SUBSCRIBE_MIN_INTERVAL_MS: 'Min interval between webhook subscription pushes, ms.',
      TONAPI_SUBSCRIBE_BATCH: 'Accounts per subscription push.',
      INDEXER_BACKFILL_RPS_SHARE: 'Share of the TonAPI budget the backfill may use (0..1).',
      ...BACKFILL_ENV('TON'),
      ...INDEXER_COMMON,
      ...TENANT_ENV,
    },
    ports: [21042],
    chain: 'ton',
    tenantPrefix: 'TON',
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
        default: true,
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
      HELIUS_WEBHOOK_URL: 'Public URL Helius posts transactions to: https://<HUB_PUBLIC_HOST>/hooks/solana/helius (the edge sends it to /sol/helius).',
      HELIUS_WEBHOOK_SECRET: 'Authorization header Helius sends with each webhook.',
      HELIUS_WEBHOOK_MIN_INTERVAL_MS: 'Min interval between webhook address-list edits, ms.',
      HELIUS_WEBHOOK_MAX: 'Max webhooks (shards) to create.',
      HELIUS_WEBHOOK_SHARD_SIZE: 'Addresses per webhook shard.',
      SOL_INDEXER_RPC_PACE_MS: 'Pause between backfill RPC calls, ms.',
      SOL_INDEXER_RELOAD_INTERVAL_MS: 'Wins over INDEXER_RELOAD_INTERVAL_MS.',
      ...BACKFILL_ENV('SOL'),
      ...INDEXER_COMMON,
      ...TENANT_ENV,
    },
    ports: [21041],
    chain: 'solana',
    tenantPrefix: 'SOL',
  },
  evmIndexer('ethereum', 'Ethereum indexer'),
  evmIndexer('bsc', 'BNB Chain indexer'),
  evmIndexer('polygon', 'Polygon indexer'),
  evmIndexer('base', 'Base indexer'),
  evmIndexer('arbitrum', 'Arbitrum One indexer'),
  evmIndexer('optimism', 'OP Mainnet indexer'),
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
  {
    id: 'dragonfly',
    label: 'Dragonfly (shared)',
    kind: 'store',
    service: 'dragonfly',
    url: null,
    statusKind: null,
    dataPaths: ['/data'],
    stopTimeoutS: 30,
    wrapped: false,
    modes: [],
    env: {},
    ports: [],
  },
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
  const chain = getComponent(id)?.chain;
  return chain && chain in PUBLIC_RPC ? PUBLIC_RPC[chain as EvmChain].join(',') : '';
}

/** The indexer component of a chain. */
export function chainComponent(chain: ChainId): ComponentDef {
  return getComponent(chainInfo(chain).component)!;
}

/** "service:port" upstreams offered to edge routes. */
export function upstreamChoices(): string[] {
  return COMPONENTS.flatMap((c) => c.ports.map((p) => `${c.service}:${p}`));
}
