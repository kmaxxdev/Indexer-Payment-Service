use std::time::Duration;

use crate::tron::{self, Addr20};

/// A TRC-20 token the indexer watches for Transfer events.
#[derive(Clone, Debug)]
pub struct TokenSpec {
    pub symbol: String,
    pub contract_base58: String,
    pub contract_h20: Addr20,
    pub decimals: i16,
}

/// One tenant (project) the indexer serves. Watched addresses are cold-loaded from the
/// tenant's OWN Postgres (`database_url` + `sql`, read-only), and detected deposits for
/// its addresses are emitted to its OWN durable Redis stream (`stream`). The `id` is the
/// numeric handle used for ordering / the `/watch` default; `name` is the human key used
/// in the stream name and in `/watch?name=`.
#[derive(Clone, Debug)]
pub struct TenantCfg {
    pub id: u32,
    pub name: String,
    pub database_url: String,
    pub sql: String,
    pub stream: String,
}

#[derive(Clone, Debug)]
pub struct Config {
    /// Selects WHICH TRON network the node talks to (mainnet/nile/shasta) — drives
    /// the default endpoint, token defaults, and the internal cursor key. This is NOT
    /// the label put on emitted deposits; see `chain_label`.
    pub network: String,
    /// The logical chain label stamped on every emitted deposit (the stream `network`
    /// field) and matched against the host app's `deposit_address.network`. Decoupled
    /// from `network` so the node can run on "mainnet" while the apps speak a single
    /// canonical "tron" label. Defaults to "tron" so it agrees with the Prisma schema.
    /// Global across tenants (one chain, one label).
    pub chain_label: String,
    pub http_endpoints: Vec<String>,
    /// TronGrid API key (TRON-PRO-API-KEY header).
    pub api_key: Option<String>,
    /// Shared secret for your own gated node (X-Node-Token header).
    pub node_token: Option<String>,
    /// If set, the registry API requires it in an `X-Indexer-Token` header.
    pub admin_token: Option<String>,
    /// Blocks behind head treated as final (TRON solidification ≈ 19–20).
    pub confirmations: u64,
    pub poll_interval: Duration,
    /// `/health` answers 503 when the head has not been polled, or the cursor has not advanced
    /// while behind the finalized tip, for this long (`INDEXER_HEALTH_STALE_SECS`, default 180).
    pub health_stale: Duration,
    /// How often to re-run each tenant's cold-load query as a safety net behind
    /// request-driven `/watch` (Duration::ZERO disables it). `/watch` is the real-time
    /// path; this is the backstop that self-heals an address whose `/watch` never landed
    /// AND backfills its recent history (see `backfill_blocks`). Merge-only, cheap.
    pub reload_interval: Duration,
    /// When a reload discovers an address NOT previously watched (it bypassed `/watch`),
    /// scan this many recent blocks back from the finalized tip for its deposits and emit
    /// them (the consumer dedupes, so re-emits are safe). Sized to cover the reload gap.
    /// 0 disables backfill. Capped in practice by the lite node's window (~65 536 blocks).
    pub backfill_blocks: u64,
    pub catchup_concurrency: usize,
    /// Max requests/sec across all endpoints (TronGrid free ≈ 15; stay under it).
    pub max_qps: f64,
    pub start_block: Option<u64>,
    pub tokens: Vec<TokenSpec>,
    pub bloom_capacity: usize,
    pub port: u16,
    /// The indexer's OWN Redis/Dragonfly: the follower cursor (`tron:cursor:*`) and every
    /// tenant's output stream. NOT the tenants' project Redises — projects connect here to
    /// read their own stream.
    pub dragonfly_url: String,
    /// The tenants (projects) served. Always ≥ 1 (legacy fallback synthesizes tenant 0).
    pub tenants: Vec<TenantCfg>,
    /// The tenant id used by `/watch` when no `?name=` is given (owner's request: 0).
    pub default_tenant_id: u32,
}

/// Default watched-address query — points at the host app's (Prisma-owned)
/// deposit-address table. Override per-tenant with `TENANT_<N>_SQL` (or the legacy
/// `WATCHED_QUERY`) for any other schema.
const DEFAULT_WATCHED_QUERY: &str =
    "SELECT address FROM deposit_address WHERE network = 'tron' AND status = 'ACTIVE'";

const DEFAULT_DATABASE_URL: &str = "postgresql://meridian:meridian@127.0.0.1:20010/meridian_db";

/// Hard cap on tenants: the matcher packs owners into a `u64` bitmask (one bit per tenant),
/// so at most 64 tenants can share one indexer. Far above any realistic project count.
pub const MAX_TENANTS: usize = 64;

fn env_or(key: &str, default: &str) -> String {
    std::env::var(key).unwrap_or_else(|_| default.to_string())
}

fn env_opt(key: &str) -> Option<String> {
    std::env::var(key).ok().filter(|s| !s.is_empty())
}

/// Parse an env var, warning (not silently defaulting) when it's set but invalid.
fn parse_env<T: std::str::FromStr + Clone>(key: &str, default: T) -> T {
    match env_opt(key) {
        Some(v) => v.parse().unwrap_or_else(|_| {
            tracing::warn!("{key}=`{v}` is not parseable — using default");
            default.clone()
        }),
        None => default,
    }
}

fn parse_env_opt<T: std::str::FromStr>(key: &str) -> Option<T> {
    match env_opt(key) {
        Some(v) => match v.parse() {
            Ok(parsed) => Some(parsed),
            Err(_) => {
                tracing::warn!("{key}=`{v}` is not parseable — ignoring");
                None
            }
        },
        None => None,
    }
}

/// Build the tenant list from env.
///
/// - `TENANT_IDS` set (e.g. `0,1`) → multi-tenant: for each id read
///   `TENANT_<id>_NAME` (required), `TENANT_<id>_DATABASE_URL` (required),
///   `TENANT_<id>_SQL` (defaults to the deposit_address query),
///   `TENANT_<id>_STREAM` (defaults to `tron:deposits:<name>`).
/// - `TENANT_IDS` unset → legacy single-tenant: one tenant (id 0) using the old
///   `DATABASE_URL` + `WATCHED_QUERY`, name `TENANT_0_NAME` (default "default"),
///   stream `TENANT_0_STREAM` (default `tron:deposits`) — i.e. byte-for-byte the old
///   behaviour, so an un-migrated deploy keeps working.
///
/// Returns `(tenants, default_tenant_id)`. Fail-closed on missing required vars,
/// duplicate ids/names, or too many tenants.
fn parse_tenants() -> anyhow::Result<(Vec<TenantCfg>, u32)> {
    let raw_ids = env_opt("TENANT_IDS");
    let ids: Vec<u32> = match &raw_ids {
        Some(s) => {
            let mut v = Vec::new();
            for part in s.split(',').map(|p| p.trim()).filter(|p| !p.is_empty()) {
                let id: u32 = part
                    .parse()
                    .map_err(|_| anyhow::anyhow!("TENANT_IDS entry `{part}` is not a number"))?;
                v.push(id);
            }
            v
        }
        None => Vec::new(),
    };

    let mut tenants: Vec<TenantCfg> = Vec::new();

    if ids.is_empty() {
        // Only branch here when TENANT_IDS is genuinely ABSENT. A present-but-degenerate value
        // (`,`, whitespace, `,,`) means the operator INTENDED multi-tenant — fail closed rather
        // than silently degrade.
        anyhow::ensure!(
            raw_ids.is_none(),
            "TENANT_IDS is set but lists no valid tenant ids — fail-closed (unset it entirely to boot with zero tenants)"
        );
        // TENANT_IDS absent → two sub-cases:
        //  - the legacy single-tenant vars are EXPLICITLY set → one back-compat tenant 0
        //    (an un-migrated deploy keeps working, byte-for-byte: DATABASE_URL + WATCHED_QUERY,
        //    stream `tron:deposits`);
        //  - nothing set → ZERO tenants. The indexer still boots and the follower scans the
        //    chain, but matches/emits nothing. This lets you stand the base up first (node +
        //    Dragonfly) and add tenants (TENANT_IDS + TENANT_<N>_*) with a restart later.
        let legacy = env_opt("DATABASE_URL").is_some() || env_opt("WATCHED_QUERY").is_some();
        if legacy {
            tenants.push(TenantCfg {
                id: 0,
                name: env_or("TENANT_0_NAME", "default"),
                database_url: env_or("DATABASE_URL", DEFAULT_DATABASE_URL),
                sql: env_opt("WATCHED_QUERY").unwrap_or_else(|| DEFAULT_WATCHED_QUERY.to_string()),
                stream: env_or("TENANT_0_STREAM", "tron:deposits"),
            });
        }
        return Ok((tenants, 0));
    }

    anyhow::ensure!(
        ids.len() <= MAX_TENANTS,
        "too many tenants: {} (max {MAX_TENANTS} — owners are packed into a u64 bitmask)",
        ids.len()
    );

    for id in &ids {
        let name = env_opt(&format!("TENANT_{id}_NAME"))
            .ok_or_else(|| anyhow::anyhow!("TENANT_{id}_NAME is required (TENANT_IDS lists {id})"))?;
        let database_url = env_opt(&format!("TENANT_{id}_DATABASE_URL")).ok_or_else(|| {
            anyhow::anyhow!("TENANT_{id}_DATABASE_URL is required (TENANT_IDS lists {id})")
        })?;
        let sql = env_opt(&format!("TENANT_{id}_SQL"))
            .unwrap_or_else(|| DEFAULT_WATCHED_QUERY.to_string());
        let stream = env_opt(&format!("TENANT_{id}_STREAM"))
            .unwrap_or_else(|| format!("tron:deposits:{name}"));
        tenants.push(TenantCfg { id: *id, name, database_url, sql, stream });
    }

    // Reject duplicate ids, names, AND resolved streams — all three are identity keys
    // (id → default/ordering, name → /watch routing, stream → delivery target). A dup id or
    // name would silently merge two projects; a dup stream (from a TENANT_<N>_STREAM override
    // colliding with another's explicit or default `tron:deposits:<name>`) would deliver two
    // projects' deposits onto one Redis key, breaking per-tenant isolation and risking a
    // cross-consumer XDEL race. Streams are compared case-sensitively (Redis keys are).
    for (i, t) in tenants.iter().enumerate() {
        for other in &tenants[i + 1..] {
            anyhow::ensure!(t.id != other.id, "duplicate tenant id {}", t.id);
            anyhow::ensure!(
                !t.name.eq_ignore_ascii_case(&other.name),
                "duplicate tenant name `{}` (names must be unique — they key /watch routing)",
                t.name
            );
            anyhow::ensure!(
                t.stream != other.stream,
                "tenants `{}` and `{}` resolve to the same stream `{}` (each tenant needs its own stream)",
                t.name, other.name, t.stream
            );
        }
    }

    // `/watch` with no ?name= routes to tenant 0 (owner's rule). If there is no id 0,
    // fall back to the first listed tenant and warn — an explicit `?name=` still works.
    let default_id = if ids.contains(&0) {
        0
    } else {
        tracing::warn!(
            "no tenant with id 0; /watch without ?name= will default to tenant `{}` (id {})",
            tenants[0].name,
            tenants[0].id
        );
        tenants[0].id
    };

    Ok((tenants, default_id))
}

impl Config {
    pub fn from_env() -> anyhow::Result<Self> {
        let network = env_or("TRON_NETWORK", "mainnet");
        let default_endpoint = match network.as_str() {
            "nile" => "https://nile.trongrid.io",
            "shasta" => "https://api.shasta.trongrid.io",
            _ => "https://api.trongrid.io",
        };
        let http_endpoints: Vec<String> = env_opt("TRON_HTTP_ENDPOINTS")
            .unwrap_or_else(|| default_endpoint.to_string())
            .split(',')
            .map(|s| s.trim().trim_end_matches('/').to_string())
            .filter(|s| !s.is_empty())
            .collect();
        anyhow::ensure!(!http_endpoints.is_empty(), "at least one TRON_HTTP_ENDPOINTS is required");

        let tokens = parse_tokens(&network, env_opt("TRON_TOKENS"))?;
        let (tenants, default_tenant_id) = parse_tenants()?;

        Ok(Config {
            network,
            chain_label: env_or("TRON_CHAIN_LABEL", "tron"),
            http_endpoints,
            api_key: env_opt("TRON_API_KEY"),
            node_token: env_opt("TRON_NODE_TOKEN"),
            admin_token: env_opt("INDEXER_ADMIN_TOKEN"),
            confirmations: parse_env("TRON_CONFIRMATIONS", 20u64),
            poll_interval: Duration::from_millis(parse_env("TRON_POLL_INTERVAL_MS", 1500u64)),
            health_stale: Duration::from_secs(parse_env("INDEXER_HEALTH_STALE_SECS", 180u64).max(10)),
            // /watch handles the real-time case, so the full re-sync is just a backstop.
            reload_interval: Duration::from_millis(parse_env("INDEXER_RELOAD_INTERVAL_MS", 3_600_000u64)),
            backfill_blocks: parse_env("INDEXER_BACKFILL_BLOCKS", 1500u64),
            catchup_concurrency: parse_env("TRON_CATCHUP_CONCURRENCY", 8usize),
            max_qps: parse_env("TRON_MAX_QPS", 12.0f64),
            start_block: parse_env_opt("TRON_START_BLOCK"),
            tokens,
            bloom_capacity: env_or("TRON_BLOOM_CAPACITY", "20000000").parse().unwrap_or(20_000_000),
            port: env_or("INDEXER_PORT", "20040").parse().unwrap_or(20040),
            dragonfly_url: env_or("DRAGONFLY_URL", "redis://127.0.0.1:20011"),
            tenants,
            default_tenant_id,
        })
    }
}

/// Parse `TRON_TOKENS` as a comma list of `SYMBOL:CONTRACT_BASE58:DECIMALS`.
/// Defaults to mainnet USDT when unset on mainnet; testnets must configure explicitly.
fn parse_tokens(network: &str, raw: Option<String>) -> anyhow::Result<Vec<TokenSpec>> {
    let spec = match raw {
        Some(s) => s,
        None => match network {
            "mainnet" => "USDT:TR7NHqjeKQxGTCi8q8ZY4pL8otSzgjLj6t:6".to_string(),
            _ => String::new(),
        },
    };

    let mut out = Vec::new();
    for part in spec.split(',').map(|s| s.trim()).filter(|s| !s.is_empty()) {
        let f: Vec<&str> = part.split(':').collect();
        anyhow::ensure!(
            f.len() == 3,
            "TRON_TOKENS entry must be SYMBOL:CONTRACT:DECIMALS, got `{part}`"
        );
        let contract_h20 = tron::base58_to_h20(f[1])
            .ok_or_else(|| anyhow::anyhow!("invalid token contract address `{}`", f[1]))?;
        out.push(TokenSpec {
            symbol: f[0].to_string(),
            contract_base58: f[1].to_string(),
            contract_h20,
            decimals: f[2].parse().map_err(|_| anyhow::anyhow!("bad decimals in `{part}`"))?,
        });
    }
    Ok(out)
}
