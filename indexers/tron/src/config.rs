use std::time::Duration;

use crate::auth::{self, TokenHash};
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
    /// `TENANT_<id>_TOKEN_SHA256`: sha256 of the project token, which may call this tenant's watch
    /// routes only (see `auth.rs`). None = no project token.
    pub token_sha256: Option<TokenHash>,
    /// `TENANT_<id>_SERVICE_SQL`: the tenant's service wallets (rows of type, address), merged into
    /// its treasury / hotwallet / gaswallet groups at boot and on every reload. None = not loaded
    /// (they only arrive through `POST /watch`).
    pub service_sql: Option<String>,
}

/// `HUB_DEPOSITS_STREAM` (+ `HUB_DEPOSITS_MAXLEN`): every deposit written to a tenant stream is
/// also XADDed, with the same fields, to `<stream> MAXLEN ~ <maxlen> *` in the same MULTI/EXEC.
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct HubCfg {
    pub stream: String,
    pub maxlen: u64,
}

pub const DEFAULT_HUB_MAXLEN: u64 = 1_000_000;

/// `HUB_DEPOSITS_STREAM` unset or empty → None (off). `HUB_DEPOSITS_MAXLEN` defaults to 1 000 000;
/// a value that is not a positive integer fails the config.
pub fn parse_hub(get: &dyn Fn(&str) -> Option<String>) -> anyhow::Result<Option<HubCfg>> {
    let val = |k: &str| get(k).map(|v| v.trim().to_string()).filter(|v| !v.is_empty());
    let Some(stream) = val("HUB_DEPOSITS_STREAM") else { return Ok(None) };
    let maxlen = match val("HUB_DEPOSITS_MAXLEN") {
        None => DEFAULT_HUB_MAXLEN,
        Some(v) => v
            .parse::<u64>()
            .ok()
            .filter(|n| *n > 0)
            .ok_or_else(|| anyhow::anyhow!("HUB_DEPOSITS_MAXLEN=`{v}` must be a positive integer"))?,
    };
    Ok(Some(HubCfg { stream, maxlen }))
}

/// The hub stream must not be one of the tenant streams (it would get every deposit twice).
pub fn check_hub(hub: Option<&HubCfg>, tenants: &[TenantCfg]) -> anyhow::Result<()> {
    if let Some(h) = hub {
        for t in tenants {
            anyhow::ensure!(t.stream != h.stream, "HUB_DEPOSITS_STREAM `{}` is tenant `{}`'s stream (it must be its own)", h.stream, t.name);
        }
    }
    Ok(())
}

/// `TENANT_<id>_TOKEN_SHA256` (empty = unset); fails on anything but 64 lowercase hex characters.
pub fn parse_tenant_token(get: &dyn Fn(&str) -> Option<String>, id: u32) -> anyhow::Result<Option<TokenHash>> {
    let key = format!("TENANT_{id}_TOKEN_SHA256");
    match get(&key).filter(|v| !v.is_empty()) {
        None => Ok(None),
        Some(v) => auth::parse_token_sha256(&key, &v).map(Some),
    }
}

fn process_env(key: &str) -> Option<String> {
    std::env::var(key).ok()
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
    /// If set, the registry API requires it in an `X-Indexer-Token` header (full access; project
    /// tokens are per tenant, `TenantCfg::token_sha256`).
    pub admin_token: Option<String>,
    /// The hub deposit copy (`HUB_DEPOSITS_STREAM`); None = off.
    pub hub: Option<HubCfg>,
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
    pub port: u16,
    /// The indexer's OWN Redis/Dragonfly: the follower cursor (`tron:cursor:*`) and every
    /// tenant's output stream. NOT the tenants' project Redises — projects connect here to
    /// read their own stream.
    pub dragonfly_url: String,
    /// The tenants (projects) served. Empty when `TENANT_IDS` is unset (scans, emits nothing).
    pub tenants: Vec<TenantCfg>,
    /// The tenant id used by `/watch` when no `?name=` is given (owner's request: 0).
    pub default_tenant_id: u32,
}

/// Default watched-address query — points at the host app's (Prisma-owned)
/// deposit-address table. Override per-tenant with `TENANT_<N>_SQL` for any other schema.
const DEFAULT_WATCHED_QUERY: &str =
    "SELECT address FROM deposit_address WHERE network = 'tron' AND status = 'ACTIVE'";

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
///   `TENANT_<id>_STREAM` (defaults to `tron:deposits:<name>`),
///   `TENANT_<id>_SERVICE_SQL` (optional; unset = no service wallets from SQL).
/// - `TENANT_IDS` unset or empty → zero tenants: the follower scans the chain but emits nothing.
///   (The old single-tenant fallback on `DATABASE_URL` + `WATCHED_QUERY` is gone: every
///   deploy sets `TENANT_IDS`, and a shared `.env` always carries some other service's
///   `DATABASE_URL`, which silently made a tenant "default" on stream `tron:deposits`.)
///
/// Returns `(tenants, default_tenant_id)`. Fail-closed on missing required vars,
/// duplicate ids/names, or too many tenants.
pub fn parse_tenants(get: &dyn Fn(&str) -> Option<String>) -> anyhow::Result<(Vec<TenantCfg>, u32)> {
    // Empty = unset, as `env_opt` (the hub panel writes `TENANT_IDS=` for a chain no project uses).
    let env_opt = |k: &str| get(k).filter(|s| !s.is_empty());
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
        // TENANT_IDS absent → ZERO tenants. The indexer still boots and the follower scans the
        // chain, but matches/emits nothing. This lets you stand the base up first (node +
        // Dragonfly) and add tenants (TENANT_IDS + TENANT_<N>_*) with a restart later.
        if env_opt("WATCHED_QUERY").is_some() {
            tracing::warn!("WATCHED_QUERY is no longer read — set TENANT_IDS and TENANT_<N>_SQL instead");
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
        let service_sql = env_opt(&format!("TENANT_{id}_SERVICE_SQL"));
        let token_sha256 = parse_tenant_token(get, *id)?;
        tenants.push(TenantCfg { id: *id, name, database_url, sql, stream, token_sha256, service_sql });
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
    let named: Vec<(&str, Option<TokenHash>)> = tenants.iter().map(|t| (t.name.as_str(), t.token_sha256)).collect();
    auth::check_unique_hashes(&named)?;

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
        let (tenants, default_tenant_id) = parse_tenants(&process_env)?;
        let hub = parse_hub(&process_env)?;
        check_hub(hub.as_ref(), &tenants)?;

        Ok(Config {
            network,
            chain_label: env_or("TRON_CHAIN_LABEL", "tron"),
            http_endpoints,
            api_key: env_opt("TRON_API_KEY"),
            node_token: env_opt("TRON_NODE_TOKEN"),
            admin_token: env_opt("INDEXER_ADMIN_TOKEN"),
            hub,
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
            port: parse_env("INDEXER_PORT", 21040u16),
            dragonfly_url: env_or("DRAGONFLY_URL", "redis://127.0.0.1:21011"),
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

#[cfg(test)]
mod tests {
    use super::*;
    use std::collections::HashMap;

    fn env(pairs: &[(&str, &str)]) -> impl Fn(&str) -> Option<String> {
        let m: HashMap<String, String> = pairs.iter().map(|(k, v)| (k.to_string(), v.to_string())).collect();
        move |k| m.get(k).cloned()
    }

    // sha256("abc")
    const HASH: &str = "ba7816bf8f01cfea414140de5dae2223b00361a396177a9cb410ff61f20015ad";

    #[test]
    fn tenant_tokens_are_64_lowercase_hex_or_the_config_fails() {
        assert_eq!(parse_tenant_token(&env(&[("TENANT_2_TOKEN_SHA256", HASH)]), 2).unwrap(), Some(auth::sha256("abc")));
        // absent or empty → no project token
        assert_eq!(parse_tenant_token(&env(&[("TENANT_2_TOKEN_SHA256", HASH)]), 1).unwrap(), None);
        assert_eq!(parse_tenant_token(&env(&[("TENANT_1_TOKEN_SHA256", "")]), 1).unwrap(), None);
        // invalid → error naming the key
        for bad in [&HASH.to_uppercase(), &HASH[..62], "xyz", &format!("{HASH} ")] {
            let e = parse_tenant_token(&env(&[("TENANT_1_TOKEN_SHA256", bad)]), 1).unwrap_err().to_string();
            assert!(e.contains("TENANT_1_TOKEN_SHA256"), "{e}");
        }
    }

    #[test]
    fn the_hub_copy_is_off_unless_its_stream_is_set() {
        assert_eq!(parse_hub(&env(&[])).unwrap(), None);
        assert_eq!(parse_hub(&env(&[("HUB_DEPOSITS_STREAM", ""), ("HUB_DEPOSITS_MAXLEN", "5")])).unwrap(), None);
        assert_eq!(parse_hub(&env(&[("HUB_DEPOSITS_STREAM", "hub:deposits")])).unwrap(), Some(HubCfg { stream: "hub:deposits".into(), maxlen: 1_000_000 }));
        assert_eq!(
            parse_hub(&env(&[("HUB_DEPOSITS_STREAM", "hub:deposits"), ("HUB_DEPOSITS_MAXLEN", "5000")])).unwrap(),
            Some(HubCfg { stream: "hub:deposits".into(), maxlen: 5000 })
        );
        for bad in ["0", "-1", "lots"] {
            assert!(parse_hub(&env(&[("HUB_DEPOSITS_STREAM", "hub:deposits"), ("HUB_DEPOSITS_MAXLEN", bad)])).unwrap_err().to_string().contains("HUB_DEPOSITS_MAXLEN"));
        }
        let t = TenantCfg { id: 0, name: "zenith".into(), database_url: String::new(), sql: String::new(), stream: "tron:deposits:zenith".into(), token_sha256: None, service_sql: None };
        let hub = |s: &str| HubCfg { stream: s.into(), maxlen: 1 };
        assert!(check_hub(Some(&hub("hub:deposits")), std::slice::from_ref(&t)).is_ok());
        assert!(check_hub(Some(&hub("tron:deposits:zenith")), &[t]).is_err());
    }

    #[test]
    fn an_empty_or_absent_tenant_list_means_zero_tenants() {
        // the hub panel writes `TENANT_IDS=` for a chain no project uses (its wrapper turns '' into
        // `unset`, but the compose env alone may still carry the empty value): both boot empty
        for e in [env(&[]), env(&[("TENANT_IDS", "")])] {
            let (tenants, default_id) = parse_tenants(&e).unwrap();
            assert!(tenants.is_empty());
            assert_eq!(default_id, 0);
        }
        // leftovers of a removed project and the old single-tenant keys do not resurrect a tenant
        let e = env(&[
            ("TENANT_IDS", ""),
            ("TENANT_0_NAME", "zenith"),
            ("TENANT_0_DATABASE_URL", "postgresql://u:p@db/zenith"),
            ("DATABASE_URL", "postgresql://u:p@db/other"),
            ("WATCHED_QUERY", "SELECT address FROM x"),
        ]);
        assert!(parse_tenants(&e).unwrap().0.is_empty());
        // a value that is set but lists nothing is still a misconfig (fail-closed)
        for bad in [",", " ", " , "] {
            assert!(parse_tenants(&env(&[("TENANT_IDS", bad)])).is_err(), "{bad:?}");
        }
    }

    #[test]
    fn the_service_query_is_optional_and_read_like_the_deposit_query() {
        let base = [("TENANT_IDS", "0,3"), ("TENANT_0_NAME", "zenith"), ("TENANT_0_DATABASE_URL", "postgresql://a"), ("TENANT_3_NAME", "polaris"), ("TENANT_3_DATABASE_URL", "postgresql://b")];
        let sql = r#"SELECT "type", address FROM service_wallet WHERE network='tron'"#;
        let mut pairs = base.to_vec();
        pairs.extend([("TENANT_0_SERVICE_SQL", sql), ("TENANT_3_SERVICE_SQL", "")]);
        let (tenants, _) = parse_tenants(&env(&pairs)).unwrap();
        assert_eq!(tenants[0].service_sql.as_deref(), Some(sql));
        // empty = unset, like TENANT_<id>_SQL: no service load
        assert_eq!(tenants[1].service_sql, None);
        let (tenants, _) = parse_tenants(&env(&base)).unwrap();
        assert!(tenants.iter().all(|t| t.service_sql.is_none()));
        // the deposit query keeps its default
        assert!(tenants[0].sql.contains("deposit_address"));
    }
}
