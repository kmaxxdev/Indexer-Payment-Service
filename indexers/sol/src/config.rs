//! Configuration from the environment, tenants included (the same scheme as
//! `services/tron-indexer/src/config.rs`).
//!
//! One indexer, one Dragonfly (`DRAGONFLY_URL`), one set of Helius webhooks; any number of tenants
//! (projects, at most `MAX_TENANTS`), each with its own read-only Postgres and its own output
//! stream in that Dragonfly. A `SOL_`-prefixed key overrides the generic one everywhere.

use std::time::Duration;

use crate::auth::{self, TokenHash};

/// Tenants are packed into a `u64` owner mask per address (as in tron-indexer).
pub const MAX_TENANTS: usize = 64;

/// The cold-load / reload query when a tenant sets none (first column = base58 pubkey).
pub const DEFAULT_SQL: &str = "SELECT address FROM deposit_address WHERE network='solana' AND status='ACTIVE'";

/// Legacy single-tenant defaults (before `TENANT_IDS`), kept byte-for-byte.
const LEGACY_NAME: &str = "appzenith";
const LEGACY_STREAM: &str = "solana:deposits:appzenith";

/// One tenant (project). Its watched set is cold-loaded from ITS Postgres (`database_url` +
/// `sql`, read-only) and its deposits go to ITS stream in the indexer's Dragonfly. `id` is the
/// numeric handle from `TENANT_IDS` (the default tenant is id 0); `name` routes `/watch?name=`
/// and is the `tenant` field of every stream message.
#[derive(Clone, Debug, PartialEq)]
pub struct TenantCfg {
    pub id: u32,
    pub name: String,
    pub database_url: String,
    pub sql: String,
    /// `TENANT_<id>_SERVICE_SQL`: rows (type, address) merged into the service groups at every
    /// load, as `/watch` would. None (unset or empty) = no service load.
    pub service_sql: Option<String>,
    pub stream: String,
    /// `TENANT_<id>_TOKEN_SHA256` (`SOL_` form wins): sha256 of the project token, which may call
    /// this tenant's watch routes only (see `auth.rs`). None = no project token.
    pub token_sha256: Option<TokenHash>,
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
pub fn parse_hub(env: Env) -> anyhow::Result<Option<HubCfg>> {
    let val = |k: &str| env(k).map(|v| v.trim().to_string()).filter(|v| !v.is_empty());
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

/// The first non-empty of `keys` as a project token hash; fails (naming the key) on anything but
/// 64 lowercase hex characters.
fn token(env: Env, keys: &[&str]) -> anyhow::Result<Option<TokenHash>> {
    match keys.iter().find_map(|k| env(k).filter(|v| !v.is_empty()).map(|v| (k, v))) {
        None => Ok(None),
        Some((k, v)) => auth::parse_token_sha256(k, &v).map(Some),
    }
}

/// Keys that the repo's `.env` files share with the TRON indexer (`TENANT_IDS`, `TENANT_<n>_SQL`,
/// `TENANT_<n>_SERVICE_SQL`, `TENANT_<n>_STREAM` there carry TRON queries and a TRON stream;
/// `TENANT_<n>_TOKEN_SHA256` the project token of TRON's tenant n, which need not be ours). The
/// Solana indexer does not import them from any `.env` file — only from the real process
/// environment (Docker, Coolify), where each service has its own. In a `.env` use `SOL_TENANT_IDS`
/// / `SOL_TENANT_<n>_SQL` / `SOL_TENANT_<n>_SERVICE_SQL` / `SOL_TENANT_<n>_STREAM` /
/// `SOL_TENANT_<n>_TOKEN_SHA256`, which are never skipped.
pub fn tron_owned_key(key: &str) -> bool {
    if key == "TENANT_IDS" {
        return true;
    }
    let Some(rest) = key.strip_prefix("TENANT_") else { return false };
    let Some((id, field)) = rest.split_once('_') else { return false };
    !id.is_empty() && id.bytes().all(|c| c.is_ascii_digit()) && matches!(field, "SQL" | "SERVICE_SQL" | "STREAM" | "TOKEN_SHA256")
}

/// Load `.env` (dotenvy searches the parent directories too, so under `services/sol-indexer` this
/// is the repo-root file) then `../../.env`, without the TRON-owned tenant keys. Neither overrides
/// a variable already set in the process.
pub fn load_env() {
    for path in [".env", "../../.env"] {
        let iter = match dotenvy::from_filename_iter(path) {
            Ok(it) => it,
            Err(dotenvy::Error::Io(e)) if e.kind() == std::io::ErrorKind::NotFound => continue,
            Err(_) => {
                eprintln!("⚠ {path} not readable");
                continue;
            }
        };
        for item in iter {
            let Ok((k, v)) = item else {
                eprintln!("⚠ {path} not fully parsed — a malformed line stopped the loader");
                break;
            };
            if tron_owned_key(&k) || std::env::var_os(&k).is_some() {
                continue;
            }
            // edition 2021; called first thing in main, before any task is spawned (as dotenvy did)
            std::env::set_var(&k, v);
        }
    }
}

/// A variable lookup (non-empty values only). `std::env` in production, a map in tests.
pub type Env<'a> = &'a dyn Fn(&str) -> Option<String>;

pub fn process_env(key: &str) -> Option<String> {
    std::env::var(key).ok().filter(|v| !v.is_empty())
}

/// First non-empty value among `keys`.
fn first(env: Env, keys: &[&str]) -> Option<String> {
    keys.iter().find_map(|k| env(k).filter(|v| !v.is_empty()))
}

/// `SOL_<key>`, else `<key>`.
fn sol(env: Env, key: &str) -> Option<String> {
    first(env, &[&format!("SOL_{key}"), key])
}

/// Build the tenant list.
///
/// - `TENANT_IDS` (or `SOL_TENANT_IDS`) set, e.g. `0,1` → multi-tenant: per id
///   `TENANT_<id>_NAME` (required), `TENANT_<id>_DATABASE_URL` (required), `TENANT_<id>_SQL`
///   (default [`DEFAULT_SQL`]), `TENANT_<id>_SERVICE_SQL` (optional), `TENANT_<id>_STREAM` (default
///   `solana:deposits:<name>`); each also as `SOL_TENANT_<id>_*`, which wins.
/// - unset → legacy single tenant (id 0), exactly the pre-tenant behaviour: `SOL_TENANT_0_DATABASE_URL`
///   / `TENANT_0_DATABASE_URL` / `DATABASE_URL`, `SOL_TENANT_0_SQL` and `SOL_TENANT_0_SERVICE_SQL`
///   (prefixed only), name
///   `SOL_TENANT_0_NAME` / `TENANT_0_NAME` (default `appzenith`), stream `SOL_TENANT_0_STREAM`
///   (prefixed only, default `solana:deposits:appzenith`);
/// - unset and none of those set → zero tenants: the indexer boots, serves `/health` and
///   `/status`, and emits nothing until tenants are configured and it is restarted.
///
/// Returns `(tenants, default tenant id)`. Fail-closed on a malformed `TENANT_IDS`, a missing
/// required key, a duplicate id / name / stream, or more than `MAX_TENANTS`.
pub fn parse_tenants(env: Env) -> anyhow::Result<(Vec<TenantCfg>, u32)> {
    let raw = first(env, &["SOL_TENANT_IDS", "TENANT_IDS"]);
    let Some(raw) = raw else {
        let database_url = first(env, &["SOL_TENANT_0_DATABASE_URL", "TENANT_0_DATABASE_URL", "DATABASE_URL"]);
        let sql = first(env, &["SOL_TENANT_0_SQL"]);
        let service_sql = first(env, &["SOL_TENANT_0_SERVICE_SQL"]);
        let stream = first(env, &["SOL_TENANT_0_STREAM"]);
        if database_url.is_none() && sql.is_none() && service_sql.is_none() && stream.is_none() {
            return Ok((Vec::new(), 0));
        }
        let database_url = database_url.ok_or_else(|| anyhow::anyhow!("DATABASE_URL (or TENANT_0_DATABASE_URL) is required for the single-tenant setup"))?;
        let t = TenantCfg {
            id: 0,
            name: first(env, &["SOL_TENANT_0_NAME", "TENANT_0_NAME"]).unwrap_or_else(|| LEGACY_NAME.into()),
            database_url,
            sql: sql.unwrap_or_else(|| DEFAULT_SQL.into()),
            service_sql,
            stream: stream.unwrap_or_else(|| LEGACY_STREAM.into()),
            token_sha256: token(env, &["SOL_TENANT_0_TOKEN_SHA256", "TENANT_0_TOKEN_SHA256"])?,
        };
        return Ok((vec![t], 0));
    };

    let mut ids: Vec<u32> = Vec::new();
    for part in raw.split(',').map(str::trim).filter(|p| !p.is_empty()) {
        ids.push(part.parse().map_err(|_| anyhow::anyhow!("TENANT_IDS entry `{part}` is not a number"))?);
    }
    // present but degenerate (`,`, spaces): the operator meant multi-tenant — never degrade silently
    anyhow::ensure!(!ids.is_empty(), "TENANT_IDS is set but lists no tenant id — fail-closed (unset it to boot with zero tenants)");
    anyhow::ensure!(ids.len() <= MAX_TENANTS, "too many tenants: {} (max {MAX_TENANTS} — owners are packed into a u64 bitmask)", ids.len());

    let mut tenants = Vec::with_capacity(ids.len());
    for id in &ids {
        let key = |f: &str| format!("TENANT_{id}_{f}");
        let name = sol(env, &key("NAME")).map(|n| n.trim().to_string()).filter(|n| !n.is_empty());
        let name = name.ok_or_else(|| anyhow::anyhow!("TENANT_{id}_NAME is required (TENANT_IDS lists {id})"))?;
        let database_url = sol(env, &key("DATABASE_URL")).ok_or_else(|| anyhow::anyhow!("TENANT_{id}_DATABASE_URL is required (TENANT_IDS lists {id})"))?;
        let sql = sol(env, &key("SQL")).unwrap_or_else(|| DEFAULT_SQL.into());
        let service_sql = sol(env, &key("SERVICE_SQL"));
        let stream = sol(env, &key("STREAM")).unwrap_or_else(|| format!("solana:deposits:{name}"));
        let token_sha256 = token(env, &[&format!("SOL_TENANT_{id}_TOKEN_SHA256"), &key("TOKEN_SHA256")])?;
        tenants.push(TenantCfg { id: *id, name, database_url, sql, service_sql, stream, token_sha256 });
    }

    // id → default / ordering, name → /watch routing, stream → delivery: two tenants sharing any
    // of them would merge two projects' deposits
    for (i, t) in tenants.iter().enumerate() {
        for o in &tenants[i + 1..] {
            anyhow::ensure!(t.id != o.id, "duplicate tenant id {}", t.id);
            anyhow::ensure!(!t.name.eq_ignore_ascii_case(&o.name), "duplicate tenant name `{}` (names key /watch routing)", t.name);
            anyhow::ensure!(t.stream != o.stream, "tenants `{}` and `{}` resolve to the same stream `{}` (each tenant needs its own)", t.name, o.name, t.stream);
        }
    }
    let named: Vec<(&str, Option<TokenHash>)> = tenants.iter().map(|t| (t.name.as_str(), t.token_sha256)).collect();
    auth::check_unique_hashes(&named)?;

    let default_id = if ids.contains(&0) {
        0
    } else {
        tracing::warn!("no tenant with id 0; /watch without ?name= goes to `{}` (id {})", tenants[0].name, tenants[0].id);
        tenants[0].id
    };
    Ok((tenants, default_id))
}

fn env_ms(env: Env, keys: &[&str], default_ms: u64) -> Duration {
    Duration::from_millis(first(env, keys).and_then(|v| v.parse().ok()).unwrap_or(default_ms))
}

pub struct Config {
    pub port: u16,
    /// One token for the whole indexer (every tenant's registry calls). Project tokens are per
    /// tenant (`TenantCfg::token_sha256`).
    pub admin_token: Option<String>,
    /// The hub deposit copy (`HUB_DEPOSITS_STREAM`); None = off.
    pub hub: Option<HubCfg>,
    pub tenants: Vec<TenantCfg>,
    /// `/watch` etc. without `?name=` act on this tenant.
    pub default_tenant_id: u32,
    /// The indexer's OWN Dragonfly: per-address state, the webhook shards and every tenant's stream.
    pub dragonfly_url: String,
    pub reload_interval: Duration,
    pub backfill_interval: Duration,
    pub backfill_max: usize,
    pub backfill_sweep: usize,
    pub backfill_since_ms: i64,
    /// An address added or active this recently is walked every pass (within `backfill_max`).
    pub backfill_recent_ms: i64,
    pub rpc_pace: Option<Duration>,
    pub helius_api_key: String,
    pub helius_webhook_url: String,
    pub helius_webhook_secret: String,
    pub helius_rpc_url: Option<String>,
    /// Least time between two batches of Helius webhook edits: every create / edit costs 100
    /// credits, whatever it changes, so new addresses are batched. The backfill walks them meanwhile.
    pub helius_put_min_interval: Duration,
    /// Webhooks (shards) at most; Business allows 50 per account.
    pub helius_webhook_max: usize,
    /// Addresses per webhook shard (Helius caps a webhook at 100,000).
    pub helius_shard_size: usize,
}

impl Config {
    pub fn from_env() -> anyhow::Result<Self> {
        Self::from(&process_env)
    }

    pub fn from(env: Env) -> anyhow::Result<Self> {
        let helius_api_key = first(env, &["HELIUS_API_KEY"]).unwrap_or_default();
        // HELIUS_RPC_URL may be the bare endpoint; the key from HELIUS_API_KEY is attached here
        let helius_rpc_url = first(env, &["HELIUS_RPC_URL"]).map(|u| helius_url_with_key(&u, &helius_api_key)).or_else(|| {
            (!helius_api_key.is_empty()).then(|| format!("https://mainnet.helius-rpc.com/?api-key={helius_api_key}"))
        });
        let num = |keys: &[&str], default: usize| first(env, keys).and_then(|v| v.parse().ok()).unwrap_or(default);
        let (tenants, default_tenant_id) = parse_tenants(env)?;
        let hub = parse_hub(env)?;
        check_hub(hub.as_ref(), &tenants)?;
        Ok(Self {
            port: first(env, &["SOL_INDEXER_PORT"]).and_then(|v| v.parse().ok()).unwrap_or(21041),
            admin_token: first(env, &["SOL_INDEXER_ADMIN_TOKEN", "INDEXER_ADMIN_TOKEN"]),
            hub,
            tenants,
            default_tenant_id,
            dragonfly_url: first(env, &["DRAGONFLY_URL"]).unwrap_or_else(|| "redis://127.0.0.1:21011".into()),
            reload_interval: env_ms(env, &["SOL_INDEXER_RELOAD_INTERVAL_MS", "INDEXER_RELOAD_INTERVAL_MS"], 3_600_000),
            backfill_interval: env_ms(env, &["SOL_INDEXER_BACKFILL_INTERVAL_MS", "INDEXER_BACKFILL_INTERVAL_MS"], 300_000),
            backfill_max: num(&["SOL_INDEXER_BACKFILL_MAX_ADDRESSES", "INDEXER_BACKFILL_MAX_ADDRESSES"], 500),
            backfill_sweep: num(&["SOL_INDEXER_BACKFILL_SWEEP_ADDRESSES", "INDEXER_BACKFILL_SWEEP_ADDRESSES"], 100),
            backfill_since_ms: first(env, &["SOL_INDEXER_BACKFILL_SINCE_MS", "INDEXER_BACKFILL_SINCE_MS"]).and_then(|v| v.parse().ok()).unwrap_or(0),
            backfill_recent_ms: num(&["SOL_INDEXER_BACKFILL_RECENT_HOURS", "INDEXER_BACKFILL_RECENT_HOURS"], 24) as i64 * 3_600_000,
            rpc_pace: first(env, &["SOL_INDEXER_RPC_PACE_MS"]).and_then(|v| v.parse().ok()).map(Duration::from_millis),
            helius_api_key,
            helius_webhook_url: first(env, &["HELIUS_WEBHOOK_URL"]).unwrap_or_default(),
            helius_webhook_secret: first(env, &["HELIUS_WEBHOOK_SECRET"]).unwrap_or_default(),
            helius_rpc_url,
            helius_put_min_interval: env_ms(env, &["HELIUS_WEBHOOK_MIN_INTERVAL_MS"], 300_000),
            helius_webhook_max: num(&["HELIUS_WEBHOOK_MAX"], 45),
            helius_shard_size: num(&["HELIUS_WEBHOOK_SHARD_SIZE"], 95_000),
        })
    }
}

/// A Helius RPC URL with the api key attached: `HELIUS_RPC_URL` may be the bare endpoint
/// (https://mainnet.helius-rpc.com) with the key in `HELIUS_API_KEY`. A URL that already carries
/// `api-key=`, or one that is not Helius, is left as it is.
pub fn helius_url_with_key(url: &str, key: &str) -> String {
    let key = key.trim();
    if key.is_empty() || url.contains("api-key=") || !url.contains("helius") {
        return url.to_string();
    }
    let sep = if url.contains('?') { if url.ends_with('?') || url.ends_with('&') { "" } else { "&" } } else if url.ends_with('/') { "?" } else { "/?" };
    format!("{url}{sep}api-key={key}")
}

#[cfg(test)]
mod tests {
    use super::*;
    use std::collections::HashMap;

    fn parse(vars: &[(&str, &str)]) -> anyhow::Result<(Vec<TenantCfg>, u32)> {
        let m: HashMap<String, String> = vars.iter().map(|(k, v)| (k.to_string(), v.to_string())).collect();
        parse_tenants(&move |k: &str| m.get(k).cloned())
    }

    fn err(vars: &[(&str, &str)]) -> String {
        format!("{:#}", parse(vars).unwrap_err())
    }

    /// The query the hub sets for the projects' `service_wallet` table (there is no crate default).
    const HUB_SERVICE_SQL: &str = "SELECT \"type\", address FROM service_wallet WHERE network='solana'";

    const DB_A: &str = "postgresql://a@db-a/a";
    const DB_B: &str = "postgresql://b@db-b/b";

    #[test]
    fn multi_tenant_with_defaults_and_overrides() {
        let (t, def) = parse(&[
            ("TENANT_IDS", "0, 1"),
            ("TENANT_0_NAME", "zenith"),
            ("TENANT_0_DATABASE_URL", DB_A),
            ("TENANT_1_NAME", "other"),
            ("TENANT_1_DATABASE_URL", DB_B),
            ("TENANT_1_SQL", "SELECT pubkey FROM wallets"),
            ("TENANT_1_STREAM", "sol:other"),
            // ignored in multi-tenant mode
            ("DATABASE_URL", "postgresql://legacy/x"),
        ])
        .unwrap();
        assert_eq!(def, 0);
        assert_eq!(
            t,
            vec![
                TenantCfg { id: 0, name: "zenith".into(), database_url: DB_A.into(), sql: DEFAULT_SQL.into(), service_sql: None, stream: "solana:deposits:zenith".into(), token_sha256: None },
                TenantCfg { id: 1, name: "other".into(), database_url: DB_B.into(), sql: "SELECT pubkey FROM wallets".into(), service_sql: None, stream: "sol:other".into(), token_sha256: None },
            ]
        );
    }

    #[test]
    fn sol_prefixed_tenant_keys_win() {
        let (t, _) = parse(&[
            ("SOL_TENANT_IDS", "3"),
            ("TENANT_IDS", "0"),
            ("TENANT_3_NAME", "x"),
            ("SOL_TENANT_3_NAME", "y"),
            ("TENANT_3_DATABASE_URL", DB_A),
            ("TENANT_3_STREAM", "tron:deposits:y"),
            ("SOL_TENANT_3_STREAM", "solana:deposits:y"),
        ])
        .unwrap();
        assert_eq!((t[0].id, t[0].name.as_str(), t[0].stream.as_str()), (3, "y", "solana:deposits:y"));
    }

    #[test]
    fn the_default_tenant_is_id_0_else_the_first() {
        let (_, def) = parse(&[("TENANT_IDS", "5,0"), ("TENANT_5_NAME", "a"), ("TENANT_5_DATABASE_URL", DB_A), ("TENANT_0_NAME", "b"), ("TENANT_0_DATABASE_URL", DB_B)]).unwrap();
        assert_eq!(def, 0);
        let (_, def) = parse(&[("TENANT_IDS", "7,2"), ("TENANT_7_NAME", "a"), ("TENANT_7_DATABASE_URL", DB_A), ("TENANT_2_NAME", "b"), ("TENANT_2_DATABASE_URL", DB_B)]).unwrap();
        assert_eq!(def, 7);
    }

    #[test]
    fn legacy_single_tenant_is_unchanged() {
        // the current deployments: DATABASE_URL + TENANT_0_NAME + SOL_TENANT_0_STREAM
        let (t, def) = parse(&[("DATABASE_URL", DB_A), ("TENANT_0_NAME", "zenith"), ("SOL_TENANT_0_STREAM", "solana:deposits:zenith")]).unwrap();
        assert_eq!(def, 0);
        assert_eq!(t, vec![TenantCfg { id: 0, name: "zenith".into(), database_url: DB_A.into(), sql: DEFAULT_SQL.into(), service_sql: None, stream: "solana:deposits:zenith".into(), token_sha256: None }]);
        // bare DATABASE_URL: the historical defaults (stream NOT derived from the name)
        let (t, _) = parse(&[("DATABASE_URL", DB_A)]).unwrap();
        assert_eq!((t[0].name.as_str(), t[0].stream.as_str(), t[0].sql.as_str()), ("appzenith", "solana:deposits:appzenith", DEFAULT_SQL));
        let (t, _) = parse(&[("DATABASE_URL", DB_A), ("TENANT_0_NAME", "zenith")]).unwrap();
        assert_eq!(t[0].stream, "solana:deposits:appzenith");
        // precedence of the legacy keys; the generic TENANT_0_SQL / TENANT_0_STREAM are TRON's
        let (t, _) = parse(&[
            ("DATABASE_URL", DB_A),
            ("TENANT_0_DATABASE_URL", DB_B),
            ("SOL_TENANT_0_NAME", "sol"),
            ("TENANT_0_NAME", "tron"),
            ("TENANT_0_SQL", "SELECT address FROM deposit_address WHERE network='tron'"),
            ("TENANT_0_STREAM", "tron:deposits:appzenith"),
            ("SOL_TENANT_0_SQL", "SELECT 1"),
        ])
        .unwrap();
        assert_eq!((t[0].database_url.as_str(), t[0].name.as_str(), t[0].sql.as_str(), t[0].stream.as_str()), (DB_B, "sol", "SELECT 1", "solana:deposits:appzenith"));
        let (t, _) = parse(&[("DATABASE_URL", DB_A), ("SOL_TENANT_0_DATABASE_URL", DB_B)]).unwrap();
        assert_eq!(t[0].database_url, DB_B);
    }

    #[test]
    fn service_sql_is_optional_and_parsed_like_the_deposits_sql() {
        let svc = |vars: &[(&str, &str)]| parse(vars).unwrap().0.into_iter().map(|t| t.service_sql).collect::<Vec<_>>();
        let base = [("TENANT_IDS", "0,1"), ("TENANT_0_NAME", "a"), ("TENANT_0_DATABASE_URL", DB_A), ("TENANT_1_NAME", "b"), ("TENANT_1_DATABASE_URL", DB_B)];
        let with = |extra: &[(&'static str, &'static str)]| {
            let mut v = base.to_vec();
            v.extend_from_slice(extra);
            svc(&v)
        };
        // unset or empty = no service load
        assert_eq!(with(&[]), vec![None, None]);
        assert_eq!(with(&[("TENANT_1_SERVICE_SQL", "")]), vec![None, None]);
        // per tenant; the SOL_ form wins, an empty SOL_ value falls back to the generic one
        assert_eq!(with(&[("TENANT_1_SERVICE_SQL", HUB_SERVICE_SQL)]), vec![None, Some(HUB_SERVICE_SQL.to_string())]);
        assert_eq!(with(&[("TENANT_0_SERVICE_SQL", "SELECT 1"), ("SOL_TENANT_0_SERVICE_SQL", "SELECT 2")]), vec![Some("SELECT 2".to_string()), None]);
        assert_eq!(with(&[("TENANT_0_SERVICE_SQL", "SELECT 1"), ("SOL_TENANT_0_SERVICE_SQL", "")]), vec![Some("SELECT 1".to_string()), None]);
        // the legacy single tenant: prefixed only (the generic TENANT_0_SERVICE_SQL is TRON's)
        assert_eq!(svc(&[("DATABASE_URL", DB_A), ("TENANT_0_SERVICE_SQL", "SELECT 1")]), vec![None]);
        assert_eq!(svc(&[("DATABASE_URL", DB_A), ("SOL_TENANT_0_SERVICE_SQL", "SELECT 2")]), vec![Some("SELECT 2".to_string())]);
        // like SOL_TENANT_0_SQL, it alone means "single tenant" and then needs a database
        assert!(err(&[("SOL_TENANT_0_SERVICE_SQL", "SELECT 1")]).contains("DATABASE_URL"));
    }

    #[test]
    fn nothing_set_boots_with_zero_tenants() {
        assert_eq!(parse(&[]).unwrap(), (Vec::new(), 0));
        // unrelated keys, and an empty TENANT_IDS, are "nothing"
        assert_eq!(parse(&[("TENANT_IDS", ""), ("TENANT_0_NAME", "zenith"), ("HELIUS_API_KEY", "k")]).unwrap(), (Vec::new(), 0));
    }

    #[test]
    fn fail_closed() {
        assert!(err(&[("TENANT_IDS", " , ")]).contains("lists no tenant id"));
        assert!(err(&[("TENANT_IDS", "0,x")]).contains("`x` is not a number"));
        assert!(err(&[("TENANT_IDS", "0"), ("TENANT_0_DATABASE_URL", DB_A)]).contains("TENANT_0_NAME is required"));
        assert!(err(&[("TENANT_IDS", "0"), ("TENANT_0_NAME", "  "), ("TENANT_0_DATABASE_URL", DB_A)]).contains("TENANT_0_NAME is required"));
        assert!(err(&[("TENANT_IDS", "0"), ("TENANT_0_NAME", "a")]).contains("TENANT_0_DATABASE_URL is required"));
        let two = |extra: &[(&'static str, &'static str)]| {
            let mut v = vec![("TENANT_IDS", "0,1"), ("TENANT_0_NAME", "a"), ("TENANT_0_DATABASE_URL", DB_A), ("TENANT_1_NAME", "b"), ("TENANT_1_DATABASE_URL", DB_B)];
            v.extend_from_slice(extra);
            err(&v)
        };
        assert!(two(&[("TENANT_1_NAME", "A")]).contains("duplicate tenant name"));
        assert!(two(&[("TENANT_1_STREAM", "solana:deposits:a")]).contains("same stream"));
        assert!(err(&[("TENANT_IDS", "0,0"), ("TENANT_0_NAME", "a"), ("TENANT_0_DATABASE_URL", DB_A)]).contains("duplicate tenant id 0"));
        // legacy keys without a database
        assert!(err(&[("SOL_TENANT_0_SQL", "SELECT 1")]).contains("DATABASE_URL"));
        // the owner mask has 64 bits
        let ids: Vec<String> = (0..=MAX_TENANTS).map(|i| i.to_string()).collect();
        let joined = ids.join(",");
        assert!(err(&[("TENANT_IDS", joined.as_str())]).contains("too many tenants"));
    }

    #[test]
    fn the_root_env_keeps_its_tron_tenant_keys() {
        for k in ["TENANT_IDS", "TENANT_0_SQL", "TENANT_0_STREAM", "TENANT_12_SQL", "TENANT_3_TOKEN_SHA256", "TENANT_2_SERVICE_SQL"] {
            assert!(tron_owned_key(k), "{k}");
        }
        for k in ["TENANT_0_NAME", "TENANT_0_DATABASE_URL", "SOL_TENANT_IDS", "SOL_TENANT_0_SQL", "TENANT_X_SQL", "TENANT__SQL", "DATABASE_URL", "SOL_TENANT_3_TOKEN_SHA256", "SOL_TENANT_2_SERVICE_SQL"] {
            assert!(!tron_owned_key(k), "{k}");
        }
    }

    #[test]
    fn full_config_reads_the_shared_keys() {
        let m: HashMap<&str, &str> = [("TENANT_IDS", "0"), ("TENANT_0_NAME", "zenith"), ("TENANT_0_DATABASE_URL", DB_A), ("INDEXER_ADMIN_TOKEN", "t"), ("SOL_INDEXER_ADMIN_TOKEN", "s"), ("HELIUS_API_KEY", "k")].into();
        let c = Config::from(&|k: &str| m.get(k).map(|v| v.to_string())).unwrap();
        assert_eq!(c.admin_token.as_deref(), Some("s"));
        assert_eq!(c.tenants.len(), 1);
        assert_eq!(c.helius_rpc_url.as_deref(), Some("https://mainnet.helius-rpc.com/?api-key=k"));
        assert_eq!((c.port, c.backfill_max, c.helius_webhook_max), (21041, 500, 45));
    }

    // sha256("abc") and sha256("")
    const H1: &str = "ba7816bf8f01cfea414140de5dae2223b00361a396177a9cb410ff61f20015ad";
    const H2: &str = "e3b0c44298fc1c149afbf4c8996fb92427ae41e4649b934ca495991b7852b855";

    #[test]
    fn project_token_hashes() {
        let two = |extra: &[(&'static str, &'static str)]| {
            let mut v = vec![("TENANT_IDS", "0,1"), ("TENANT_0_NAME", "a"), ("TENANT_0_DATABASE_URL", DB_A), ("TENANT_1_NAME", "b"), ("TENANT_1_DATABASE_URL", DB_B)];
            v.extend_from_slice(extra);
            parse(&v)
        };
        // valid, per tenant, optional
        let (t, _) = two(&[("TENANT_1_TOKEN_SHA256", H1)]).unwrap();
        assert_eq!((t[0].token_sha256, t[1].token_sha256), (None, Some(auth::sha256("abc"))));
        // the SOL_ form wins over the generic one; an empty SOL_ value falls back to it
        let (t, _) = two(&[("TENANT_0_TOKEN_SHA256", H1), ("SOL_TENANT_0_TOKEN_SHA256", H2)]).unwrap();
        assert_eq!(t[0].token_sha256, Some(auth::sha256("")));
        let (t, _) = two(&[("TENANT_0_TOKEN_SHA256", H1), ("SOL_TENANT_0_TOKEN_SHA256", "")]).unwrap();
        assert_eq!(t[0].token_sha256, Some(auth::sha256("abc")));
        // invalid hex fails the config, naming the key it came from
        let e = format!("{:#}", two(&[("TENANT_1_TOKEN_SHA256", "BA7816BF8F01CFEA414140DE5DAE2223B00361A396177A9CB410FF61F20015AD")]).unwrap_err());
        assert!(e.contains("TENANT_1_TOKEN_SHA256"), "{e}");
        let e = format!("{:#}", two(&[("TENANT_1_TOKEN_SHA256", H1), ("SOL_TENANT_1_TOKEN_SHA256", "abc")]).unwrap_err());
        assert!(e.contains("SOL_TENANT_1_TOKEN_SHA256"), "{e}");
        // two tenants with one token
        assert!(format!("{:#}", two(&[("TENANT_0_TOKEN_SHA256", H1), ("TENANT_1_TOKEN_SHA256", H1)]).unwrap_err()).contains("same TOKEN_SHA256"));
        // the legacy single tenant takes TENANT_0_TOKEN_SHA256 (SOL_ first) too
        let (t, _) = parse(&[("DATABASE_URL", DB_A), ("TENANT_0_TOKEN_SHA256", H1)]).unwrap();
        assert_eq!(t[0].token_sha256, Some(auth::sha256("abc")));
        let (t, _) = parse(&[("DATABASE_URL", DB_A), ("TENANT_0_TOKEN_SHA256", H1), ("SOL_TENANT_0_TOKEN_SHA256", H2)]).unwrap();
        assert_eq!(t[0].token_sha256, Some(auth::sha256("")));
        assert!(format!("{:#}", parse(&[("DATABASE_URL", DB_A), ("TENANT_0_TOKEN_SHA256", "x")]).unwrap_err()).contains("TENANT_0_TOKEN_SHA256"));
    }

    #[test]
    fn the_hub_copy_is_off_unless_its_stream_is_set() {
        let hub = |vars: &[(&str, &str)]| {
            let m: HashMap<String, String> = vars.iter().map(|(k, v)| (k.to_string(), v.to_string())).collect();
            parse_hub(&move |k: &str| m.get(k).cloned())
        };
        assert_eq!(hub(&[]).unwrap(), None);
        assert_eq!(hub(&[("HUB_DEPOSITS_STREAM", ""), ("HUB_DEPOSITS_MAXLEN", "5")]).unwrap(), None);
        assert_eq!(hub(&[("HUB_DEPOSITS_STREAM", "hub:deposits")]).unwrap(), Some(HubCfg { stream: "hub:deposits".into(), maxlen: 1_000_000 }));
        assert_eq!(hub(&[("HUB_DEPOSITS_STREAM", "hub:deposits"), ("HUB_DEPOSITS_MAXLEN", "42")]).unwrap(), Some(HubCfg { stream: "hub:deposits".into(), maxlen: 42 }));
        for bad in ["0", "-3", "many"] {
            assert!(hub(&[("HUB_DEPOSITS_STREAM", "hub:deposits"), ("HUB_DEPOSITS_MAXLEN", bad)]).unwrap_err().to_string().contains("HUB_DEPOSITS_MAXLEN"));
        }
        // the full config: off by default, and never one of the tenant streams
        let cfg = |vars: &[(&'static str, &'static str)]| {
            let m: HashMap<&str, &str> = vars.iter().copied().collect();
            Config::from(&move |k: &str| m.get(k).map(|v| v.to_string()))
        };
        assert_eq!(cfg(&[("DATABASE_URL", DB_A)]).unwrap().hub, None);
        assert_eq!(cfg(&[("DATABASE_URL", DB_A), ("HUB_DEPOSITS_STREAM", "hub:deposits")]).unwrap().hub.unwrap().stream, "hub:deposits");
        assert!(cfg(&[("DATABASE_URL", DB_A), ("HUB_DEPOSITS_STREAM", "solana:deposits:appzenith")]).is_err());
    }

    #[test]
    fn a_bare_helius_rpc_url_gets_the_key() {
        assert_eq!(helius_url_with_key("https://mainnet.helius-rpc.com", "k"), "https://mainnet.helius-rpc.com/?api-key=k");
        assert_eq!(helius_url_with_key("https://mainnet.helius-rpc.com/", "k"), "https://mainnet.helius-rpc.com/?api-key=k");
        assert_eq!(helius_url_with_key("https://mainnet.helius-rpc.com/?x=1", "k"), "https://mainnet.helius-rpc.com/?x=1&api-key=k");
        assert_eq!(helius_url_with_key("https://mainnet.helius-rpc.com/?api-key=old", "k"), "https://mainnet.helius-rpc.com/?api-key=old");
        assert_eq!(helius_url_with_key("https://api.mainnet-beta.solana.com", "k"), "https://api.mainnet-beta.solana.com");
        assert_eq!(helius_url_with_key("https://mainnet.helius-rpc.com", ""), "https://mainnet.helius-rpc.com");
        let m: HashMap<&str, &str> = [("HELIUS_RPC_URL", "https://mainnet.helius-rpc.com"), ("HELIUS_API_KEY", "k")].into();
        let c = Config::from(&|k: &str| m.get(k).map(|v| v.to_string())).unwrap();
        assert_eq!(c.helius_rpc_url.as_deref(), Some("https://mainnet.helius-rpc.com/?api-key=k"));
    }
}
