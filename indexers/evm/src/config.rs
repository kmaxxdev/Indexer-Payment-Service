//! Configuration from the environment. One binary serves one chain (`EVM_CHAIN=ethereum|bsc`); the
//! chain picks every default (chain id, port, poll interval, window, range, tokens, the tenant SQL
//! and stream names), so two instances differ only in `EVM_CHAIN` and their RPC / Dragonfly URLs.
//!
//! Tenants follow the tron-indexer scheme (`TENANT_IDS`, `TENANT_<id>_NAME` / `_DATABASE_URL` /
//! `_SQL` / `_STREAM`); an `EVM_`-prefixed key wins over the plain one. Invalid values refuse to
//! start rather than fall back to a default: a wrong finality or token table moves money.

use std::time::Duration;

use crate::evm::{self, Addr20};

/// Tenants are packed into a `u64` owner mask per address (as in tron-indexer).
pub const MAX_TENANTS: usize = 64;

/// Both native coins (ETH, BNB) have 18 decimals.
pub const NATIVE_DECIMALS: u8 = 18;

/// The tenant reload never runs more often than this: each run is every tenant's watched-address
/// query against its production database.
pub const RELOAD_FLOOR: Duration = Duration::from_secs(300);

/// The chain this instance follows. Its name is the `network` label on every emitted deposit and
/// must equal `deposit_address.network`.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum Chain {
    Ethereum,
    Bsc,
}

impl Chain {
    pub fn parse(s: &str) -> Option<Self> {
        match s.trim() {
            "ethereum" => Some(Self::Ethereum),
            "bsc" => Some(Self::Bsc),
            _ => None,
        }
    }
    pub fn name(self) -> &'static str {
        match self {
            Self::Ethereum => "ethereum",
            Self::Bsc => "bsc",
        }
    }
    pub fn chain_id(self) -> u64 {
        match self {
            Self::Ethereum => 1,
            Self::Bsc => 56,
        }
    }
    pub fn native_symbol(self) -> &'static str {
        match self {
            Self::Ethereum => "ETH",
            Self::Bsc => "BNB",
        }
    }
    fn default_port(self) -> u16 {
        match self {
            Self::Ethereum => 21043,
            Self::Bsc => 21044,
        }
    }
    fn default_poll_ms(self) -> u64 {
        match self {
            Self::Ethereum => 12_000,
            Self::Bsc => 3_000,
        }
    }
    fn default_recent_blocks(self) -> u64 {
        match self {
            Self::Ethereum => 600,
            Self::Bsc => 8_000,
        }
    }
    /// The nominal block time (BSC as measured 2026-09-30): what the window spans until it is full
    /// and its own timestamps say.
    pub fn block_ms(self) -> u64 {
        match self {
            Self::Ethereum => 12_000,
            Self::Bsc => 450,
        }
    }
    fn default_max_range(self) -> u64 {
        match self {
            Self::Ethereum => 50,
            Self::Bsc => 100,
        }
    }
    /// BSC: a block every 0.45 s makes the per-block read the bulk of the bill, while the watched
    /// set is read in a few calls per round. Ethereum: 7 200 blocks a day cost less than balances.
    fn default_native_mode(self) -> NativeMode {
        match self {
            Self::Ethereum => NativeMode::Blocks,
            Self::Bsc => NativeMode::Balances,
        }
    }
    fn default_tokens(self) -> &'static str {
        match self {
            Self::Ethereum => "USDT:0xdAC17F958D2ee523a2206206994597C13D831ec7:6",
            Self::Bsc => "USDT:0x55d398326f99059fF775485246999027B3197955:18",
        }
    }
    /// Public endpoints for a dev box without `EVM_RPC_URLS` (rate limited; production sets its own).
    fn default_rpc(self) -> &'static str {
        match self {
            Self::Ethereum => "https://ethereum-rpc.publicnode.com",
            Self::Bsc => "https://bsc-rpc.publicnode.com",
        }
    }
}

/// Stream / network prefixes of the project's indexers: a tenant stream that starts with another
/// chain's prefix is a cross-wired env (e.g. the TRON indexer's `TENANT_0_STREAM`).
const KNOWN_NETWORKS: &[&str] = &["tron", "solana", "ton", "ethereum", "bsc"];

/// Contracts whose symbol and decimals the contract table fixes (docs/product/evm-pass-progress.md).
/// A configured entry for one of them must match exactly: USDT has 6 decimals on Ethereum and 18
/// on BSC, and a swapped value would scale every deposit by 10^12.
const KNOWN_TOKENS: &[(Chain, &str, &str, u8)] = &[
    (Chain::Ethereum, "USDT", "0xdAC17F958D2ee523a2206206994597C13D831ec7", 6),
    (Chain::Bsc, "USDT", "0x55d398326f99059fF775485246999027B3197955", 18),
    (Chain::Bsc, "DOGE", "0xbA2aE424d960c26247Dd6c32edC70B295c744C43", 8),
];

/// How native-coin (ETH / BNB) deposits are found.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum NativeMode {
    /// Every block with its transactions (`eth_getBlockByNumber(n, true)`): the cost grows with
    /// the chain (BSC ≈ 192k blocks a day), not with the watched set.
    Blocks,
    /// The balances of the watched deposit addresses every `EVM_BALANCE_SCAN_SECS` at the final
    /// head (one `eth_call` per `EVM_BALANCE_BATCH` addresses), and only where a balance changed
    /// the block found by bisection and read (`balances.rs`). The cost grows with the watched set.
    Balances,
}

impl NativeMode {
    pub fn parse(s: &str) -> anyhow::Result<Self> {
        match s.trim().to_ascii_lowercase().as_str() {
            "blocks" => Ok(Self::Blocks),
            "balances" => Ok(Self::Balances),
            other => anyhow::bail!("EVM_NATIVE_MODE must be blocks or balances, got `{other}`"),
        }
    }
    pub fn name(self) -> &'static str {
        match self {
            Self::Blocks => "blocks",
            Self::Balances => "balances",
        }
    }
}

/// The most addresses one balance `eth_call` may read: ≈ 2 700 gas each (a cold BALANCE) plus 320
/// bytes of calldata gas, so 15 000 stay under the 50M `eth_call` gas cap geth (and the BSC fork)
/// ship with. A node with a lower cap answers "out of gas" and the batch is halved.
pub const MAX_BALANCE_BATCH: usize = 15_000;

/// Which block counts as final.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum Finality {
    /// The `finalized` tag (the default).
    Finalized,
    /// The `safe` tag.
    Safe,
    /// `latest` minus this many blocks (at least 1).
    Confirmations(u64),
}

impl Finality {
    pub fn parse(s: &str) -> anyhow::Result<Self> {
        let s = s.trim().to_ascii_lowercase();
        match s.as_str() {
            "finalized" => Ok(Self::Finalized),
            "safe" => Ok(Self::Safe),
            _ => {
                let n: u64 = s
                    .parse()
                    .map_err(|_| anyhow::anyhow!("EVM_FINALITY must be finalized, safe or a confirmation count, got `{s}`"))?;
                // 0 would be `latest`: not final on either chain
                anyhow::ensure!(n >= 1, "EVM_FINALITY=0 means the latest block, which is not final — use at least 1");
                Ok(Self::Confirmations(n))
            }
        }
    }
    /// The block tag the head poll asks for.
    pub fn tag(self) -> &'static str {
        match self {
            Self::Finalized => "finalized",
            Self::Safe => "safe",
            Self::Confirmations(_) => "latest",
        }
    }
    /// Blocks subtracted from the polled block (0 for the tags).
    pub fn offset(self) -> u64 {
        match self {
            Self::Confirmations(n) => n,
            _ => 0,
        }
    }
    pub fn label(self) -> String {
        match self {
            Self::Confirmations(n) => n.to_string(),
            other => other.tag().to_string(),
        }
    }
}

/// A token whose Transfer events are indexed.
#[derive(Clone, Debug, PartialEq)]
pub struct TokenSpec {
    pub symbol: String,
    pub contract: Addr20,
    /// The EIP-55 spelling, emitted as the stream's `contract`.
    pub contract_checksum: String,
    pub decimals: u8,
}

/// One tenant (project). Its watched set is cold-loaded from ITS Postgres (`database_url` + `sql`,
/// read-only) and its deposits go to ITS stream in the indexer's Dragonfly. `id` is the numeric
/// handle from `TENANT_IDS` (the default tenant is id 0); `name` routes `/watch?name=` and is the
/// `tenant` field of every stream message. (Debug by hand: the database URL carries a password.)
#[derive(Clone, PartialEq)]
pub struct TenantCfg {
    pub id: u32,
    pub name: String,
    pub database_url: String,
    pub sql: String,
    pub stream: String,
}

/// Debug by hand below: the RPC URLs carry an API key, the admin token is a secret.
#[derive(Clone)]
pub struct Config {
    pub chain: Chain,
    /// Every RPC endpoint must answer this from `eth_chainId`.
    pub chain_id: u64,
    /// JSON-RPC endpoints, the first preferred. They may carry an API key in the path: never log
    /// them (the provider logs scheme://host only).
    pub rpc_urls: Vec<String>,
    /// Requests per second across all endpoints (unset: unthrottled).
    pub rps: Option<f64>,
    pub tokens: Vec<TokenSpec>,
    /// Index native-coin transfers (EVM_NATIVE).
    pub native: bool,
    /// How (EVM_NATIVE_MODE): every block (`blocks`, the Ethereum default) or the balances of the
    /// watched deposit addresses (`balances`, the BSC default).
    pub native_mode: NativeMode,
    /// Balances mode: one round per this interval (EVM_BALANCE_SCAN_SECS).
    pub balance_scan: Duration,
    /// Balances mode: addresses per `eth_call` (EVM_BALANCE_BATCH).
    pub balance_batch: usize,
    pub finality: Finality,
    pub poll_interval: Duration,
    /// Most blocks per follower range (one `eth_getLogs` each).
    pub max_range: u64,
    /// Blocks fetched at once within a range.
    pub fetch_concurrency: usize,
    /// Blocks of candidate transfers kept in memory for back-filling newly watched addresses.
    pub recent_blocks: u64,
    /// After a process restart the follower resumes this many blocks before its saved cursor, so
    /// transfers the previous run read to addresses it did not watch yet (the window died with it)
    /// are read again with every address loaded. Default: the window.
    pub boot_rewind: u64,
    /// First block on a first boot (no saved cursor); default: the finalized head.
    pub start_block: Option<u64>,
    /// `/health` answers 503 when the cursor has not moved for this long and the head poll, the
    /// node's head or the cursor explains why.
    pub health_stale: Duration,
    /// How often each tenant's query is re-run as a backstop behind `/watch` (0 disables it).
    pub reload_interval: Duration,
    pub port: u16,
    /// If set, the registry API requires it in an `X-Indexer-Token` header.
    pub admin_token: Option<String>,
    /// The indexer's OWN Redis/Dragonfly: the cursor and every tenant's output stream.
    pub dragonfly_url: String,
    pub tenants: Vec<TenantCfg>,
    /// `/watch` etc. without `?name=` act on this tenant.
    pub default_tenant_id: u32,
}

impl std::fmt::Debug for TenantCfg {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.debug_struct("TenantCfg")
            .field("id", &self.id)
            .field("name", &self.name)
            .field("database_url", &"<redacted>")
            .field("sql", &self.sql)
            .field("stream", &self.stream)
            .finish()
    }
}

impl std::fmt::Debug for Config {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.debug_struct("Config")
            .field("chain", &self.chain)
            .field("rpc", &self.rpc_urls.iter().map(|u| crate::provider::url_label(u)).collect::<Vec<_>>())
            .field("rps", &self.rps)
            .field("tokens", &self.tokens)
            .field("native", &self.native)
            .field("native_mode", &self.native_mode)
            .field("balance_scan", &self.balance_scan)
            .field("balance_batch", &self.balance_batch)
            .field("finality", &self.finality)
            .field("poll_interval", &self.poll_interval)
            .field("max_range", &self.max_range)
            .field("fetch_concurrency", &self.fetch_concurrency)
            .field("recent_blocks", &self.recent_blocks)
            .field("boot_rewind", &self.boot_rewind)
            .field("reload_interval", &self.reload_interval)
            .field("start_block", &self.start_block)
            .field("port", &self.port)
            .field("admin_token", &self.admin_token.as_ref().map(|_| "<set>"))
            .field("tenants", &self.tenants)
            .finish_non_exhaustive()
    }
}

/// A variable lookup (non-empty values only). `std::env` in production, a map in tests.
pub type Env<'a> = &'a dyn Fn(&str) -> Option<String>;

pub fn process_env(key: &str) -> Option<String> {
    std::env::var(key).ok().filter(|v| !v.trim().is_empty())
}

/// First non-empty value among `keys`.
fn first(env: Env, keys: &[&str]) -> Option<String> {
    keys.iter().find_map(|k| env(k).filter(|v| !v.trim().is_empty()))
}

/// `EVM_<key>`, else `<key>`.
fn evm_or(env: Env, key: &str) -> Option<String> {
    first(env, &[&format!("EVM_{key}"), key])
}

fn parse_num<T: std::str::FromStr>(env: Env, keys: &[&str], default: T) -> anyhow::Result<T> {
    match first(env, keys) {
        Some(v) => v.trim().parse().map_err(|_| anyhow::anyhow!("{}=`{v}` is not a valid number", keys[0])),
        None => Ok(default),
    }
}

fn parse_bool(key: &str, v: &str) -> anyhow::Result<bool> {
    match v.trim().to_ascii_lowercase().as_str() {
        "1" | "true" | "yes" | "on" => Ok(true),
        "0" | "false" | "no" | "off" => Ok(false),
        _ => anyhow::bail!("{key}=`{v}` is not a boolean (true/false)"),
    }
}

/// Keys that the repo's `.env` files share with the TRON indexer (`TENANT_IDS`, `TENANT_<n>_SQL`,
/// `TENANT_<n>_STREAM` there carry a TRON query and a TRON stream). They are never imported from a
/// `.env` file, only from the real process environment (Docker, Coolify), where each service has
/// its own. In a `.env` use `EVM_TENANT_IDS` / `EVM_TENANT_<n>_*`, which are never skipped.
pub fn tron_owned_key(key: &str) -> bool {
    if key == "TENANT_IDS" {
        return true;
    }
    let Some(rest) = key.strip_prefix("TENANT_") else { return false };
    let Some((id, field)) = rest.split_once('_') else { return false };
    !id.is_empty() && id.bytes().all(|c| c.is_ascii_digit()) && (field == "SQL" || field == "STREAM")
}

/// Load `.env` (dotenvy searches the parent directories too, so under `services/evm-indexer` this
/// is the repo-root file) then `../../.env`, without the TRON-owned tenant keys. Neither overrides
/// a variable already set in the process.
pub fn load_env() {
    for path in [".env", "../../.env"] {
        let iter = match dotenvy::from_filename_iter(path) {
            Ok(it) => it,
            Err(dotenvy::Error::Io(e)) if e.kind() == std::io::ErrorKind::NotFound => continue,
            Err(_) => {
                eprintln!("{path} not readable");
                continue;
            }
        };
        for item in iter {
            let Ok((k, v)) = item else {
                eprintln!("{path} not fully parsed — a malformed line stopped the loader");
                break;
            };
            if tron_owned_key(&k) || std::env::var_os(&k).is_some() {
                continue;
            }
            // edition 2021; called first thing in main, before any task is spawned
            std::env::set_var(&k, v);
        }
    }
}

/// Parse `EVM_TOKENS`: a comma list of `SYMBOL:0xCONTRACT:DECIMALS`.
pub fn parse_tokens(chain: Chain, spec: &str) -> anyhow::Result<Vec<TokenSpec>> {
    let mut out: Vec<TokenSpec> = Vec::new();
    for part in spec.split(',').map(str::trim).filter(|p| !p.is_empty()) {
        let f: Vec<&str> = part.split(':').map(str::trim).collect();
        anyhow::ensure!(f.len() == 3, "EVM_TOKENS entry must be SYMBOL:CONTRACT:DECIMALS, got `{part}`");
        let symbol = f[0].to_string();
        anyhow::ensure!(
            !symbol.is_empty() && symbol.bytes().all(|c| c.is_ascii_alphanumeric()),
            "EVM_TOKENS: bad symbol in `{part}`"
        );
        let contract = evm::parse_addr(f[1]).ok_or_else(|| anyhow::anyhow!("EVM_TOKENS: bad contract address in `{part}`"))?;
        let decimals: u8 = f[2].parse().map_err(|_| anyhow::anyhow!("EVM_TOKENS: bad decimals in `{part}`"))?;
        anyhow::ensure!(decimals <= 77, "EVM_TOKENS: decimals out of range in `{part}`");
        for (c, sym, addr, dec) in KNOWN_TOKENS {
            if *c == chain && evm::parse_addr(addr) == Some(contract) {
                anyhow::ensure!(
                    symbol == *sym && decimals == *dec,
                    "EVM_TOKENS: {addr} on {} is {sym} with {dec} decimals, not {symbol} with {decimals}",
                    chain.name()
                );
            }
        }
        anyhow::ensure!(!out.iter().any(|t| t.contract == contract), "EVM_TOKENS lists {} twice", f[1]);
        anyhow::ensure!(!out.iter().any(|t| t.symbol == symbol), "EVM_TOKENS lists the symbol {symbol} twice");
        out.push(TokenSpec { symbol, contract, contract_checksum: evm::to_checksum(&contract), decimals });
    }
    // the window stores the token index in a byte
    anyhow::ensure!(out.len() <= 16, "EVM_TOKENS lists more than 16 tokens");
    Ok(out)
}

/// Parse `EVM_RPC_URLS` (comma list). The URLs are secrets (a QuickNode key sits in the path), so
/// errors name the entry by position only.
pub fn parse_rpc_urls(raw: &str) -> anyhow::Result<Vec<String>> {
    let mut out: Vec<String> = Vec::new();
    for (i, u) in raw.split(',').map(str::trim).filter(|u| !u.is_empty()).enumerate() {
        let parsed = reqwest::Url::parse(u).map_err(|_| anyhow::anyhow!("EVM_RPC_URLS entry #{} is not a valid URL", i + 1))?;
        anyhow::ensure!(
            matches!(parsed.scheme(), "http" | "https") && parsed.host_str().is_some(),
            "EVM_RPC_URLS entry #{} must be an http(s) URL",
            i + 1
        );
        anyhow::ensure!(!out.iter().any(|o| o == u), "EVM_RPC_URLS entry #{} is listed twice", i + 1);
        out.push(u.to_string());
    }
    anyhow::ensure!(!out.is_empty(), "EVM_RPC_URLS lists no endpoint");
    Ok(out)
}

/// Build the tenant list.
///
/// - `EVM_TENANT_IDS` (or `TENANT_IDS`) set, e.g. `0,1` → per id `TENANT_<id>_NAME` (required),
///   `TENANT_<id>_DATABASE_URL` (required), `TENANT_<id>_SQL` (default: the chain's
///   deposit_address query), `TENANT_<id>_STREAM` (default `<chain>:deposits:<name>`); each also
///   as `EVM_TENANT_<id>_*`, which wins.
/// - unset → zero tenants: the indexer boots, follows the chain and emits nothing until tenants
///   are configured and it is restarted.
///
/// Fail-closed on a malformed list, a missing required key, a duplicate id / name / stream, a
/// stream named after another network, or more than `MAX_TENANTS`.
pub fn parse_tenants(env: Env, chain: Chain) -> anyhow::Result<(Vec<TenantCfg>, u32)> {
    let Some(raw) = first(env, &["EVM_TENANT_IDS", "TENANT_IDS"]) else {
        return Ok((Vec::new(), 0));
    };
    let mut ids: Vec<u32> = Vec::new();
    for part in raw.split(',').map(str::trim).filter(|p| !p.is_empty()) {
        ids.push(part.parse().map_err(|_| anyhow::anyhow!("TENANT_IDS entry `{part}` is not a number"))?);
    }
    // present but degenerate (`,`, spaces): the operator meant multi-tenant — never degrade silently
    anyhow::ensure!(!ids.is_empty(), "TENANT_IDS is set but lists no tenant id — fail-closed (unset it to boot with zero tenants)");
    anyhow::ensure!(ids.len() <= MAX_TENANTS, "too many tenants: {} (max {MAX_TENANTS} — owners are packed into a u64 bitmask)", ids.len());

    let default_sql = format!("SELECT address FROM deposit_address WHERE network='{}' AND status='ACTIVE'", chain.name());
    let mut tenants = Vec::with_capacity(ids.len());
    for id in &ids {
        let key = |f: &str| format!("TENANT_{id}_{f}");
        let name = evm_or(env, &key("NAME")).map(|n| n.trim().to_string());
        let name = name.ok_or_else(|| anyhow::anyhow!("TENANT_{id}_NAME is required (TENANT_IDS lists {id})"))?;
        let database_url = evm_or(env, &key("DATABASE_URL"))
            .ok_or_else(|| anyhow::anyhow!("TENANT_{id}_DATABASE_URL is required (TENANT_IDS lists {id})"))?;
        let sql = evm_or(env, &key("SQL")).unwrap_or_else(|| default_sql.clone());
        let stream = evm_or(env, &key("STREAM")).unwrap_or_else(|| format!("{}:deposits:{name}", chain.name()));
        if let Some((prefix, _)) = stream.split_once(':') {
            anyhow::ensure!(
                prefix == chain.name() || !KNOWN_NETWORKS.contains(&prefix),
                "tenant `{name}` stream `{stream}` belongs to network `{prefix}`, not {} — a cross-wired env would mix two chains' deposits",
                chain.name()
            );
        }
        tenants.push(TenantCfg { id: *id, name, database_url, sql, stream });
    }

    // id → default / ordering, name → /watch routing, stream → delivery: two tenants sharing any of
    // them would merge two projects' deposits
    for (i, t) in tenants.iter().enumerate() {
        for o in &tenants[i + 1..] {
            anyhow::ensure!(t.id != o.id, "duplicate tenant id {}", t.id);
            anyhow::ensure!(!t.name.eq_ignore_ascii_case(&o.name), "duplicate tenant name `{}` (names key /watch routing)", t.name);
            anyhow::ensure!(t.stream != o.stream, "tenants `{}` and `{}` resolve to the same stream `{}` (each tenant needs its own)", t.name, o.name, t.stream);
        }
    }

    let default_id = if ids.contains(&0) {
        0
    } else {
        tracing::warn!("no tenant with id 0; /watch without ?name= goes to `{}` (id {})", tenants[0].name, tenants[0].id);
        tenants[0].id
    };
    Ok((tenants, default_id))
}

impl Config {
    pub fn from_env() -> anyhow::Result<Self> {
        Self::from(&process_env)
    }

    pub fn from(env: Env) -> anyhow::Result<Self> {
        let raw_chain = first(env, &["EVM_CHAIN"]).ok_or_else(|| anyhow::anyhow!("EVM_CHAIN is required (ethereum or bsc)"))?;
        let chain = Chain::parse(&raw_chain).ok_or_else(|| anyhow::anyhow!("EVM_CHAIN must be ethereum or bsc, got `{raw_chain}`"))?;

        let rpc_urls = match first(env, &["EVM_RPC_URLS"]) {
            Some(raw) => parse_rpc_urls(&raw)?,
            None => {
                tracing::warn!("EVM_RPC_URLS is not set — using the public {} endpoint (rate limited; set your own)", chain.name());
                vec![chain.default_rpc().to_string()]
            }
        };
        let rps = match first(env, &["EVM_RPS"]) {
            Some(v) => {
                let r: f64 = v.trim().parse().map_err(|_| anyhow::anyhow!("EVM_RPS=`{v}` is not a number"))?;
                anyhow::ensure!(r.is_finite() && r > 0.0, "EVM_RPS must be above 0");
                Some(r)
            }
            None => None,
        };
        let tokens = parse_tokens(chain, &first(env, &["EVM_TOKENS"]).unwrap_or_else(|| chain.default_tokens().to_string()))?;
        let native = match first(env, &["EVM_NATIVE"]) {
            Some(v) => parse_bool("EVM_NATIVE", &v)?,
            None => true,
        };
        let native_mode = match first(env, &["EVM_NATIVE_MODE"]) {
            Some(v) => NativeMode::parse(&v)?,
            None => chain.default_native_mode(),
        };
        let scan_secs: u64 = parse_num(env, &["EVM_BALANCE_SCAN_SECS"], 30u64)?;
        anyhow::ensure!((1..=3_600).contains(&scan_secs), "EVM_BALANCE_SCAN_SECS must be 1..=3600");
        let balance_batch: usize = parse_num(env, &["EVM_BALANCE_BATCH"], 10_000usize)?;
        anyhow::ensure!(
            (1..=MAX_BALANCE_BATCH).contains(&balance_batch),
            "EVM_BALANCE_BATCH must be 1..={MAX_BALANCE_BATCH} (each address costs ≈ 2 700 gas of the node's eth_call gas cap)"
        );
        let finality = match first(env, &["EVM_FINALITY"]) {
            Some(v) => Finality::parse(&v)?,
            None => Finality::Finalized,
        };
        let poll_ms: u64 = parse_num(env, &["EVM_POLL_MS"], chain.default_poll_ms())?;
        anyhow::ensure!(poll_ms >= 100, "EVM_POLL_MS must be at least 100");
        let max_range: u64 = parse_num(env, &["EVM_MAX_RANGE"], chain.default_max_range())?;
        anyhow::ensure!((1..=10_000).contains(&max_range), "EVM_MAX_RANGE must be 1..=10000");
        let fetch_concurrency: usize = parse_num(env, &["EVM_FETCH_CONCURRENCY"], 8usize)?;
        anyhow::ensure!((1..=256).contains(&fetch_concurrency), "EVM_FETCH_CONCURRENCY must be 1..=256");
        let recent_blocks: u64 = parse_num(env, &["EVM_RECENT_BLOCKS"], chain.default_recent_blocks())?;
        let boot_rewind: u64 = parse_num(env, &["EVM_BOOT_REWIND"], recent_blocks)?;
        let start_block = match first(env, &["EVM_START_BLOCK"]) {
            Some(v) => Some(v.trim().parse::<u64>().map_err(|_| anyhow::anyhow!("EVM_START_BLOCK=`{v}` is not a block number"))?),
            None => None,
        };
        // Ethereum's finalized / safe head moves once per epoch (32 blocks, 6.4 min): the cursor
        // legitimately idles that long, so its default is well above one epoch.
        let stale_default = match (chain, finality) {
            (Chain::Ethereum, Finality::Finalized | Finality::Safe) => 1_200,
            _ => 180,
        };
        let stale_secs: u64 = parse_num(env, &["EVM_HEALTH_STALE_SECS"], stale_default)?;
        let reload_ms: u64 = parse_num(env, &["EVM_RELOAD_INTERVAL_MS", "INDEXER_RELOAD_INTERVAL_MS"], 3_600_000u64)?;
        let port: u16 = parse_num(env, &["EVM_INDEXER_PORT"], chain.default_port())?;
        let (tenants, default_tenant_id) = parse_tenants(env, chain)?;

        Ok(Config {
            chain,
            chain_id: chain.chain_id(),
            rpc_urls,
            rps,
            tokens,
            native,
            native_mode,
            balance_scan: Duration::from_secs(scan_secs),
            balance_batch,
            finality,
            poll_interval: Duration::from_millis(poll_ms),
            max_range,
            fetch_concurrency,
            recent_blocks,
            boot_rewind,
            start_block,
            health_stale: Duration::from_secs(stale_secs.max(10)),
            reload_interval: Duration::from_millis(reload_ms),
            port,
            admin_token: first(env, &["EVM_INDEXER_ADMIN_TOKEN", "INDEXER_ADMIN_TOKEN"]),
            dragonfly_url: evm_or(env, "DRAGONFLY_URL").unwrap_or_else(|| "redis://127.0.0.1:21011".to_string()),
            tenants,
            default_tenant_id,
        })
    }

    /// Does the follower read every block with its transactions (native deposits, blocks mode)?
    pub fn native_blocks(&self) -> bool {
        self.native && self.native_mode == NativeMode::Blocks
    }

    /// Are native deposits found from the balances of the watched addresses (balances mode)?
    pub fn native_balances(&self) -> bool {
        self.native && self.native_mode == NativeMode::Balances
    }

    /// The Redis keys of the balances-mode baselines: the round block, and the hash of the
    /// addresses whose balance is not zero (or whose baseline lags the round).
    pub fn balance_keys(&self) -> (String, String) {
        let c = self.chain.name();
        (format!("evm:{c}:bal:block"), format!("evm:{c}:bal"))
    }

    /// The Redis key of the follower cursor.
    pub fn cursor_key(&self) -> String {
        format!("evm:{}:cursor", self.chain.name())
    }

    /// The time the window spans: `measured` (from its own block timestamps, once it is full), else
    /// EVM_RECENT_BLOCKS × the nominal block time.
    pub fn window_span(&self, measured: Option<Duration>) -> Duration {
        measured.unwrap_or_else(|| Duration::from_millis(self.recent_blocks.saturating_mul(self.chain.block_ms())))
    }

    /// How long to wait between two reloads of the tenant queries: the configured interval, but at
    /// most half the time the window spans. The reload is the last backstop for an address that
    /// neither the api ping nor the payments push delivered, and it back-fills from the window: a
    /// deposit read right after one reload must still be in the window at the next one, with room
    /// for the query itself. (BSC: 8000 blocks × 0.45 s = 1 h, so it reloads every 30 min.) Never
    /// below RELOAD_FLOOR, whatever the window measures or the interval says. 0 = off.
    pub fn reload_every(&self, measured_span: Option<Duration>) -> Duration {
        if self.reload_interval.is_zero() {
            return self.reload_interval;
        }
        let every = if self.recent_blocks == 0 {
            self.reload_interval
        } else {
            self.reload_interval.min(self.window_span(measured_span) / 2)
        };
        every.max(RELOAD_FLOOR)
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use std::collections::HashMap;

    fn env_of(pairs: &[(&str, &str)]) -> impl Fn(&str) -> Option<String> {
        let m: HashMap<String, String> = pairs.iter().map(|(k, v)| (k.to_string(), v.to_string())).collect();
        move |k: &str| m.get(k).cloned().filter(|v| !v.is_empty())
    }

    #[test]
    fn finality_parsing() {
        assert_eq!(Finality::parse("finalized").unwrap(), Finality::Finalized);
        assert_eq!(Finality::parse(" Safe ").unwrap(), Finality::Safe);
        assert_eq!(Finality::parse("12").unwrap(), Finality::Confirmations(12));
        assert_eq!(Finality::Confirmations(12).tag(), "latest");
        assert_eq!(Finality::Confirmations(12).offset(), 12);
        assert_eq!(Finality::Finalized.offset(), 0);
        assert!(Finality::parse("0").is_err(), "latest is not final");
        assert!(Finality::parse("latest").is_err());
        assert!(Finality::parse("-3").is_err());
        assert!(Finality::parse("").is_err());
    }

    #[test]
    fn chain_defaults() {
        let e = env_of(&[("EVM_CHAIN", "ethereum")]);
        let c = Config::from(&e).unwrap();
        assert_eq!((c.chain_id, c.port, c.poll_interval.as_millis(), c.recent_blocks, c.max_range), (1, 21043, 12_000, 600, 50));
        assert_eq!(c.tokens.len(), 1);
        assert_eq!((c.tokens[0].symbol.as_str(), c.tokens[0].decimals), ("USDT", 6));
        assert_eq!(c.tokens[0].contract_checksum, "0xdAC17F958D2ee523a2206206994597C13D831ec7");
        assert!(c.native);
        assert_eq!(c.native_mode, NativeMode::Blocks, "ethereum keeps reading every block");
        assert!(c.native_blocks() && !c.native_balances());
        assert_eq!(c.finality, Finality::Finalized);
        assert_eq!(c.health_stale, Duration::from_secs(1_200));
        assert_eq!(c.cursor_key(), "evm:ethereum:cursor");
        assert!(c.tenants.is_empty());

        let e = env_of(&[("EVM_CHAIN", "bsc"), ("EVM_INDEXER_PORT", "31044"), ("EVM_FINALITY", "15")]);
        let c = Config::from(&e).unwrap();
        assert_eq!((c.chain_id, c.port, c.poll_interval.as_millis(), c.recent_blocks, c.max_range), (56, 31044, 3_000, 8_000, 100));
        assert_eq!(c.boot_rewind, 8_000, "a restart re-reads the window");
        assert_eq!((c.tokens[0].symbol.as_str(), c.tokens[0].decimals), ("USDT", 18));
        assert_eq!(c.tokens[0].contract_checksum, "0x55d398326f99059fF775485246999027B3197955");
        assert_eq!(c.health_stale, Duration::from_secs(180));
        assert_eq!(c.native_mode, NativeMode::Balances, "bsc finds BNB from balances by default");
        assert!(c.native_balances() && !c.native_blocks());
        assert_eq!((c.balance_scan, c.balance_batch), (Duration::from_secs(30), 10_000));
        assert_eq!(c.balance_keys(), ("evm:bsc:bal:block".to_string(), "evm:bsc:bal".to_string()));

        let c = Config::from(&env_of(&[("EVM_CHAIN", "bsc"), ("EVM_NATIVE_MODE", "Blocks"), ("EVM_BALANCE_SCAN_SECS", "60"), ("EVM_BALANCE_BATCH", "5000")])).unwrap();
        assert!(c.native_blocks());
        assert_eq!((c.balance_scan, c.balance_batch), (Duration::from_secs(60), 5_000));
        let c = Config::from(&env_of(&[("EVM_CHAIN", "ethereum"), ("EVM_NATIVE_MODE", "balances")])).unwrap();
        assert!(c.native_balances());
        let c = Config::from(&env_of(&[("EVM_CHAIN", "bsc"), ("EVM_NATIVE", "false")])).unwrap();
        assert!(!c.native_blocks() && !c.native_balances(), "EVM_NATIVE=false: tokens only");
    }

    #[test]
    fn the_reload_runs_at_least_twice_per_window_span() {
        let hour = Duration::from_secs(3_600);
        // ethereum: 600 × 12 s = 2 h, so the hourly reload stays
        let c = Config::from(&env_of(&[("EVM_CHAIN", "ethereum")])).unwrap();
        assert_eq!((c.reload_interval, c.boot_rewind), (hour, 600));
        assert_eq!(c.reload_every(None), hour);
        // bsc: 8000 × 0.45 s = 1 h, so every 30 min even when an hour is configured
        let c = Config::from(&env_of(&[("EVM_CHAIN", "bsc"), ("INDEXER_RELOAD_INTERVAL_MS", "3600000")])).unwrap();
        assert_eq!(c.reload_every(None), Duration::from_secs(1_800));
        // faster blocks shrink the measured span, and the reload follows
        assert_eq!(c.reload_every(Some(Duration::from_secs(2_000))), Duration::from_secs(1_000));
        // but never below 5 min: each reload runs every tenant's query against its production
        // database (a window measured from a few tail blocks once said 10 s)
        let floor = Duration::from_secs(300);
        assert_eq!(c.reload_every(Some(Duration::from_secs(2))), floor);
        assert_eq!(c.reload_every(Some(Duration::ZERO)), floor);
        // a shorter configured interval is raised to the floor; a disabled reload stays off
        let c = Config::from(&env_of(&[("EVM_CHAIN", "bsc"), ("EVM_RELOAD_INTERVAL_MS", "60000")])).unwrap();
        assert_eq!(c.reload_every(None), floor);
        let c = Config::from(&env_of(&[("EVM_CHAIN", "bsc"), ("EVM_RELOAD_INTERVAL_MS", "600000")])).unwrap();
        assert_eq!(c.reload_every(None), Duration::from_secs(600));
        let c = Config::from(&env_of(&[("EVM_CHAIN", "bsc"), ("INDEXER_RELOAD_INTERVAL_MS", "0")])).unwrap();
        assert!(c.reload_every(None).is_zero());
        // no window: the configured interval, floored too
        let c = Config::from(&env_of(&[("EVM_CHAIN", "bsc"), ("EVM_RECENT_BLOCKS", "0")])).unwrap();
        assert_eq!((c.reload_every(None), c.boot_rewind), (hour, 0));
        let c = Config::from(&env_of(&[("EVM_CHAIN", "bsc"), ("EVM_RECENT_BLOCKS", "0"), ("EVM_RELOAD_INTERVAL_MS", "10000")])).unwrap();
        assert_eq!(c.reload_every(None), floor);
        // the rewind has its own knob
        let c = Config::from(&env_of(&[("EVM_CHAIN", "bsc"), ("EVM_BOOT_REWIND", "1500")])).unwrap();
        assert_eq!(c.boot_rewind, 1_500);
        assert!(Config::from(&env_of(&[("EVM_CHAIN", "bsc"), ("EVM_BOOT_REWIND", "-1")])).is_err());
    }

    #[test]
    fn chain_is_required_and_exact() {
        assert!(Config::from(&env_of(&[])).is_err());
        assert!(Config::from(&env_of(&[("EVM_CHAIN", "BSC")])).is_err());
        assert!(Config::from(&env_of(&[("EVM_CHAIN", "polygon")])).is_err());
    }

    #[test]
    fn invalid_knobs_refuse_to_start() {
        for (k, v) in [
            ("EVM_NATIVE", "maybe"),
            ("EVM_MAX_RANGE", "0"),
            ("EVM_POLL_MS", "fast"),
            ("EVM_FINALITY", "latest"),
            ("EVM_RPS", "0"),
            ("EVM_START_BLOCK", "-1"),
            ("EVM_RPC_URLS", "ftp://x"),
            ("EVM_RPC_URLS", ","),
            ("EVM_NATIVE_MODE", "logs"),
            ("EVM_BALANCE_SCAN_SECS", "0"),
            ("EVM_BALANCE_BATCH", "0"),
            ("EVM_BALANCE_BATCH", "20000"),
        ] {
            assert!(Config::from(&env_of(&[("EVM_CHAIN", "ethereum"), (k, v)])).is_err(), "{k}={v}");
        }
    }

    #[test]
    fn tokens_are_checked_against_the_contract_table() {
        // the wrong chain's decimals for a known contract refuse to start
        assert!(parse_tokens(Chain::Ethereum, "USDT:0xdAC17F958D2ee523a2206206994597C13D831ec7:18").is_err());
        assert!(parse_tokens(Chain::Bsc, "USDT:0x55d398326f99059fF775485246999027B3197955:6").is_err());
        assert!(parse_tokens(Chain::Bsc, "USDC:0x55d398326f99059fF775485246999027B3197955:18").is_err());
        // any case parses; the emitted spelling is EIP-55
        let t = parse_tokens(Chain::Ethereum, "USDT:0xdac17f958d2ee523a2206206994597c13d831ec7:6").unwrap();
        assert_eq!(t[0].contract_checksum, "0xdAC17F958D2ee523a2206206994597C13D831ec7");
        // an unknown token is taken as configured
        let t = parse_tokens(Chain::Bsc, "USDT:0x55d398326f99059fF775485246999027B3197955:18, FOO:0x5aAeb6053F3E94C9b9A09f33669435E7Ef1BeAed:9").unwrap();
        assert_eq!(t.len(), 2);
        assert!(parse_tokens(Chain::Bsc, "USDT:0x55d398326f99059fF775485246999027B3197955:18,USDT:0x55d398326f99059fF775485246999027B3197955:18").is_err());
        assert!(parse_tokens(Chain::Bsc, "USDT:0x55d3:18").is_err());
        assert!(parse_tokens(Chain::Bsc, "USDT:0x55d398326f99059fF775485246999027B3197955").is_err());
    }

    #[test]
    fn debug_output_redacts_the_secrets() {
        let e = env_of(&[
            ("EVM_CHAIN", "ethereum"),
            ("EVM_RPC_URLS", "https://x.quiknode.pro/KEY123/"),
            ("INDEXER_ADMIN_TOKEN", "tok456"),
            ("TENANT_IDS", "0"),
            ("TENANT_0_NAME", "t"),
            ("TENANT_0_DATABASE_URL", "postgresql://u:pw789@h/db"),
        ]);
        let d = format!("{:?}", Config::from(&e).unwrap());
        assert!(d.contains("https://x.quiknode.pro"), "{d}");
        for secret in ["KEY123", "tok456", "pw789"] {
            assert!(!d.contains(secret), "{secret} in {d}");
        }
    }

    #[test]
    fn rpc_urls_errors_never_echo_the_url() {
        let e = parse_rpc_urls("https://a.example/KEY123/, not a url").unwrap_err().to_string();
        assert!(e.contains("#2") && !e.contains("KEY123"), "{e}");
        assert_eq!(parse_rpc_urls(" https://a.example/k/ ,https://b.example ").unwrap().len(), 2);
    }

    #[test]
    fn tenants_default_per_chain_and_prefixed_keys_win() {
        let e = env_of(&[
            ("EVM_CHAIN", "bsc"),
            ("TENANT_IDS", "0"),
            ("TENANT_0_NAME", "appzenith"),
            ("TENANT_0_DATABASE_URL", "postgresql://x"),
            ("EVM_TENANT_0_DATABASE_URL", "postgresql://y"),
        ]);
        let c = Config::from(&e).unwrap();
        assert_eq!(c.tenants.len(), 1);
        let t = &c.tenants[0];
        assert_eq!(t.database_url, "postgresql://y");
        assert_eq!(t.stream, "bsc:deposits:appzenith");
        assert_eq!(t.sql, "SELECT address FROM deposit_address WHERE network='bsc' AND status='ACTIVE'");
    }

    #[test]
    fn a_stream_of_another_network_refuses_to_start() {
        let e = env_of(&[
            ("EVM_CHAIN", "ethereum"),
            ("TENANT_IDS", "0"),
            ("TENANT_0_NAME", "appzenith"),
            ("TENANT_0_DATABASE_URL", "postgresql://x"),
            ("TENANT_0_STREAM", "tron:deposits:appzenith"),
        ]);
        assert!(Config::from(&e).is_err());
        let e = env_of(&[
            ("EVM_CHAIN", "ethereum"),
            ("TENANT_IDS", "0"),
            ("TENANT_0_NAME", "appzenith"),
            ("TENANT_0_DATABASE_URL", "postgresql://x"),
            ("TENANT_0_STREAM", "bsc:deposits:appzenith"),
        ]);
        assert!(Config::from(&e).is_err());
    }

    #[test]
    fn tenant_list_is_fail_closed() {
        let base = [("EVM_CHAIN", "ethereum"), ("TENANT_0_NAME", "a"), ("TENANT_0_DATABASE_URL", "p"), ("TENANT_1_NAME", "A"), ("TENANT_1_DATABASE_URL", "p")];
        let with = |extra: (&'static str, &'static str)| {
            let mut v = base.to_vec();
            v.push(extra);
            env_of(&v)
        };
        assert!(Config::from(&with(("TENANT_IDS", ","))).is_err());
        assert!(Config::from(&with(("TENANT_IDS", "0,x"))).is_err());
        assert!(Config::from(&with(("TENANT_IDS", "0,1"))).is_err(), "names a / A collide");
        assert!(Config::from(&with(("TENANT_IDS", "0,2"))).is_err(), "tenant 2 has no name");
    }

    #[test]
    fn tron_owned_keys_are_recognised() {
        assert!(tron_owned_key("TENANT_IDS"));
        assert!(tron_owned_key("TENANT_0_SQL"));
        assert!(tron_owned_key("TENANT_12_STREAM"));
        assert!(!tron_owned_key("TENANT_0_NAME"));
        assert!(!tron_owned_key("TENANT_0_DATABASE_URL"));
        assert!(!tron_owned_key("EVM_TENANT_0_SQL"));
    }
}
