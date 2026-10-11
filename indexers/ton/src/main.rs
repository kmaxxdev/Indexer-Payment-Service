//! TON deposit indexer, multi-tenant like `services/tron-indexer`: one instance (its own
//! Dragonfly) serves several projects. Each tenant cold-loads its watched addresses from its own
//! Postgres (`TENANT_<id>_SQL`) and consumes its own stream (`ton:deposits:<name>`) from this
//! indexer's Dragonfly; same registry HTTP API (`?name=<tenant>`) and stream message shape as
//! tron-indexer, so `services/payments` consumes it unchanged. See `tenants.rs`.
//!
//! One walk, two triggers (see `detect.rs`): every account's tonapi events are walked newest-first
//! down to its lt cursor. (1) tonapi realtime account-tx webhooks (`POST /ton/tonapi/:secret`,
//! only with a secret) trigger a walk of that account; (2) the periodic backfill pre-checks
//! addresses 100 at a time (`last_transaction_lt` of the address and of its USDT jetton wallet)
//! and walks only the ones with something new: the
//! hot ones (issued / active in the recent window, or not yet subscribed at tonapi) every pass, the
//! rest of the watched set round-robin within the pass's request budget.
//!
//! Sized for a million addresses: the watched set is packed (registry.rs), new addresses are
//! subscribed in one batched flush at most every `TONAPI_SUBSCRIBE_MIN_INTERVAL_MS`, and every
//! tonapi call takes a token from one `TONAPI_RPS` bucket (limiter.rs) where webhook walks go first.
//! All of that is shared by the tenants: one webhook, one subscription set (the union of their
//! addresses), one rate limit, one backfill budget; a deposit is emitted to every owning tenant.

use std::cmp::Reverse;
use std::collections::{BinaryHeap, HashMap, HashSet};
use std::net::{IpAddr, SocketAddr};
use std::sync::atomic::{AtomicBool, AtomicI64, Ordering};
use std::sync::{Arc, Mutex};
use std::time::Duration;

use anyhow::Context;
use axum::extract::{ConnectInfo, Path, Query, State};
use axum::http::{HeaderMap, StatusCode};
use axum::response::{IntoResponse, Response};
use axum::routing::{delete, get, post};
use axum::{Json, Router};
use serde::{Deserialize, Serialize};
use serde_json::{json, Value};
use sqlx::Row;
use subtle::ConstantTimeEq;
use tokio::sync::mpsc;
use tokio::time::Instant;
use tracing_subscriber::EnvFilter;

mod auth;
mod detect;
mod limiter;
mod registry;
mod store;
mod tenants;
mod tonapi;

use detect::{Report, Walk};
use limiter::{Class, Limiter};
use registry::{pack, unpack, Addr, Claim, Gate, Group, Registry, Services};
use store::Deposit;
use tenants::{Tenant, TenantCfg};
use tonapi::{EventsPage, TonApi, BULK_ACCOUNTS};

const NETWORK: &str = "ton";
const MAX_BULK: usize = 10_000;
const HOOK_QUEUE: usize = 4096;
/// Event pages (100 events each) per account per walk.
const WALK_MAX_PAGES: usize = 10;
/// Walks an event that cannot be handled is retried before it is given up and recorded.
const MAX_EVENT_FAILURES: u32 = 12;
/// An event still in progress this long after its timestamp stops holding the cursor.
const STUCK_AFTER_MS: i64 = 3_600_000;
/// Webhook re-walk schedule (an event still in progress, a walk cut short, an error, a busy account).
const HOOK_RETRY_SECS: [u64; 6] = [3, 6, 12, 24, 48, 96];
const HOOK_RETRY_CAP: usize = 10_000;
/// How often the provider task looks at the subscription gate.
const PROVIDER_TICK: Duration = Duration::from_secs(15);
/// Webhook status / subscribed-count check (1 request).
const WEBHOOK_CHECK_EVERY: Duration = Duration::from_secs(600);
const WEBHOOK_RETRY_AFTER: Duration = Duration::from_secs(60);
/// A /watch call with at most this many addresses (the api's ping when a user opens the deposit
/// screen) marks every one of them recent; bigger ones (payments' 10k chunks) only the new ones.
const TOUCH_ALL_MAX: usize = 100;
/// The sweep may spend at most 1/this of a pass's budget resolving USDT jetton wallets (the hot
/// list resolves without a cap, within the budget).
const SWEEP_RESOLVE_SHARE: u64 = 4;
/// Unauthenticated tonapi: 1 request per 4 s (docs.tonconsole.com/tonapi).
const KEYLESS_RPS: f64 = 0.25;

/// `./.env` then the repo-root `../../.env` (opened as named — no search up the tree); neither
/// overrides the process env. A file outside `services/ton-indexer` (the repo root's) is shared with
/// the TRON indexer in the dev stack, so its TRON tenant keys (`TENANT_IDS`, `TENANT_<n>_SQL`,
/// `TENANT_<n>_STREAM`) are not taken from it — see `tenants::tron_owned_key`.
fn load_env() {
    for path in [".env", "../../.env"] {
        let file = match std::fs::File::open(path) {
            Ok(f) => f,
            Err(e) if e.kind() == std::io::ErrorKind::NotFound => continue,
            Err(e) => {
                eprintln!("⚠ {path} not readable: {e}");
                continue;
            }
        };
        let own_dir = std::fs::canonicalize(path)
            .ok()
            .and_then(|p| p.parent().and_then(|d| d.file_name()).map(|n| n == "ton-indexer"))
            .unwrap_or(false);
        for item in dotenvy::from_read_iter(file) {
            let Ok((k, v)) = item else {
                eprintln!("⚠ {path} not fully parsed — a malformed line stopped the loader");
                break;
            };
            if (!own_dir && tenants::tron_owned_key(&k)) || std::env::var_os(&k).is_some() {
                continue;
            }
            std::env::set_var(k, v);
        }
    }
}

/// First non-empty value among `keys` (prefixed key first, then the generic one).
fn env_first(keys: &[&str]) -> Option<String> {
    keys.iter().find_map(|k| std::env::var(k).ok().filter(|v| !v.is_empty()))
}

fn env_ms(keys: &[&str], default_ms: u64) -> Duration {
    Duration::from_millis(env_first(keys).and_then(|v| v.parse().ok()).unwrap_or(default_ms))
}

struct Config {
    port: u16,
    /// One token for the whole indexer (every tenant's registry calls). Project tokens are per
    /// tenant (`TenantCfg::token_sha256`).
    admin_token: Option<String>,
    /// The hub deposit copy (`HUB_DEPOSITS_STREAM`); None = off.
    hub: Option<store::HubCfg>,
    /// The tenants served (may be empty: the indexer boots and emits nothing).
    tenants: Vec<TenantCfg>,
    /// The tenant `/watch` uses without `?name=`: id 0, else the first listed.
    default_tenant_id: u32,
    dragonfly_url: String,
    reload_interval: Duration,
    backfill_interval: Duration,
    /// Hot addresses per pass (recent window first, then not-yet-subscribed).
    backfill_max: usize,
    /// Sweep addresses per pass; `None` = as many as the pass's request budget allows.
    backfill_sweep: Option<usize>,
    backfill_since_ms: i64,
    backfill_recent_ms: i64,
    /// Share of `TONAPI_RPS` × interval one backfill pass may spend.
    backfill_share: f64,
    tonapi_key: String,
    tonapi_base: String,
    tonapi_webhook_url: String,
    tonapi_webhook_secret: String,
    tonapi_rps: f64,
    subscribe_min_interval_ms: i64,
    subscribe_batch: usize,
}

impl Config {
    fn from_env() -> anyhow::Result<Self> {
        let num = |keys: &[&str], default: usize| env_first(keys).and_then(|v| v.parse().ok()).unwrap_or(default);
        let float = |keys: &[&str], default: f64| env_first(keys).and_then(|v| v.parse::<f64>().ok()).filter(|x| x.is_finite() && *x > 0.0).unwrap_or(default);
        let tonapi_key = env_first(&["TONAPI_KEY"]).unwrap_or_default();
        let mut tonapi_rps = float(&["TONAPI_RPS"], 1.0);
        if tonapi_key.is_empty() {
            tonapi_rps = tonapi_rps.min(KEYLESS_RPS);
        }
        let sweep = env_first(&["TON_INDEXER_BACKFILL_SWEEP_ADDRESSES", "INDEXER_BACKFILL_SWEEP_ADDRESSES"]);
        let (tenants, default_tenant_id) = tenants::parse_tenants(&|k| std::env::var(k).ok())?;
        let hub = store::parse_hub(&|k| std::env::var(k).ok())?;
        if let Some(h) = &hub {
            for t in &tenants {
                anyhow::ensure!(t.stream != h.stream, "HUB_DEPOSITS_STREAM `{}` is tenant `{}`'s stream (it must be its own)", h.stream, t.name);
            }
        }
        Ok(Self {
            port: env_first(&["TON_INDEXER_PORT"]).and_then(|v| v.parse().ok()).unwrap_or(21042),
            admin_token: env_first(&["TON_INDEXER_ADMIN_TOKEN", "INDEXER_ADMIN_TOKEN"]),
            hub,
            tenants,
            default_tenant_id,
            dragonfly_url: env_first(&["DRAGONFLY_URL"]).unwrap_or_else(|| "redis://127.0.0.1:21011".into()),
            reload_interval: env_ms(&["TON_INDEXER_RELOAD_INTERVAL_MS", "INDEXER_RELOAD_INTERVAL_MS"], 3_600_000),
            backfill_interval: env_ms(&["TON_INDEXER_BACKFILL_INTERVAL_MS", "INDEXER_BACKFILL_INTERVAL_MS"], 300_000),
            backfill_max: num(&["TON_INDEXER_BACKFILL_MAX_ADDRESSES", "INDEXER_BACKFILL_MAX_ADDRESSES"], 5_000),
            backfill_sweep: match sweep.as_deref() {
                None | Some("auto") => None,
                Some(v) => Some(v.parse().context("INDEXER_BACKFILL_SWEEP_ADDRESSES: a number or `auto`")?),
            },
            backfill_since_ms: env_first(&["TON_INDEXER_BACKFILL_SINCE_MS", "INDEXER_BACKFILL_SINCE_MS"]).and_then(|v| v.parse().ok()).unwrap_or(0),
            backfill_recent_ms: (float(&["TON_INDEXER_BACKFILL_RECENT_HOURS", "INDEXER_BACKFILL_RECENT_HOURS"], 24.0) * 3_600_000.0) as i64,
            backfill_share: float(&["TON_INDEXER_BACKFILL_RPS_SHARE", "INDEXER_BACKFILL_RPS_SHARE"], 0.5).min(1.0),
            tonapi_key,
            tonapi_base: env_first(&["TONAPI_BASE"]).unwrap_or_else(|| "https://tonapi.io".into()),
            tonapi_webhook_url: env_first(&["TONAPI_WEBHOOK_URL"]).unwrap_or_default(),
            tonapi_webhook_secret: env_first(&["TONAPI_WEBHOOK_SECRET"]).unwrap_or_default(),
            tonapi_rps,
            subscribe_min_interval_ms: env_first(&["TONAPI_SUBSCRIBE_MIN_INTERVAL_MS"]).and_then(|v| v.parse().ok()).unwrap_or(300_000),
            subscribe_batch: num(&["TONAPI_SUBSCRIBE_BATCH"], 1_000).max(1),
        })
    }

    /// Requests one backfill pass may spend: `TONAPI_RPS` × interval × share (at least 1).
    fn backfill_budget(&self) -> u64 {
        ((self.tonapi_rps * self.backfill_interval.as_secs_f64() * self.backfill_share).floor() as u64).max(1)
    }
}

/// Accounts being walked right now (webhook worker and backfill never walk one concurrently).
#[derive(Default)]
struct Walking(Mutex<HashSet<String>>);

struct WalkGuard<'a> {
    set: &'a Walking,
    account: String,
}

impl Walking {
    fn try_begin(&self, account: &str) -> Option<WalkGuard<'_>> {
        self.0.lock().unwrap().insert(account.to_string()).then(|| WalkGuard { set: self, account: account.to_string() })
    }
}

impl Drop for WalkGuard<'_> {
    fn drop(&mut self) {
        self.set.0.lock().unwrap().remove(&self.account);
    }
}

#[derive(Clone, Debug, Serialize)]
struct Flush {
    at: i64,
    pending: usize,
    pushed: usize,
    requests: usize,
    duration_ms: i64,
    complete: bool,
}

/// What the provider task knows (read by /status).
struct Provider {
    webhook: Option<tonapi::Webhook>,
    gate: Gate,
    /// Accounts per subscribe request (halved when tonapi refuses a batch as too big).
    batch: usize,
    last_flush: Option<Flush>,
    last_check_at: i64,
    last_error: Option<String>,
}

#[derive(Clone, Debug, Default, Serialize)]
struct PassStats {
    started_at: i64,
    duration_ms: i64,
    budget: u64,
    requests: u64,
    budget_exhausted: bool,
    hot: usize,
    hot_unsubscribed: usize,
    swept: usize,
    checked: usize,
    precheck_failed: usize,
    walked: usize,
    /// USDT jetton wallets resolved this pass (one get-method request each, then cached).
    jw_resolved: usize,
    /// Addresses pre-checked without their jetton wallet (not resolved yet: cap, budget, no answer).
    jw_unresolved: usize,
    handled: usize,
    emitted: usize,
    partial: usize,
    failed: usize,
    busy: usize,
    skipped: usize,
}

#[derive(Default)]
struct SweepRound {
    /// When the round under way began (0 = unknown, e.g. after a restart).
    started_at: i64,
    rounds: u64,
    last_round_ms: Option<i64>,
}

struct App {
    cfg: Config,
    redis: redis::aio::ConnectionManager,
    /// Tenant k owns bit k of the registry's owner mask.
    tenants: Vec<Tenant>,
    /// Index into `tenants` for `/watch` without `?name=`.
    default_tenant_idx: usize,
    /// `tenants[i]`'s project token hash (`TENANT_<id>_TOKEN_SHA256`), same order.
    token_hashes: Vec<Option<auth::TokenHash>>,
    /// Every tenant's deposit addresses (the union is what tonapi watches).
    registry: Registry,
    /// Every tenant's service wallets (recorded and counted, not watched).
    services: Services,
    tonapi: TonApi,
    walk_limits: detect::Limits,
    walking: Walking,
    /// owner → canonical USDT jetton wallet (also cached in Dragonfly).
    usdt_wallets: Mutex<HashMap<String, String>>,
    hook_tx: mpsc::Sender<String>,
    provider: Mutex<Provider>,
    /// `POST /provider/resync`: rebuild the subscribed SET from tonapi's list on the next tick.
    resync: AtomicBool,
    last_event_at: AtomicI64,
    last_pass: Mutex<Option<PassStats>>,
    /// Round-robin position of the not-yet-subscribed scan.
    unsub_pos: Mutex<Option<Addr>>,
    sweep: Mutex<SweepRound>,
}

#[tokio::main]
async fn main() -> anyhow::Result<()> {
    load_env();
    tracing_subscriber::fmt()
        .with_env_filter(EnvFilter::try_from_default_env().unwrap_or_else(|_| EnvFilter::new("info")))
        .init();
    let cfg = Config::from_env()?;
    tracing::info!(port = cfg.port, tenants = cfg.tenants.len(), "ton-indexer starting");

    // Verify the hard-coded USDT master decodes as expected and log both forms.
    let decoded = tonapi::normalize(tonapi::USDT_MASTER_FRIENDLY).context("USDT master friendly form undecodable")?;
    anyhow::ensure!(decoded == tonapi::USDT_MASTER_RAW, "USDT master mismatch: decoded {decoded}, expected {}", tonapi::USDT_MASTER_RAW);
    tracing::info!(
        bounceable = tonapi::USDT_MASTER_FRIENDLY,
        non_bounceable = %tonapi::to_friendly(&decoded, false).unwrap_or_default(),
        raw = %decoded,
        "USDT jetton master (the only jetton credited, and only through the owner's canonical jetton wallet)"
    );

    let redis = redis::Client::open(cfg.dragonfly_url.clone())?
        .get_connection_manager()
        .await
        .context("connect dragonfly")?;
    // One LAZY pool per tenant to its read-only Postgres: a project DB that is down never blocks
    // boot (that tenant loads nothing now and is filled by the next reload or /watch).
    let mut tenant_list = Vec::with_capacity(cfg.tenants.len());
    for (idx, tc) in cfg.tenants.iter().enumerate() {
        let pg = sqlx::postgres::PgPoolOptions::new()
            .max_connections(3)
            .connect_lazy(&tc.database_url)
            .with_context(|| format!("tenant `{}` database url", tc.name))?;
        tracing::info!(tenant = %tc.name, id = tc.id, stream = %tc.stream, "tenant");
        tenant_list.push(Tenant {
            id: tc.id,
            idx,
            name: tc.name.clone(),
            sql: tc.sql.clone(),
            service_sql: tc.service_sql.clone(),
            stream: tc.stream.clone(),
            pg,
            loaded: AtomicBool::new(false),
        });
    }
    if tenant_list.is_empty() {
        tracing::warn!("no tenants configured — the indexer serves /health and emits nothing. Set TENANT_IDS + TENANT_<N>_NAME/DATABASE_URL (or DATABASE_URL for the single-tenant setup) and restart");
    }
    let default_tenant_idx = tenant_list.iter().position(|t| t.id == cfg.default_tenant_id).unwrap_or(0);
    if cfg.admin_token.is_none() {
        tracing::warn!("INDEXER_ADMIN_TOKEN is not set — the registry API (/watch, /reload, /provider/resync) only accepts loopback callers");
    }
    let http = reqwest::Client::builder().timeout(Duration::from_secs(30)).build()?;
    let limiter = Arc::new(Limiter::new(cfg.tonapi_rps));
    let tonapi = TonApi {
        http,
        key: cfg.tonapi_key.clone(),
        base: cfg.tonapi_base.clone(),
        webhook_url: cfg.tonapi_webhook_url.clone(),
        webhook_secret: cfg.tonapi_webhook_secret.clone(),
        limiter,
    };
    if cfg.tonapi_webhook_secret.is_empty() {
        tracing::warn!("TONAPI_WEBHOOK_SECRET is empty — the /ton/tonapi receiver and provider sync are DISABLED (backfill only)");
    } else if !tonapi.enabled() {
        tracing::warn!("TONAPI_KEY / TONAPI_WEBHOOK_URL not set — provider sync DISABLED (registry API + receiver still work)");
    }
    if cfg.tonapi_key.is_empty() {
        tracing::warn!("TONAPI_KEY is empty — tonapi is called unauthenticated against {} ({} request/s)", cfg.tonapi_base, cfg.tonapi_rps);
    }
    tracing::info!(
        rps = cfg.tonapi_rps,
        backfill_budget = cfg.backfill_budget(),
        subscribe_min_interval_ms = cfg.subscribe_min_interval_ms,
        subscribe_batch = cfg.subscribe_batch,
        recent_hours = cfg.backfill_recent_ms as f64 / 3_600_000.0,
        "tonapi budget"
    );
    if cfg.backfill_since_ms > 0 {
        tracing::warn!(since_ms = cfg.backfill_since_ms, "walks ignore events older than INDEXER_BACKFILL_SINCE_MS");
    }

    let (hook_tx, hook_rx) = mpsc::channel::<String>(HOOK_QUEUE);
    let last = store::get_last_event_at(&redis, NETWORK).await.unwrap_or(0);
    let last_push = store::get_last_subscribe_at(&redis, NETWORK).await.unwrap_or_else(|e| {
        tracing::warn!("last subscription time unavailable ({e}) — the first flush may come early");
        None
    });
    let port = cfg.port;
    let walk_limits = detect::Limits {
        page: tonapi::EVENTS_PAGE,
        max_pages: WALK_MAX_PAGES,
        max_failures: MAX_EVENT_FAILURES,
        since_ms: cfg.backfill_since_ms,
        stuck_after_ms: STUCK_AFTER_MS,
    };
    let provider = Provider {
        webhook: None,
        gate: Gate { min_interval_ms: cfg.subscribe_min_interval_ms, last_push_ms: last_push },
        batch: cfg.subscribe_batch,
        last_flush: None,
        last_check_at: 0,
        last_error: None,
    };
    let token_hashes = cfg.tenants.iter().map(|t| t.token_sha256).collect();
    let app = Arc::new(App {
        cfg,
        redis,
        tenants: tenant_list,
        default_tenant_idx,
        token_hashes,
        registry: Registry::default(),
        services: Services::default(),
        tonapi,
        walk_limits,
        walking: Walking::default(),
        usdt_wallets: Mutex::new(HashMap::new()),
        hook_tx,
        provider: Mutex::new(provider),
        resync: AtomicBool::new(false),
        last_event_at: AtomicI64::new(last),
        last_pass: Mutex::new(None),
        unsub_pos: Mutex::new(None),
        sweep: Mutex::new(SweepRound::default()),
    });

    // Tenants load concurrently: a project DB that is down (a 30 s connect timeout) delays the boot
    // once, not once per tenant.
    let mut loads = tokio::task::JoinSet::new();
    for idx in 0..app.tenants.len() {
        let app = app.clone();
        loads.spawn(async move {
            let t = &app.tenants[idx];
            match load_tenant(&app, idx).await {
                Ok(st) => tracing::info!(tenant = %t.name, rows = st.rows, invalid = st.invalid, owned = app.registry.count(idx), "tenant cold-loaded"),
                Err(e) => tracing::error!(tenant = %t.name, "cold-load FAILED ({e:#}) — its addresses are not watched yet; /watch and the periodic reload will fill them"),
            }
            sync_services(&app, idx).await;
        });
    }
    while loads.join_next().await.is_some() {}
    tracing::info!(watched = app.registry.len(), not_subscribed = app.registry.pending_len(), tenants = app.tenants.len(), collisions = app.registry.collisions(), "cold-load complete");

    tokio::spawn(hook_worker(app.clone(), hook_rx));
    tokio::spawn(provider_loop(app.clone()));
    tokio::spawn(reload_loop(app.clone()));
    tokio::spawn(backfill_loop(app.clone()));

    let router = Router::new()
        .route("/health", get(health))
        .route("/status", get(status))
        .route("/watch", post(watch))
        .route("/watch/bulk", post(watch_bulk))
        .route("/watch/count", get(watch_count))
        .route("/watch/:address", delete(unwatch))
        .route("/reload", post(reload))
        .route("/provider/resync", post(provider_resync))
        .route("/ton/tonapi/:secret", post(hook_tonapi))
        .with_state(app);
    let addr = format!("0.0.0.0:{port}");
    let listener = tokio::net::TcpListener::bind(&addr).await?;
    tracing::info!("ton-indexer listening on http://{addr}");
    // Peer addresses are needed by the registry guard (loopback-only when no token is set).
    axum::serve(listener, router.into_make_service_with_connect_info::<SocketAddr>()).await?;
    Ok(())
}

// ── detection adapters (Dragonfly + tonapi behind the detect.rs traits) ────────────────

impl detect::Sink for App {
    fn watched(&self, owner: &str) -> bool {
        self.registry.contains_raw(owner)
    }
    async fn seen(&self, d: &Deposit) -> anyhow::Result<bool> {
        store::is_seen(&self.redis, NETWORK, &d.txid, d.log_index).await
    }
    /// XADD to the stream of every tenant that owns the recipient (one, unless two tenants' SQL
    /// overlap). A failure leaves the deposit unmarked: it is published again, to every owner.
    async fn emit(&self, d: &Deposit, source: &str) -> anyhow::Result<()> {
        let mask = self.registry.owners_raw(&d.to);
        let ids = tenants::emit_to_owners(self.tenants.len(), mask, |k| {
            let t = &self.tenants[k];
            store::emit(&self.redis, &t.stream, &t.name, NETWORK, d, self.cfg.hub.as_ref())
        })
        .await?;
        for (k, id) in ids {
            let t = &self.tenants[k];
            tracing::info!(tenant = %t.name, stream = %t.stream, stream_id = %id, asset = %d.asset, to = %d.to, amount_raw = %d.amount_raw, txid = %d.txid, log_index = d.log_index, source, "deposit emitted");
        }
        let now = store::now_ms();
        self.last_event_at.store(now, Ordering::Relaxed);
        let _ = store::set_last_event_at(&self.redis, NETWORK, now).await;
        let _ = store::touch_recent(&self.redis, NETWORK, &d.to).await;
        Ok(())
    }
    async fn mark_seen(&self, d: &Deposit) -> anyhow::Result<()> {
        store::mark_seen(&self.redis, NETWORK, &d.txid, d.log_index).await
    }
}

impl detect::Chain for App {
    async fn events(&self, account: &str, before_lt: Option<u64>, limit: u32) -> anyhow::Result<EventsPage> {
        self.tonapi.events(account, before_lt, limit).await
    }
    /// Memory → Dragonfly → the master's `get_wallet_address` (then cached in both).
    async fn usdt_wallet(&self, owner: &str) -> anyhow::Result<Option<String>> {
        if let Some(w) = self.usdt_wallets.lock().unwrap().get(owner) {
            return Ok(Some(w.clone()));
        }
        let cached = store::get_usdt_wallet(&self.redis, NETWORK, owner).await?.and_then(|w| tonapi::normalize(&w));
        let wallet = match cached {
            Some(w) => w,
            None => {
                let Some(w) = self.tonapi.usdt_wallet_of(owner).await? else { return Ok(None) };
                tracing::info!(owner, usdt_jetton_wallet = %w, "canonical USDT jetton wallet resolved");
                if let Err(e) = store::set_usdt_wallet(&self.redis, NETWORK, owner, &w).await {
                    tracing::warn!(owner, "jetton wallet not cached in dragonfly: {e:#}");
                }
                w
            }
        };
        self.usdt_wallets.lock().unwrap().insert(owner.to_string(), wallet.clone());
        Ok(Some(wallet))
    }
}

impl detect::State for App {
    async fn cursor(&self, account: &str) -> anyhow::Result<Option<u64>> {
        store::get_cursor(&self.redis, NETWORK, account).await
    }
    async fn set_cursor(&self, account: &str, lt: u64) -> anyhow::Result<()> {
        store::set_cursor(&self.redis, NETWORK, account, lt).await
    }
    async fn walk(&self, account: &str) -> anyhow::Result<Option<Walk>> {
        store::get_walk(&self.redis, NETWORK, account).await
    }
    async fn set_walk(&self, account: &str, w: &Walk) -> anyhow::Result<()> {
        store::set_walk(&self.redis, NETWORK, account, w).await
    }
    async fn clear_walk(&self, account: &str) -> anyhow::Result<()> {
        store::clear_walk(&self.redis, NETWORK, account).await
    }
    async fn bump_failure(&self, event_id: &str) -> anyhow::Result<u32> {
        store::bump_failure(&self.redis, NETWORK, event_id).await
    }
    async fn record_skipped(&self, account: &str, event_id: &str, reason: &str) -> anyhow::Result<()> {
        store::record_skipped(&self.redis, NETWORK, account, event_id, reason).await
    }
}

/// Walk one account unless another task is walking it. `None` = busy.
async fn walk(app: &Arc<App>, account: &str, source: &str) -> Option<anyhow::Result<Report>> {
    let _guard = app.walking.try_begin(account)?;
    Some(detect::walk_account(&**app, account, &app.walk_limits, store::now_ms(), source).await)
}

// ── registry loading ───────────────────────────────────────────────────────────────────

/// Stream tenant `idx`'s SQL (UQ…/EQ…/raw strings) and merge the normalized addresses into the
/// shared registry under its owner bit, without holding the whole result in memory. Then restore
/// the subscription flag of addresses new to the registry, and — unless this is the tenant's first
/// load — mark the ones it newly owns recent (hot). `Err` = the query could not run (the set is
/// left as it was).
async fn load_tenant(app: &Arc<App>, idx: usize) -> anyhow::Result<tenants::LoadStats> {
    let t = &app.tenants[idx];
    let mut st = tenants::LoadStats::default();
    {
        let mut rows = sqlx::query(&t.sql).fetch(&t.pg);
        while let Some(row) = std::future::poll_fn(|cx| rows.as_mut().poll_next(cx)).await {
            let row = row.with_context(|| format!("tenant `{}` SQL", t.name))?;
            let addr = row.try_get::<String, _>(0).ok();
            tenants::merge_row(&app.registry, idx, addr.as_deref(), &mut st);
        }
    }
    let first_load = !t.loaded.swap(true, Ordering::Relaxed);
    restore_flags(app, &st.fresh).await;
    let added = !st.fresh.is_empty() || !st.shared.is_empty();
    if !first_load && added {
        let raws: Vec<String> = st.fresh.iter().chain(&st.shared).map(unpack).collect();
        if let Err(e) = store::touch_recent_many(&app.redis, NETWORK, &raws).await {
            tracing::warn!(tenant = %t.name, "new addresses not marked recent: {e:#}");
        }
    }
    if st.invalid > 0 {
        tracing::warn!(tenant = %t.name, invalid = st.invalid, "tenant SQL: skipped undecodable addresses");
    }
    Ok(st)
}

/// What one run of a tenant's service SQL merged.
#[derive(Debug, Default)]
struct ServiceLoad {
    rows: tenants::ServiceRows,
    /// Newly recorded per group (treasury, hotwallet, gaswallet).
    added: [u64; 3],
}

/// Run tenant `idx`'s service SQL (`TENANT_<id>_SERVICE_SQL`: rows `(type, address)`) and merge
/// the rows into its service groups through the `/watch` code path ([`apply_watch`], no deposits):
/// merge-only (a wallet gone from the table stays until `DELETE /watch/:address` or a restart), so
/// the groups survive a restart without waiting for payments' next push. `None` = no service SQL.
/// It never touches the deposit set or the tenant's `loaded` flag.
async fn load_services(app: &Arc<App>, idx: usize) -> Option<anyhow::Result<ServiceLoad>> {
    let t = &app.tenants[idx];
    let sql = t.service_sql.as_deref()?;
    let mut st = tenants::ServiceRows::default();
    {
        let mut rows = sqlx::query(sql).fetch(&t.pg);
        while let Some(row) = std::future::poll_fn(|cx| rows.as_mut().poll_next(cx)).await {
            let row = match row.with_context(|| format!("tenant `{}` service SQL", t.name)) {
                Ok(r) => r,
                Err(e) => return Some(Err(e)),
            };
            let kind = row.try_get::<String, _>(0).ok();
            let addr = row.try_get::<String, _>(1).ok();
            tenants::sort_service_row(kind.as_deref(), addr.as_deref(), &mut st);
        }
    }
    let groups = std::mem::take(&mut st.groups);
    let a = apply_watch(app, idx, Vec::new(), groups).await;
    Some(Ok(ServiceLoad { rows: st, added: [a.added[1], a.added[2], a.added[3]] }))
}

/// [`load_services`] and its one log line (a failure is a warning: the deposit load and the
/// groups already recorded are kept). Returns what `/reload` reports for it (`None` = no service SQL).
async fn sync_services(app: &Arc<App>, idx: usize) -> Option<Value> {
    let t = &app.tenants[idx];
    match load_services(app, idx).await? {
        Ok(l) => {
            let skipped = l.rows.bad_type + l.rows.invalid;
            let (treasury, hotwallet, gaswallet) = (l.added[0], l.added[1], l.added[2]);
            if skipped > 0 {
                tracing::warn!(
                    tenant = %t.name, rows = l.rows.rows, treasury, hotwallet, gaswallet, other_type = l.rows.bad_type, invalid = l.rows.invalid,
                    "service SQL: merged the service wallets, skipped rows of another type or with an undecodable address"
                );
            } else {
                tracing::info!(tenant = %t.name, rows = l.rows.rows, treasury, hotwallet, gaswallet, "service SQL: merged the service wallets");
            }
            Some(json!({"rows": l.rows.rows, "added": {"treasury": treasury, "hotwallet": hotwallet, "gaswallet": gaswallet}, "other_type": l.rows.bad_type, "invalid": l.rows.invalid}))
        }
        Err(e) => {
            tracing::warn!(tenant = %t.name, "service SQL failed ({e:#}) — keeping the service wallets already recorded");
            Some(json!({"error": format!("service SQL failed: {e:#}")}))
        }
    }
}

/// Newly watched addresses tonapi already watches (the SET survived a restart, or the address
/// was unwatched and watched again) are not pushed again.
async fn restore_flags(app: &Arc<App>, fresh: &[Addr]) {
    for chunk in fresh.chunks(10_000) {
        let raws: Vec<String> = chunk.iter().map(unpack).collect();
        match store::subscribed_mask(&app.redis, NETWORK, &raws).await {
            Ok(mask) => {
                let known: Vec<Addr> = chunk.iter().zip(mask).filter(|(_, m)| *m).map(|(a, _)| *a).collect();
                app.registry.mark_subscribed(&known);
            }
            Err(e) => {
                tracing::warn!("subscribed SET unavailable ({e:#}) — these addresses will be pushed to tonapi again (harmless)");
                return;
            }
        }
    }
}

async fn reload_loop(app: Arc<App>) {
    if app.cfg.reload_interval.is_zero() || app.tenants.is_empty() {
        return;
    }
    let mut tick = tokio::time::interval(app.cfg.reload_interval);
    tick.tick().await;
    loop {
        tick.tick().await;
        for idx in 0..app.tenants.len() {
            let t = &app.tenants[idx];
            match load_tenant(&app, idx).await {
                Ok(st) => tracing::info!(
                    tenant = %t.name, rows = st.rows, invalid = st.invalid, new = st.fresh.len() + st.shared.len(),
                    owned = app.registry.count(idx), watched = app.registry.len(), "watched-set reload"
                ),
                Err(e) => tracing::warn!(tenant = %t.name, "reload failed ({e:#}) — keeping the current set"),
            }
            sync_services(&app, idx).await;
        }
    }
}

// ── provider sync (tonapi account-tx subscriptions) ───────────────────────────────────

fn provider_error(app: &App, e: &anyhow::Error) {
    app.provider.lock().unwrap().last_error = Some(format!("{} {e:#}", store::now_ms()));
}

/// Wake every 15 s: check the webhook every 10 min (status, count, a replaced webhook), and
/// flush the pending addresses when the gate allows (at most once per min interval).
async fn provider_loop(app: Arc<App>) {
    if !app.tonapi.enabled() {
        return;
    }
    let mut next_check = Instant::now();
    loop {
        if Instant::now() >= next_check || app.resync.load(Ordering::Relaxed) {
            next_check = match provider_check(&app).await {
                Ok(()) => Instant::now() + WEBHOOK_CHECK_EVERY,
                Err(e) => {
                    tracing::warn!("tonapi webhook check failed: {e:#}");
                    provider_error(&app, &e);
                    Instant::now() + WEBHOOK_RETRY_AFTER
                }
            };
        }
        let (id, due) = {
            let p = app.provider.lock().unwrap();
            (p.webhook.as_ref().map(|w| w.id.clone()), p.gate.due(store::now_ms(), app.registry.pending_len()))
        };
        if let (Some(id), true) = (id, due) {
            flush(&app, &id).await;
        }
        tokio::time::sleep(PROVIDER_TICK).await;
    }
}

/// What to do with the persisted subscribed SET after finding the webhook.
#[derive(Debug, PartialEq)]
enum SetVerdict {
    Keep,
    /// The SET belongs to another (deleted) webhook.
    Void,
    /// tonapi watches fewer accounts than the SET claims: re-read tonapi's list.
    Rebuild,
}

fn judge_set(stored_id: Option<&str>, webhook_id: &str, created: bool, provider_count: Option<u64>, ours: u64, resync: bool) -> SetVerdict {
    if created || stored_id.is_some_and(|s| s != webhook_id) {
        return SetVerdict::Void;
    }
    if resync || provider_count.is_some_and(|p| p < ours) {
        return SetVerdict::Rebuild;
    }
    SetVerdict::Keep
}

async fn provider_check(app: &Arc<App>) -> anyhow::Result<()> {
    let (w, created) = app.tonapi.ensure_webhook().await?;
    let stored = store::get_webhook_id(&app.redis, NETWORK).await?;
    let ours = store::subscribed_count(&app.redis, NETWORK).await?;
    let resync = app.resync.swap(false, Ordering::Relaxed);
    match judge_set(stored.as_deref(), &w.id, created, w.subscribed_accounts, ours, resync) {
        SetVerdict::Keep => {}
        SetVerdict::Void => {
            tracing::warn!(webhook_id = %w.id, previous = ?stored, created, set = ours, "tonapi webhook is new — every watched address is subscribed again");
            store::clear_subscribed(&app.redis, NETWORK).await?;
            app.registry.clear_subscribed();
        }
        SetVerdict::Rebuild => {
            tracing::warn!(webhook_id = %w.id, provider = ?w.subscribed_accounts, set = ours, resync, "rebuilding the subscribed SET from tonapi's list");
            rebuild_from_provider(app, &w.id).await?;
        }
    }
    if stored.as_deref() != Some(w.id.as_str()) {
        store::set_webhook_id(&app.redis, NETWORK, &w.id).await?;
    }
    if w.status != "online" {
        // offline: tonapi stopped delivering after failures; suspended: the tonconsole balance ran out
        match app.tonapi.back_online(&w.id).await {
            Ok(()) => tracing::warn!(webhook_id = %w.id, status = %w.status, "tonapi webhook was not online — told tonapi we are back"),
            Err(e) => tracing::error!(webhook_id = %w.id, status = %w.status, "tonapi webhook is not online and back-online failed: {e:#} (suspended = top up the tonconsole balance)"),
        }
    }
    tracing::debug!(webhook_id = %w.id, status = %w.status, provider = ?w.subscribed_accounts, set = ours, "tonapi webhook checked");
    let mut p = app.provider.lock().unwrap();
    p.webhook = Some(w);
    p.last_check_at = store::now_ms();
    Ok(())
}

/// Page through tonapi's subscription list (1000 a request) into a fresh SET and re-flag the
/// registry from it; the old SET stays until the new one is complete.
async fn rebuild_from_provider(app: &Arc<App>, id: &str) -> anyhow::Result<()> {
    store::rebuild_start(&app.redis, NETWORK).await?;
    let mut listed: Vec<Addr> = Vec::new();
    let mut offset = 0;
    loop {
        let page = app.tonapi.subscriptions(id, offset).await?;
        if page.is_empty() {
            break;
        }
        store::rebuild_add(&app.redis, NETWORK, &page).await?;
        offset += page.len();
        listed.extend(page.iter().filter_map(|r| pack(r)));
        if page.len() < tonapi::SUBSCRIPTIONS_PAGE {
            break;
        }
    }
    store::rebuild_commit(&app.redis, NETWORK, !listed.is_empty()).await?;
    app.registry.clear_subscribed();
    let flagged = app.registry.mark_subscribed(&listed);
    tracing::info!(listed = listed.len(), watched_and_subscribed = flagged, pending = app.registry.pending_len(), "subscribed SET rebuilt from tonapi");
    Ok(())
}

/// Push every pending address in batches of `TONAPI_SUBSCRIBE_BATCH`, recording each confirmed
/// batch (SET + registry flag) as it goes. A batch tonapi refuses as too big is halved; a single
/// address it refuses is skipped (the backfill keeps it hot); any other refusal ends the flush.
async fn flush(app: &Arc<App>, id: &str) {
    let now = store::now_ms();
    let t0 = Instant::now();
    let batch0 = {
        let mut p = app.provider.lock().unwrap();
        p.gate.last_push_ms = Some(now);
        p.batch
    };
    if let Err(e) = store::set_last_subscribe_at(&app.redis, NETWORK, now).await {
        tracing::warn!("last subscription time not saved: {e:#}");
    }
    let pending = app.registry.pending();
    let mut batch = batch0;
    let (mut i, mut pushed, mut requests) = (0, 0, 0);
    let mut complete = true;
    while i < pending.len() {
        let chunk = &pending[i..(i + batch).min(pending.len())];
        let raws: Vec<String> = chunk.iter().map(unpack).collect();
        requests += 1;
        match app.tonapi.subscribe(id, &raws).await {
            Ok(Ok(())) => {
                if let Err(e) = store::add_subscribed(&app.redis, NETWORK, &raws).await {
                    tracing::warn!("subscribed batch not recorded in dragonfly ({e:#}) — it is pushed again after a restart");
                }
                app.registry.mark_subscribed(chunk);
                pushed += chunk.len();
                i += chunk.len();
            }
            Ok(Err(r)) if matches!(r.status, 400 | 413) && chunk.len() > 1 => {
                batch = (chunk.len() / 2).max(1);
                tracing::warn!(status = r.status, refused = chunk.len(), next = batch, "tonapi refused a subscription batch: {} — halving", r.body);
                app.provider.lock().unwrap().batch = batch;
            }
            Ok(Err(r)) if r.status == 400 => {
                tracing::error!(address = %raws[0], "tonapi refuses to subscribe this address: {} — skipped (the backfill keeps it hot)", r.body);
                i += 1;
            }
            Ok(Err(r)) => {
                let e = anyhow::anyhow!("tonapi refused the subscription ({}): {}", r.status, r.body);
                tracing::error!("{e:#} — flush stopped (402/403: plan or balance?)");
                provider_error(app, &e);
                complete = false;
                break;
            }
            Err(e) => {
                tracing::warn!("tonapi subscription flush stopped: {e:#}");
                provider_error(app, &e);
                complete = false;
                break;
            }
        }
    }
    let f = Flush { at: now, pending: pending.len(), pushed, requests, duration_ms: t0.elapsed().as_millis() as i64, complete };
    tracing::info!(pending = f.pending, pushed, requests, complete, left = app.registry.pending_len(), "tonapi subscription flush");
    app.provider.lock().unwrap().last_flush = Some(f);
}

// ── webhook worker: notification → walk that account ──────────────────────────────────

type RetryHeap = BinaryHeap<Reverse<(Instant, usize, String)>>;

async fn hook_worker(app: Arc<App>, mut rx: mpsc::Receiver<String>) {
    let mut retry: RetryHeap = BinaryHeap::new();
    let mut pending: HashSet<String> = HashSet::new();
    loop {
        let due = retry.peek().map(|Reverse((t, _, _))| *t);
        tokio::select! {
            m = rx.recv() => match m {
                Some(account) => hook_walk(&app, account, 0, &mut retry, &mut pending).await,
                None => return,
            },
            _ = async {
                match due {
                    Some(t) => tokio::time::sleep_until(t).await,
                    None => std::future::pending().await,
                }
            } => {
                while retry.peek().is_some_and(|Reverse((t, _, _))| *t <= Instant::now()) {
                    let Reverse((_, attempt, account)) = retry.pop().unwrap();
                    pending.remove(&account);
                    hook_walk(&app, account, attempt, &mut retry, &mut pending).await;
                }
            }
        }
    }
}

async fn hook_walk(app: &Arc<App>, account: String, attempt: usize, retry: &mut RetryHeap, pending: &mut HashSet<String>) {
    if !app.registry.contains_raw(&account) {
        return;
    }
    let again = match walk(app, &account, "webhook").await {
        None => Some("busy".to_string()),
        Some(Ok(r)) if r.complete && !r.held => {
            tracing::debug!(account = %account, emitted = r.emitted, handled = r.handled, "webhook walk");
            None
        }
        Some(Ok(r)) => Some(if r.held { "an event is still in progress".into() } else { "walk continues".into() }),
        Some(Err(e)) => Some(format!("{e:#}")),
    };
    let Some(why) = again else { return };
    if pending.contains(&account) {
        return;
    }
    match HOOK_RETRY_SECS.get(attempt) {
        Some(secs) if retry.len() < HOOK_RETRY_CAP => {
            tracing::debug!(account = %account, attempt, "webhook walk again in {secs}s ({why})");
            pending.insert(account.clone());
            retry.push(Reverse((Instant::now() + Duration::from_secs(*secs), attempt + 1, account)));
        }
        _ => tracing::info!(account = %account, "webhook walk incomplete after {} tries ({why}) — left to the backfill", attempt + 1),
    }
}

// ── backfill ───────────────────────────────────────────────────────────────────────────

/// Every pass (counted as `Backfill`, so webhook walks go first): the hot list, then the sweep,
/// both pre-checked 100 at a time, until the pass's request budget is spent.
async fn backfill_loop(app: Arc<App>) {
    if app.cfg.backfill_interval.is_zero() {
        return;
    }
    let mut tick = tokio::time::interval(app.cfg.backfill_interval);
    tick.set_missed_tick_behavior(tokio::time::MissedTickBehavior::Delay);
    loop {
        tick.tick().await;
        let st = limiter::scoped(Class::Backfill, backfill_pass(&app)).await;
        tracing::info!(
            hot = st.hot,
            hot_unsubscribed = st.hot_unsubscribed,
            swept = st.swept,
            checked = st.checked,
            walked = st.walked,
            jw_resolved = st.jw_resolved,
            jw_unresolved = st.jw_unresolved,
            requests = st.requests,
            budget = st.budget,
            watched = app.registry.len(),
            handled = st.handled,
            emitted = st.emitted,
            partial = st.partial,
            failed = st.failed,
            busy = st.busy,
            skipped = st.skipped,
            "backfill pass"
        );
        *app.last_pass.lock().unwrap() = Some(st);
    }
}

async fn backfill_pass(app: &Arc<App>) -> PassStats {
    let now = store::now_ms();
    let t0 = Instant::now();
    let start = app.tonapi.limiter.taken(Class::Backfill);
    let mut st = PassStats { started_at: now, budget: app.cfg.backfill_budget(), ..PassStats::default() };
    let max = app.cfg.backfill_max;

    let recent = store::recent_addresses(&app.redis, NETWORK, now - app.cfg.backfill_recent_ms, max).await.unwrap_or_else(|e| {
        tracing::warn!("backfill: recent set unavailable: {e}");
        Vec::new()
    });
    let unsubscribed = if app.tonapi.enabled() {
        let pos = *app.unsub_pos.lock().unwrap();
        let v = app.registry.pending_after(pos.as_ref(), max.saturating_sub(recent.len()), &HashSet::new());
        if let Some(last) = v.last() {
            *app.unsub_pos.lock().unwrap() = Some(*last);
        }
        v
    } else {
        Vec::new() // no subscriptions at all: only the recent window is hot
    };
    let hot = registry::select_hot(&recent, now, app.cfg.backfill_recent_ms, &unsubscribed, max, |a| app.registry.contains(a));
    st.hot = hot.len();
    st.hot_unsubscribed = hot.iter().filter(|a| !app.registry.is_subscribed(a)).count();
    check_and_walk(app, &hot, start, &mut st, u64::MAX).await;

    let spent = app.tonapi.limiter.taken(Class::Backfill) - start;
    if app.cfg.backfill_sweep != Some(0) && spent < st.budget {
        let n = app.cfg.backfill_sweep.unwrap_or_else(|| ((st.budget - spent) as usize).saturating_mul(BULK_ACCOUNTS)).min(app.registry.len());
        let pos = match store::get_sweep_pos(&app.redis, NETWORK).await {
            Ok(p) => p.and_then(|s| pack(&s)),
            Err(e) => {
                tracing::warn!("backfill: sweep position unavailable: {e}");
                None
            }
        };
        let skip: HashSet<Addr> = hot.iter().copied().collect();
        let sweep = app.registry.sweep_after(pos.as_ref(), n, &skip);
        let resolve_cap = (st.budget / SWEEP_RESOLVE_SHARE).max(1);
        let done = check_and_walk(app, &sweep.addrs, start, &mut st, resolve_cap).await;
        st.swept = done;
        if done > 0 {
            if let Err(e) = store::set_sweep_pos(&app.redis, NETWORK, &unpack(&sweep.addrs[done - 1])).await {
                tracing::warn!("backfill: sweep position not saved: {e}");
            }
            if sweep.wrap_index.is_some_and(|w| done >= w) {
                let mut r = app.sweep.lock().unwrap();
                if r.started_at > 0 {
                    r.last_round_ms = Some(now - r.started_at);
                }
                r.started_at = now;
                r.rounds += 1;
            }
        }
    }
    st.requests = app.tonapi.limiter.taken(Class::Backfill) - start;
    st.duration_ms = t0.elapsed().as_millis() as i64;
    st
}

/// Pre-check `addrs` 100 at a time and walk the ones with something new, until the pass budget is
/// spent. Returns how many addresses were fully handled (the sweep position moves only past those).
///
/// The pre-check asks the bulk raw-account endpoint for each address **and** its canonical USDT
/// jetton wallet (a USDT transfer with `forward_ton_amount = 0` changes only the jetton wallet):
/// up to two bulk calls per 100 addresses. A jetton wallet not cached yet is resolved with the
/// master's `get_wallet_address` (one request, cached 30 d in `ton:jw:<owner>`), at most
/// `resolve_cap` of them in this call; an address left unresolved is pre-checked on its own lt only
/// (and resolved on a later pass). After a complete walk the stamp the pre-check saw is recorded
/// (`registry::Seen`), so an account is walked again only when its own lt or its jetton wallet's
/// lt moves.
async fn check_and_walk(app: &Arc<App>, addrs: &[Addr], start: u64, st: &mut PassStats, resolve_cap: u64) -> usize {
    let spent = || app.tonapi.limiter.taken(Class::Backfill) - start;
    let mut resolved = 0u64;
    let mut done = 0;
    for chunk in addrs.chunks(BULK_ACCOUNTS) {
        if spent() >= st.budget {
            st.budget_exhausted = true;
            return done;
        }
        let raws: Vec<String> = chunk.iter().map(unpack).collect();
        let marks = match store::walk_marks(&app.redis, NETWORK, &raws).await {
            Ok(m) => m,
            Err(e) => {
                tracing::warn!("backfill: cursors unavailable ({e:#}) — pass stopped");
                return done;
            }
        };
        let mut jws: Vec<Option<String>> = Vec::with_capacity(raws.len());
        for (raw, m) in raws.iter().zip(&marks) {
            if m.jw.is_some() {
                jws.push(m.jw.clone());
                continue;
            }
            if resolved >= resolve_cap || spent() >= st.budget {
                st.jw_unresolved += 1;
                jws.push(None);
                continue;
            }
            resolved += 1;
            match app.tonapi.usdt_wallet_of(raw).await {
                Ok(Some(w)) => {
                    st.jw_resolved += 1;
                    if let Err(e) = store::set_usdt_wallet(&app.redis, NETWORK, raw, &w).await {
                        tracing::warn!(owner = %raw, "jetton wallet not cached in dragonfly: {e:#}");
                    }
                    jws.push(Some(w));
                }
                Ok(None) => {
                    st.jw_unresolved += 1;
                    jws.push(None);
                }
                Err(e) => {
                    tracing::debug!(owner = %raw, "jetton wallet not resolved: {e:#}");
                    st.jw_unresolved += 1;
                    jws.push(None);
                }
            }
        }
        let mut ask: Vec<String> = raws.clone();
        ask.extend(jws.iter().flatten().cloned());
        let mut lts: Option<HashMap<String, u64>> = Some(HashMap::with_capacity(ask.len()));
        for part in ask.chunks(BULK_ACCOUNTS) {
            match app.tonapi.last_lts(part).await {
                Ok(m) => {
                    if let Some(all) = lts.as_mut() {
                        all.extend(m);
                    }
                }
                Err(e) => {
                    tracing::warn!("backfill: bulk pre-check failed ({e:#}) — walking the chunk");
                    st.precheck_failed += 1;
                    lts = None;
                    break;
                }
            }
        }
        let checked_at = store::now_ms();
        for (i, raw) in raws.iter().enumerate() {
            let m = &marks[i];
            let stamp = precheck_stamp(lts.as_ref(), raw, jws[i].as_deref());
            st.checked += 1;
            if !registry::needs_walk(stamp, m.cursor, m.unfinished, m.seen.as_ref()) || !app.registry.contains(&chunk[i]) {
                continue;
            }
            if spent() >= st.budget {
                st.budget_exhausted = true;
                return done + i;
            }
            st.walked += 1;
            match walk(app, raw, "backfill").await {
                None => st.busy += 1,
                Some(Ok(r)) => {
                    st.emitted += r.emitted;
                    st.handled += r.handled;
                    st.skipped += r.skipped;
                    if !r.complete {
                        st.partial += 1;
                    }
                    if let (true, false, Some(stamp)) = (r.complete, r.held, stamp) {
                        let seen = registry::Seen::after_walk(m.seen.as_ref(), stamp, checked_at);
                        if let Err(e) = store::set_seen(&app.redis, NETWORK, raw, &seen).await {
                            tracing::warn!(address = %raw, "backfill: walk stamp not saved ({e:#}) — walked again next pass");
                        }
                    }
                }
                Some(Err(e)) => {
                    st.failed += 1;
                    tracing::warn!(address = %raw, "backfill walk stopped: {e:#}");
                }
            }
        }
        done += chunk.len();
    }
    done
}

/// The pre-check's view of one address: its own lt and, when its jetton wallet is resolved, that
/// wallet's lt. `None` (walk) when the pre-check failed or either account is missing from it.
fn precheck_stamp(lts: Option<&HashMap<String, u64>>, owner: &str, jw: Option<&str>) -> Option<registry::Stamp> {
    let lts = lts?;
    let owner_lt = *lts.get(owner)?;
    let jw_lt = match jw {
        Some(w) => Some(*lts.get(w)?),
        None => None,
    };
    Some(registry::Stamp { owner: owner_lt, jw: jw_lt })
}

// ── HTTP ───────────────────────────────────────────────────────────────────────────────

/// Constant-time string compare (a length mismatch returns early; the length is not secret).
fn ct_eq(a: &str, b: &str) -> bool {
    a.len() == b.len() && a.as_bytes().ct_eq(b.as_bytes()).into()
}

fn reply(code: StatusCode, body: Value) -> Response {
    (code, Json(body)).into_response()
}

/// May this caller use `route`? See `auth.rs` (the same rule as tron-indexer): the admin token (or,
/// without one, a loopback caller) has full access; a project token only its own tenant's watch
/// routes. 401 without a valid token, 403 for a project token elsewhere.
#[allow(clippy::result_large_err)]
fn guard(app: &App, headers: &HeaderMap, peer: IpAddr, route: auth::Route) -> Result<auth::Access, Response> {
    let presented = headers.get(auth::HEADER).and_then(|h| h.to_str().ok());
    match auth::authorize(app.cfg.admin_token.as_deref(), &app.token_hashes, presented, peer, route) {
        Ok(access) => Ok(access),
        Err(auth::Deny::Forbidden) => Err(forbidden()),
        Err(auth::Deny::Unauthorized) => {
            if app.cfg.admin_token.is_none() {
                tracing::warn!(%peer, "registry call refused: INDEXER_ADMIN_TOKEN is not set, so only loopback callers are allowed");
            }
            Err(reply(StatusCode::UNAUTHORIZED, json!({"error": "unauthorized"})))
        }
    }
}

fn forbidden() -> Response {
    reply(StatusCode::FORBIDDEN, json!({"error": "forbidden: a project token may only use the /watch routes of its own tenant"}))
}

/// Admin-only routes (`/reload`, `/provider/resync`): the response to return when refused.
fn admin_guard(app: &App, headers: &HeaderMap, peer: IpAddr) -> Option<Response> {
    guard(app, headers, peer, auth::Route::Admin).err()
}

/// Unauthenticated routes (`/health`, `/status`): open as before, but a project token gets a 403.
fn open_guard(app: &App, headers: &HeaderMap) -> Option<Response> {
    guard(app, headers, IpAddr::from([0, 0, 0, 0]), auth::Route::Open).err()
}

/// The tenant a watch route acts on: a project token → its own tenant (403 if `?name=` names
/// another); full access → `?name=` / the default tenant, as before.
#[allow(clippy::result_large_err)]
fn watch_target(app: &App, headers: &HeaderMap, peer: IpAddr, name: Option<&str>) -> Result<usize, Response> {
    let access = guard(app, headers, peer, auth::Route::Watch)?;
    let names: Vec<&str> = app.tenants.iter().map(|t| t.name.as_str()).collect();
    match auth::scope(access, name, &names) {
        Ok(Some(idx)) => Ok(idx),
        Ok(None) => resolve_tenant(app, name),
        Err(_) => Err(forbidden()),
    }
}

async fn health(State(app): State<Arc<App>>, headers: HeaderMap) -> Response {
    match open_guard(&app, &headers) {
        Some(deny) => deny,
        None => "ok".into_response(),
    }
}

#[derive(Deserialize, Default)]
struct TenantQuery {
    #[serde(default)]
    name: Option<String>,
    /// Alias of `name` (payments and the api send `?tenant=`).
    #[serde(default)]
    tenant: Option<String>,
}

impl TenantQuery {
    fn tenant(&self) -> Option<&str> {
        self.name.as_deref().or(self.tenant.as_deref())
    }
}

/// `?name=` → tenant index (absent → the default tenant); 400 without tenants or for an unknown
/// name. The Err is the ready-to-return response.
#[allow(clippy::result_large_err)]
fn resolve_tenant(app: &App, name: Option<&str>) -> Result<usize, Response> {
    let names: Vec<&str> = app.tenants.iter().map(|t| t.name.as_str()).collect();
    tenants::resolve(&names, app.default_tenant_idx, name).map_err(|e| reply(StatusCode::BAD_REQUEST, json!({"error": e.message()})))
}

/// Per-group counts of tenant `idx` (the shape payments' reconciler compares with its own DB).
fn counts_json(app: &App, idx: usize) -> Value {
    json!({
        "deposits": app.registry.count(idx),
        "treasury": app.services.count(idx, Group::Treasury),
        "hotwallet": app.services.count(idx, Group::Hotwallet),
        "gaswallet": app.services.count(idx, Group::Gaswallet),
    })
}

fn opt_ms(ms: i64) -> Value {
    if ms > 0 {
        Value::from(ms)
    } else {
        Value::Null
    }
}

/// Global state (tonapi, rate, backfill: shared by every tenant) + each tenant's counts. `tenant`,
/// `stream` and `counts` describe `?name=` (default: the default tenant; null without tenants).
async fn status(State(app): State<Arc<App>>, headers: HeaderMap, Query(q): Query<TenantQuery>) -> Response {
    if let Some(deny) = open_guard(&app, &headers) {
        return deny;
    }
    let selected = match (app.tenants.is_empty(), q.tenant()) {
        (true, None) => None,
        _ => match resolve_tenant(&app, q.tenant()) {
            Ok(i) => Some(i),
            Err(r) => return r,
        },
    };
    let subscribed_set = store::subscribed_count(&app.redis, NETWORK).await.ok();
    let watched = app.registry.len();
    let pending = app.registry.pending_len();
    let lim = &app.tonapi.limiter;
    let (used, per) = lim.used_rps();
    let round2 = |x: f64| (x * 100.0).round() / 100.0;
    let budget = app.cfg.backfill_budget();
    // idle full sweep: one bulk request per 100 addresses, `budget` requests per pass
    let idle_round_s = (watched as u64).div_ceil(BULK_ACCOUNTS as u64).div_ceil(budget) * app.cfg.backfill_interval.as_secs();
    let provider = {
        let p = app.provider.lock().unwrap();
        json!({
            "name": "tonapi",
            "enabled": app.tonapi.enabled(),
            "receiver": !app.cfg.tonapi_webhook_secret.is_empty(),
            "webhook_id": p.webhook.as_ref().map(|w| w.id.clone()),
            "webhook_status": p.webhook.as_ref().map(|w| w.status.clone()),
            "provider_subscribed_accounts": p.webhook.as_ref().and_then(|w| w.subscribed_accounts),
            "subscribed": subscribed_set,
            "subscribed_watched": watched.saturating_sub(pending),
            "pending": pending,
            "subscribe_min_interval_ms": app.cfg.subscribe_min_interval_ms,
            "subscribe_batch": p.batch,
            "last_subscribe_at": p.gate.last_push_ms,
            "next_subscribe_at": if pending > 0 { p.gate.next_at().map_or(Value::from("now"), Value::from) } else { Value::Null },
            "last_flush": p.last_flush,
            "last_check_at": opt_ms(p.last_check_at),
            "last_error": p.last_error,
        })
    };
    let sweep = {
        let r = app.sweep.lock().unwrap();
        json!({
            "per_pass": app.cfg.backfill_sweep.map_or(Value::from("auto"), Value::from),
            "rounds": r.rounds,
            "last_round_s": r.last_round_ms.map(|ms| ms / 1000),
            "idle_round_s": idle_round_s,
        })
    };
    let last = app.last_event_at.load(Ordering::Relaxed);
    let last_pass = app.last_pass.lock().unwrap().clone();
    let tenants: Vec<Value> = app
        .tenants
        .iter()
        .map(|t| {
            json!({
                "id": t.id,
                "name": t.name,
                "stream": t.stream,
                "default": t.idx == app.default_tenant_idx,
                "loaded": t.loaded.load(Ordering::Relaxed),
                "counts": counts_json(&app, t.idx),
            })
        })
        .collect();
    reply(StatusCode::OK, json!({
        "network": NETWORK,
        "tenant": selected.map(|i| app.tenants[i].name.clone()),
        "stream": selected.map(|i| app.tenants[i].stream.clone()),
        "counts": selected.map(|i| counts_json(&app, i)),
        "tenants": tenants,
        "collisions": app.registry.collisions(),
        "watched": watched,
        "provider": provider,
        "rate": {
            "rps_limit": lim.rps(),
            "rps_used_1m": round2(used),
            "rps_used_1m_by_class": Class::ALL.iter().map(|c| (c.name(), round2(per[*c as usize]))).collect::<HashMap<_, _>>(),
            "requests_total": Class::ALL.iter().map(|c| (c.name(), lim.taken(*c))).collect::<HashMap<_, _>>(),
            "throttled_429": lim.throttled_count(),
        },
        "backfill": {
            "interval_ms": app.cfg.backfill_interval.as_millis() as u64,
            "recent_hours": app.cfg.backfill_recent_ms as f64 / 3_600_000.0,
            "hot_per_pass": app.cfg.backfill_max,
            "budget_per_pass": budget,
            "sweep": sweep,
            "since_ms": app.cfg.backfill_since_ms,
            "last_pass": last_pass,
            "skipped_events": store::skipped_count(&app.redis, NETWORK).await,
        },
        "last_event_at": opt_ms(last),
    }))
}

/// Grouped watch registration (tron-indexer's shape): the legacy single `address` (→ deposits) and/or
/// the per-group arrays. Payments pushes the service groups every cycle and the new deposits.
#[derive(Deserialize, Default)]
struct WatchReq {
    #[serde(default)]
    address: Option<String>,
    #[serde(default)]
    label: Option<String>,
    #[serde(default)]
    deposits: Vec<String>,
    #[serde(default)]
    treasury: Vec<String>,
    #[serde(default)]
    hotwallet: Vec<String>,
    #[serde(default)]
    gaswallet: Vec<String>,
}

impl WatchReq {
    fn total(&self) -> usize {
        self.deposits.len() + self.treasury.len() + self.hotwallet.len() + self.gaswallet.len() + usize::from(self.address.is_some())
    }
}

#[derive(Deserialize)]
struct BulkReq {
    addresses: Vec<String>,
}

/// What one push did, per group (order: deposits, treasury, hotwallet, gaswallet).
#[derive(Debug, Default, PartialEq)]
struct Applied {
    added: [u64; 4],
    rejected: [u64; 4],
    invalid: u64,
    /// Deposit addresses no tenant watched before (their subscription flag is restored).
    fresh: Vec<Addr>,
    /// Deposit addresses to mark recent (hot): the newly added ones, and on a small call (the
    /// api's ping when a user opens the deposit screen) the already known ones too.
    touch: Vec<String>,
}

/// The registry part of a push for tenant `idx`: claim the deposits (a deposit address owned by
/// another tenant is refused), record the service wallets (shareable). Pure — no I/O.
fn apply_push(registry: &Registry, services: &Services, idx: usize, deposits: Vec<String>, service: [Vec<String>; 3]) -> Applied {
    let mut out = Applied::default();
    let touch_all = deposits.len() <= TOUCH_ALL_MAX;
    for a in deposits {
        let Some((raw, packed)) = tonapi::normalize(&a).and_then(|raw| pack(&raw).map(|p| (raw, p))) else {
            out.invalid += 1;
            continue;
        };
        match registry.claim(packed, idx) {
            Claim::Added { new_address } => {
                out.added[0] += 1;
                if new_address {
                    out.fresh.push(packed);
                }
                out.touch.push(raw);
            }
            Claim::Duplicate => {
                if touch_all {
                    out.touch.push(raw);
                }
            }
            Claim::RejectedCrossTenant(owner) => {
                out.rejected[0] += 1;
                tracing::warn!(address = %raw, owner_tenant_idx = owner, "watch rejected: deposit address already owned by a different tenant");
            }
        }
    }
    for (gi, (group, addrs)) in Group::ALL.into_iter().zip(service).enumerate() {
        for a in addrs {
            match tonapi::normalize(&a).and_then(|raw| pack(&raw)) {
                None => out.invalid += 1,
                Some(packed) => {
                    if services.add(packed, idx, group) {
                        out.added[gi + 1] += 1;
                    }
                }
            }
        }
    }
    out
}

/// Apply a push and do its Dragonfly part: new addresses are marked recent (hot until subscribed
/// and for `INDEXER_BACKFILL_RECENT_HOURS`) and wait for the next subscription flush.
async fn apply_watch(app: &Arc<App>, idx: usize, deposits: Vec<String>, service: [Vec<String>; 3]) -> Applied {
    let applied = apply_push(&app.registry, &app.services, idx, deposits, service);
    if let Err(e) = store::touch_recent_many(&app.redis, NETWORK, &applied.touch).await {
        tracing::warn!("watched addresses not marked recent: {e:#}");
    }
    restore_flags(app, &applied.fresh).await;
    applied
}

fn groups_json(v: &[u64; 4]) -> Value {
    json!({"deposits": v[0], "treasury": v[1], "hotwallet": v[2], "gaswallet": v[3]})
}

async fn watch(
    State(app): State<Arc<App>>,
    ConnectInfo(peer): ConnectInfo<SocketAddr>,
    headers: HeaderMap,
    Query(q): Query<TenantQuery>,
    Json(req): Json<WatchReq>,
) -> Response {
    let idx = match watch_target(&app, &headers, peer.ip(), q.tenant()) {
        Ok(i) => i,
        Err(r) => return r,
    };
    if req.total() > MAX_BULK {
        return reply(StatusCode::BAD_REQUEST, json!({"error": format!("too many addresses (max {MAX_BULK} per request)")}));
    }
    let _ = &req.label; // accepted for forward-compat; the registry is address-only
    let mut deposits = req.deposits;
    deposits.extend(req.address);
    let a = apply_watch(&app, idx, deposits, [req.treasury, req.hotwallet, req.gaswallet]).await;
    reply(
        StatusCode::OK,
        json!({
            "tenant": app.tenants[idx].name,
            "added": groups_json(&a.added),
            "rejected": groups_json(&a.rejected),
            "invalid": a.invalid,
            "counts": counts_json(&app, idx),
        }),
    )
}

/// Legacy bulk deposit registration (`{addresses:[…]}` → deposits).
async fn watch_bulk(
    State(app): State<Arc<App>>,
    ConnectInfo(peer): ConnectInfo<SocketAddr>,
    headers: HeaderMap,
    Query(q): Query<TenantQuery>,
    Json(req): Json<BulkReq>,
) -> Response {
    let idx = match watch_target(&app, &headers, peer.ip(), q.tenant()) {
        Ok(i) => i,
        Err(r) => return r,
    };
    if req.addresses.len() > MAX_BULK {
        return reply(StatusCode::BAD_REQUEST, json!({"error": format!("too many addresses (max {MAX_BULK})")}));
    }
    let a = apply_watch(&app, idx, req.addresses, Default::default()).await;
    reply(StatusCode::OK, json!({"tenant": app.tenants[idx].name, "added": a.added[0], "invalid": a.invalid, "watched": app.registry.len()}))
}

/// Per-group counts of a tenant — payments' reconciler compares them with its own DB.
async fn watch_count(State(app): State<Arc<App>>, ConnectInfo(peer): ConnectInfo<SocketAddr>, headers: HeaderMap, Query(q): Query<TenantQuery>) -> Response {
    let idx = match watch_target(&app, &headers, peer.ip(), q.tenant()) {
        Ok(i) => i,
        Err(r) => return r,
    };
    let mut body = counts_json(&app, idx);
    body["network"] = json!(NETWORK);
    body["tenant"] = json!(app.tenants[idx].name);
    reply(StatusCode::OK, body)
}

async fn unwatch(
    State(app): State<Arc<App>>,
    ConnectInfo(peer): ConnectInfo<SocketAddr>,
    headers: HeaderMap,
    Query(q): Query<TenantQuery>,
    Path(address): Path<String>,
) -> Response {
    let idx = match watch_target(&app, &headers, peer.ip(), q.tenant()) {
        Ok(i) => i,
        Err(r) => return r,
    };
    let Some(packed) = tonapi::normalize(&address).and_then(|raw| pack(&raw)) else {
        return reply(StatusCode::BAD_REQUEST, json!({"error": "invalid TON address"}));
    };
    // This tenant's ownership only (the address stays watched while another tenant owns it); the
    // tonapi subscription stays (harmless: a notification for an unwatched account is ignored).
    let removed = app.registry.remove(&packed, idx) | app.services.remove(&packed, idx);
    reply(StatusCode::OK, json!({"tenant": app.tenants[idx].name, "removed": removed, "watched": app.registry.len()}))
}

/// Re-run the SQL and merge it into the live set: `?name=<tenant>` that tenant, absent every tenant
/// (like tron-indexer). 503 when a tenant's query failed (the others are still merged). A tenant's
/// service SQL runs right after and is reported under `services`; it never makes the reload fail.
async fn reload(State(app): State<Arc<App>>, ConnectInfo(peer): ConnectInfo<SocketAddr>, headers: HeaderMap, Query(q): Query<TenantQuery>) -> Response {
    if let Some(r) = admin_guard(&app, &headers, peer.ip()) {
        return r;
    }
    let targets: Vec<usize> = match q.tenant() {
        Some(name) => match resolve_tenant(&app, Some(name)) {
            Ok(i) => vec![i],
            Err(r) => return r,
        },
        None if app.tenants.is_empty() => return resolve_tenant(&app, None).unwrap_err(),
        None => (0..app.tenants.len()).collect(),
    };
    let (mut rows, mut new, mut failed) = (0usize, 0usize, false);
    let mut per = Vec::with_capacity(targets.len());
    for idx in targets {
        let name = &app.tenants[idx].name;
        let mut entry = match load_tenant(&app, idx).await {
            Ok(st) => {
                let n = st.fresh.len() + st.shared.len();
                rows += st.rows;
                new += n;
                json!({"tenant": name, "rows": st.rows, "new": n, "deposits": app.registry.count(idx)})
            }
            Err(e) => {
                failed = true;
                json!({"tenant": name, "error": format!("reload failed: {e:#}")})
            }
        };
        // reported, but a service SQL failure never makes the reload a 503
        if let Some(services) = sync_services(&app, idx).await {
            entry["services"] = services;
        }
        per.push(entry);
    }
    let code = if failed { StatusCode::SERVICE_UNAVAILABLE } else { StatusCode::OK };
    let mut body = json!({"rows": rows, "new": new, "watched": app.registry.len(), "tenants": per});
    if failed {
        body["error"] = json!("reload failed for at least one tenant — its current set is kept");
    }
    reply(code, body)
}

/// Re-read tonapi's subscription list into the SET on the provider task's next tick.
async fn provider_resync(State(app): State<Arc<App>>, ConnectInfo(peer): ConnectInfo<SocketAddr>, headers: HeaderMap) -> Response {
    if let Some(r) = admin_guard(&app, &headers, peer.ip()) {
        return r;
    }
    if !app.tonapi.enabled() {
        return reply(StatusCode::CONFLICT, json!({"error": "provider sync is disabled"}));
    }
    app.resync.store(true, Ordering::Relaxed);
    reply(StatusCode::OK, json!({"scheduled": true}))
}

#[derive(Deserialize)]
struct TonHook {
    account_id: String,
    #[serde(default)]
    lt: u64,
    #[serde(default)]
    tx_hash: String,
}

/// tonapi account-tx receiver: the secret is the last path segment. Refused (404) while no secret
/// is configured. The payload only names an account; that account is walked from its cursor, so
/// nothing in the payload is trusted. Answers 200 at once.
async fn hook_tonapi(State(app): State<Arc<App>>, Path(secret): Path<String>, body: axum::body::Bytes) -> Response {
    let expected = &app.cfg.tonapi_webhook_secret;
    if expected.is_empty() {
        return reply(StatusCode::NOT_FOUND, json!({"error": "webhook receiver disabled: TONAPI_WEBHOOK_SECRET is empty"}));
    }
    if !ct_eq(&secret, expected) {
        return reply(StatusCode::UNAUTHORIZED, json!({"error": "bad webhook secret"}));
    }
    let hook: TonHook = match serde_json::from_slice(&body) {
        Ok(h) => h,
        Err(e) => return reply(StatusCode::BAD_REQUEST, json!({"error": format!("invalid json: {e}")})),
    };
    let Some(account) = tonapi::normalize(&hook.account_id) else {
        return reply(StatusCode::BAD_REQUEST, json!({"error": "invalid account_id"}));
    };
    tracing::debug!(account = %account, lt = hook.lt, tx_hash = %hook.tx_hash, "tonapi hook");
    match app.hook_tx.try_send(account) {
        Ok(()) => reply(StatusCode::OK, json!({"queued": 1})),
        Err(_) => {
            tracing::warn!("tonapi receiver queue full — dropped a notification (the backfill will cover it)");
            reply(StatusCode::OK, json!({"queued": 0, "dropped": 1}))
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn the_persisted_set_is_kept_voided_or_rebuilt() {
        // same webhook, tonapi watches at least what we recorded
        assert_eq!(judge_set(Some("6"), "6", false, Some(1_000), 1_000, false), SetVerdict::Keep);
        assert_eq!(judge_set(Some("6"), "6", false, Some(1_200), 1_000, false), SetVerdict::Keep);
        // first run of this version: no id stored yet, the webhook existed → the SET is its own
        assert_eq!(judge_set(None, "6", false, Some(1_000), 1_000, false), SetVerdict::Keep);
        // count unknown → keep
        assert_eq!(judge_set(Some("6"), "6", false, None, 1_000, false), SetVerdict::Keep);
        // the webhook was deleted and made again (by us or by hand): nothing is subscribed
        assert_eq!(judge_set(None, "7", true, Some(0), 1_000, false), SetVerdict::Void);
        assert_eq!(judge_set(Some("6"), "7", false, Some(50), 1_000, false), SetVerdict::Void);
        // tonapi lost subscriptions we recorded, or the operator asked
        assert_eq!(judge_set(Some("6"), "6", false, Some(900), 1_000, false), SetVerdict::Rebuild);
        assert_eq!(judge_set(Some("6"), "6", false, Some(1_000), 1_000, true), SetVerdict::Rebuild);
    }

    fn cfg_with(rps: f64, interval_ms: u64, share: f64) -> Config {
        Config {
            port: 0,
            admin_token: None,
            hub: None,
            tenants: Vec::new(),
            default_tenant_id: 0,
            dragonfly_url: String::new(),
            reload_interval: Duration::ZERO,
            backfill_interval: Duration::from_millis(interval_ms),
            backfill_max: 5_000,
            backfill_sweep: None,
            backfill_since_ms: 0,
            backfill_recent_ms: 24 * 3_600_000,
            backfill_share: share,
            tonapi_key: String::new(),
            tonapi_base: String::new(),
            tonapi_webhook_url: String::new(),
            tonapi_webhook_secret: String::new(),
            tonapi_rps: rps,
            subscribe_min_interval_ms: 300_000,
            subscribe_batch: 1_000,
        }
    }

    #[test]
    fn the_precheck_stamp_needs_the_owner_and_its_resolved_jetton_wallet() {
        let lts: HashMap<String, u64> = [("o".to_string(), 5), ("w".to_string(), 0)].into();
        assert_eq!(precheck_stamp(Some(&lts), "o", Some("w")), Some(registry::Stamp { owner: 5, jw: Some(0) }));
        assert_eq!(precheck_stamp(Some(&lts), "o", None), Some(registry::Stamp { owner: 5, jw: None }));
        assert_eq!(precheck_stamp(Some(&lts), "o", Some("x")), None, "resolved jetton wallet missing from the answer: walk");
        assert_eq!(precheck_stamp(Some(&lts), "x", None), None, "owner missing: walk");
        assert_eq!(precheck_stamp(None, "o", Some("w")), None, "pre-check failed: walk");
    }

    #[test]
    fn the_backfill_budget_is_a_share_of_the_rps() {
        assert_eq!(cfg_with(1.0, 300_000, 0.5).backfill_budget(), 150);
        assert_eq!(cfg_with(10.0, 300_000, 0.5).backfill_budget(), 1_500);
        assert_eq!(cfg_with(0.25, 300_000, 0.5).backfill_budget(), 37);
        assert_eq!(cfg_with(0.25, 1_000, 0.5).backfill_budget(), 1, "never zero");
    }

    /// The pre-project-token rule: what `guard` does when no tenant has a token.
    fn registry_allowed(token: Option<&str>, presented: Option<&str>, peer: IpAddr) -> bool {
        auth::authorize(token, &[None], presented, peer, auth::Route::Admin).is_ok()
    }

    /// Where a request lands: the tenant index, or the refusal's status. `token` = X-Indexer-Token.
    fn route_as(uri: &str, token: Option<&str>, route: auth::Route) -> Result<usize, StatusCode> {
        let names = ["zenith", "other"];
        let hashes = [None, Some(auth::sha256("tok-other"))];
        let q: Query<TenantQuery> = Query::try_from_uri(&uri.parse().unwrap()).unwrap();
        let lan: IpAddr = "172.18.0.9".parse().unwrap();
        let deny = |d: auth::Deny| match d {
            auth::Deny::Forbidden => StatusCode::FORBIDDEN,
            auth::Deny::Unauthorized => StatusCode::UNAUTHORIZED,
        };
        let access = auth::authorize(Some("admin-tok"), &hashes, token, lan, route).map_err(deny)?;
        match auth::scope(access, q.tenant(), &names).map_err(deny)? {
            Some(idx) => Ok(idx),
            None => tenants::resolve(&names, 0, q.tenant()).map_err(|_| StatusCode::BAD_REQUEST),
        }
    }

    #[test]
    fn a_project_token_is_routed_to_its_own_tenant_only() {
        use auth::Route::{Admin, Open, Watch};
        let p = Some("tok-other");
        // own tenant: implicit (NOT the default tenant), ?name= and the ?tenant= alias
        assert_eq!(route_as("/watch", p, Watch), Ok(1));
        assert_eq!(route_as("/watch/count?name=Other", p, Watch), Ok(1));
        assert_eq!(route_as("/watch/bulk?tenant=other", p, Watch), Ok(1));
        // another / unknown tenant → 403; /status, /health, /reload, /provider/resync → 403
        assert_eq!(route_as("/watch?tenant=zenith", p, Watch), Err(StatusCode::FORBIDDEN));
        assert_eq!(route_as("/watch?name=nope", p, Watch), Err(StatusCode::FORBIDDEN));
        assert_eq!(route_as("/status", p, Open), Err(StatusCode::FORBIDDEN));
        assert_eq!(route_as("/provider/resync", p, Admin), Err(StatusCode::FORBIDDEN));
        // the admin token is unchanged: default tenant, ?name= routing (400 for unknown), every route
        let a = Some("admin-tok");
        assert_eq!(route_as("/watch", a, Watch), Ok(0));
        assert_eq!(route_as("/watch?tenant=other", a, Watch), Ok(1));
        assert_eq!(route_as("/watch?name=nope", a, Watch), Err(StatusCode::BAD_REQUEST));
        assert_eq!(route_as("/reload", a, Admin), Ok(0));
        // no token: open routes stay open, the registry is 401
        assert_eq!(route_as("/status", None, Open), Ok(0));
        assert_eq!(route_as("/watch", None, Watch), Err(StatusCode::UNAUTHORIZED));
    }

    #[test]
    fn registry_without_a_token_is_loopback_only() {
        let lo4: IpAddr = "127.0.0.1".parse().unwrap();
        let lo6: IpAddr = "::1".parse().unwrap();
        let mapped: IpAddr = "::ffff:127.0.0.1".parse().unwrap();
        let lan: IpAddr = "172.18.0.5".parse().unwrap();
        assert!(registry_allowed(None, None, lo4));
        assert!(registry_allowed(None, None, lo6));
        assert!(registry_allowed(None, None, mapped));
        assert!(!registry_allowed(None, None, lan));
        assert!(!registry_allowed(None, Some("anything"), lan));
        // with a token: exactly that token, from anywhere
        assert!(registry_allowed(Some("s3cret"), Some("s3cret"), lan));
        assert!(!registry_allowed(Some("s3cret"), Some("s3cre"), lan));
        assert!(!registry_allowed(Some("s3cret"), None, lo4));
    }

    fn raw(i: u8) -> String {
        format!("0:{}", hex::encode([i; 32]))
    }

    /// `/watch?name=`: the name picks the tenant (absent → the default one), the push lands under
    /// that tenant's owner bit, a deposit address of another tenant is refused, service wallets
    /// are shared.
    #[test]
    fn watch_routes_by_name_and_keeps_deposits_to_one_tenant() {
        let (reg, svc) = (Registry::default(), Services::default());
        let names = ["zenith", "other"];
        let route = |name: Option<&str>| tenants::resolve(&names, 0, name).unwrap();
        let friendly = tonapi::to_friendly(&raw(1), false).unwrap();

        let a = apply_push(&reg, &svc, route(None), vec![friendly.clone(), "junk".into()], [vec![], vec![], vec![raw(9)]]);
        assert_eq!((a.added, a.rejected, a.invalid), ([1, 0, 0, 1], [0; 4], 1));
        assert_eq!(a.fresh, vec![pack(&raw(1)).unwrap()]);
        assert_eq!(a.touch, vec![raw(1)]);

        let b = apply_push(&reg, &svc, route(Some("OTHER")), vec![raw(1), raw(2)], [vec![raw(8)], vec![], vec![raw(9)]]);
        assert_eq!((b.added, b.rejected), ([1, 1, 0, 1], [1, 0, 0, 0]), "raw(1) belongs to zenith; the gas wallet is shared");
        assert_eq!(b.touch, vec![raw(2)]);
        assert_eq!(reg.owners_raw(&raw(1)), 0b01);
        assert_eq!(reg.owners_raw(&raw(2)), 0b10);
        assert_eq!((reg.count(0), reg.count(1), svc.count(0, Group::Gaswallet), svc.count(1, Group::Gaswallet)), (1, 1, 1, 1));

        // a small repeat (the api's ping) marks known addresses recent again; nothing is added
        let c = apply_push(&reg, &svc, route(Some("other")), vec![raw(2)], Default::default());
        assert_eq!((c.added, c.fresh.len(), c.touch.clone()), ([0; 4], 0, vec![raw(2)]));
        assert!(tenants::resolve(&names, 0, Some("nobody")).is_err());
    }

    #[test]
    fn service_sql_rows_merge_like_a_watch_push() {
        let (reg, svc) = (Registry::default(), Services::default());
        // payments pushed a treasury before the restart… gone; the SQL brings it back with the rest
        let mut rows = tenants::ServiceRows::default();
        for (kind, addr) in [("Treasury", raw(8)), ("hotwallet", raw(7)), ("gaswallet", raw(9)), ("cold", raw(6)), ("gaswallet", "junk".into())] {
            tenants::sort_service_row(Some(kind), Some(&addr), &mut rows);
        }
        let a = apply_push(&reg, &svc, 1, Vec::new(), std::mem::take(&mut rows.groups));
        assert_eq!((a.added, a.invalid, rows.bad_type, rows.invalid), ([0, 1, 1, 1], 0, 1, 1));
        assert!(a.fresh.is_empty() && a.touch.is_empty(), "service wallets are recorded, not watched");
        assert_eq!(reg.len(), 0);
        // what /watch/count reports
        let counts = |idx| (svc.count(idx, Group::Treasury), svc.count(idx, Group::Hotwallet), svc.count(idx, Group::Gaswallet));
        assert_eq!((counts(1), counts(0)), ((1, 1, 1), (0, 0, 0)));
        // merge-only: a reload with fewer rows adds nothing and drops nothing; a /watch push after it
        // sees the same wallets as duplicates
        let mut again = tenants::ServiceRows::default();
        tenants::sort_service_row(Some("gaswallet"), Some(&raw(9)), &mut again);
        let b = apply_push(&reg, &svc, 1, Vec::new(), again.groups);
        assert_eq!(b.added, [0; 4]);
        let c = apply_push(&reg, &svc, 1, Vec::new(), [vec![raw(8)], vec![raw(7)], vec![]]);
        assert_eq!((c.added, counts(1)), ([0; 4], (1, 1, 1)));
    }
}
