//! Solana deposit indexer, shared by several projects (tenants) like `services/tron-indexer`: the
//! same tenant env scheme (`TENANT_IDS`, `TENANT_<id>_*`), registry HTTP API (`?name=<tenant>`) and
//! stream message shape, so each project's `services/payments` consumes its own
//! `solana:deposits:<tenant>` from this indexer's Dragonfly unchanged.
//!
//! One watched set for all tenants (`registry.rs`, an owner bitmask per address), one set of Helius
//! webhook shards over its union, one backfill budget; a detected deposit is emitted to the stream
//! of every tenant that watches its recipient (`detect::publish`).
//!
//! One decoder, two triggers: every deposit is read from `getTransaction` at finalized
//! commitment and parsed by `rpc::parse_raw` (see `detect.rs`). (1) The Helius enhanced webhooks
//! (`POST /sol/helius[/<shard>]`, only with an API key AND a secret; the watched set is sharded
//! over up to HELIUS_WEBHOOK_MAX webhooks, see `shards.rs`) name signatures, which are re-fetched;
//! (2) the periodic backfill walks watched addresses' signatures down to their cursors (recent and
//! not-yet-webhooked addresses every pass, the rest round-robin), within a fixed per-pass cap.

use std::cmp::Reverse;
use std::collections::{BTreeMap, BinaryHeap, HashSet, VecDeque};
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
use serde::Deserialize;
use serde_json::{json, Value};
use sqlx::{PgPool, Row};
use subtle::ConstantTimeEq;
use tokio::sync::{mpsc, Notify};
use tokio::time::Instant;
use tracing_subscriber::EnvFilter;

mod amount;
mod auth;
mod config;
mod detect;
mod helius;
mod registry;
mod rpc;
mod shards;
mod store;

use config::Config;
use detect::{Decoded, Walk};
use helius::Helius;
use registry::{Group, Registry, Watch};
use rpc::{Rpc, RpcError, SigInfo};
use shards::Sharder;
use store::Deposit;

const NETWORK: &str = "solana";
const MAX_BULK: usize = 10_000;
const HOOK_QUEUE: usize = 4096;
const RECONCILE_EVERY: Duration = Duration::from_secs(60);
/// Pages of `getSignaturesForAddress` per target per pass (1000 signatures each).
const WALK_MAX_PAGES: usize = 5;
/// `getTransaction` calls per target per pass.
const WALK_TX_BUDGET: usize = 200;
/// Passes an undecodable signature is retried before it is given up and recorded.
const MAX_SIG_FAILURES: u32 = 12;
/// Webhook re-fetch schedule: Helius notifies at `confirmed`, finalization follows ~13 s later.
const HOOK_RETRY_SECS: [u64; 7] = [5, 10, 20, 30, 60, 60, 120];
const HOOK_RETRY_CAP: usize = 10_000;
/// Upper bound on a tenant's service-wallet query (a few rows; a hung DB must not hold the load).
const SERVICE_SQL_TIMEOUT: Duration = Duration::from_secs(30);
/// Signatures fully decoded lately (either path): a transaction touching both an owner and its ATA
/// is fetched once, not once per target.
const RECENT_SIGS_CAP: usize = 20_000;

/// Bounded FIFO set of recently decoded signatures (process-local; a miss only costs a re-fetch).
#[derive(Default)]
struct RecentSigs(Mutex<(HashSet<String>, VecDeque<String>)>);

impl RecentSigs {
    fn contains(&self, sig: &str) -> bool {
        self.0.lock().unwrap().0.contains(sig)
    }
    /// New watched addresses: a transaction decoded before they joined may hold a deposit to them.
    fn clear(&self) {
        let mut g = self.0.lock().unwrap();
        g.0.clear();
        g.1.clear();
    }
    fn insert(&self, sig: &str) {
        let mut g = self.0.lock().unwrap();
        let (set, order) = &mut *g;
        if set.insert(sig.to_string()) {
            order.push_back(sig.to_string());
            if order.len() > RECENT_SIGS_CAP {
                if let Some(old) = order.pop_front() {
                    set.remove(&old);
                }
            }
        }
    }
}

/// One tenant (project), resolved at boot. `idx` = its position in `App::tenants` = its bit in the
/// registry's owner mask. `pg` is a lazy pool to its own read-only Postgres; `stream` its output
/// stream in the indexer's Dragonfly.
struct Tenant {
    id: u32,
    idx: usize,
    name: String,
    sql: String,
    /// `TENANT_<id>_SERVICE_SQL`: (type, address) rows for the service groups. None = not loaded.
    service_sql: Option<String>,
    stream: String,
    pg: PgPool,
    /// Its SQL ran successfully at least once (boot or a reload).
    loaded: AtomicBool,
}

impl Tenant {
    /// Namespace of its emitted markers: none for id 0 (the pre-tenant key, so the single-tenant
    /// deployment keeps its markers), its name for the others.
    fn seen_ns(&self) -> Option<&str> {
        (self.id != 0).then_some(self.name.as_str())
    }
}

struct App {
    cfg: Config,
    redis: redis::aio::ConnectionManager,
    tenants: Vec<Tenant>,
    /// Index into `tenants` for registry calls without `?name=`.
    default_tenant_idx: usize,
    /// `tenants[i]`'s project token hash (`TENANT_<id>_TOKEN_SHA256`), same order.
    token_hashes: Vec<Option<auth::TokenHash>>,
    /// Every tenant's watched addresses, one owner bitmask per address.
    registry: Registry,
    helius: Helius,
    rpc: Option<Rpc>,
    /// Receiver + provider sync on: API key, webhook URL, secret and an RPC endpoint to re-fetch from.
    webhook_on: bool,
    walk_limits: detect::Limits,
    decoded: RecentSigs,
    hook_tx: mpsc::Sender<String>,
    sync_kick: Notify,
    /// The Helius webhook shards (assignment, provider state, edit batching).
    sharder: Sharder,
    /// Round-robin position among the unconfirmed addresses (when there are more than a pass takes).
    unconfirmed_pos: Mutex<Option<String>>,
    /// Webhook payload entries received per shard (each one is an event Helius bills 1 credit).
    hook_events: Mutex<BTreeMap<usize, u64>>,
    last_event_at: AtomicI64,
    last_pass_at: AtomicI64,
    last_pass: Mutex<Value>,
}

#[tokio::main]
async fn main() -> anyhow::Result<()> {
    config::load_env();
    tracing_subscriber::fmt()
        .with_env_filter(EnvFilter::try_from_default_env().unwrap_or_else(|_| EnvFilter::new("info")))
        .init();
    let cfg = Config::from_env()?;
    tracing::info!(port = cfg.port, tenants = cfg.tenants.len(), "sol-indexer starting");

    // The indexer's OWN Dragonfly (state + every tenant's stream): essential, fail boot without it.
    let redis = redis::Client::open(cfg.dragonfly_url.clone())?
        .get_connection_manager()
        .await
        .context("connect dragonfly")?;
    // A LAZY pool per tenant: a project DB that is down never blocks boot or the other tenants; its
    // addresses load on the next reload.
    let mut tenants = Vec::with_capacity(cfg.tenants.len());
    for (idx, tc) in cfg.tenants.iter().enumerate() {
        let pg = sqlx::postgres::PgPoolOptions::new()
            .max_connections(3)
            .connect_lazy(&tc.database_url)
            .with_context(|| format!("tenant `{}` database url", tc.name))?;
        tracing::info!(tenant = %tc.name, id = tc.id, stream = %tc.stream, "tenant");
        tenants.push(Tenant {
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
    if tenants.is_empty() {
        tracing::warn!("no tenants configured — nothing is watched or emitted. Set TENANT_IDS + TENANT_<id>_NAME / TENANT_<id>_DATABASE_URL and restart");
    }
    let default_tenant_idx = tenants.iter().position(|t| t.id == cfg.default_tenant_id).unwrap_or(0);
    if cfg.admin_token.is_none() {
        tracing::warn!("INDEXER_ADMIN_TOKEN is not set — the registry API (/watch, /reload) only accepts loopback callers");
    }
    let http = reqwest::Client::builder().timeout(Duration::from_secs(30)).build()?;
    let helius = Helius {
        http: http.clone(),
        api_base: helius::API.to_string(),
        api_key: cfg.helius_api_key.clone(),
        webhook_url: cfg.helius_webhook_url.clone(),
        auth_header: cfg.helius_webhook_secret.clone(),
    };
    let rpc = cfg.helius_rpc_url.clone().map(|url| {
        let pace = cfg.rpc_pace.unwrap_or_else(|| Rpc::default_pace(&url));
        Rpc::new(http.clone(), url, pace)
    });
    let webhook_on = helius.enabled() && rpc.is_some();
    if rpc.is_none() {
        tracing::warn!("no HELIUS_RPC_URL and no HELIUS_API_KEY — RPC backfill and the webhook receiver DISABLED (registry API still serves)");
    }
    if !webhook_on {
        let why = match (cfg.helius_api_key.is_empty(), cfg.helius_webhook_url.is_empty(), cfg.helius_webhook_secret.is_empty()) {
            (true, _, _) => "no HELIUS_API_KEY",
            (_, true, _) => "no HELIUS_WEBHOOK_URL",
            (_, _, true) => "HELIUS_WEBHOOK_SECRET is empty",
            _ => "no RPC endpoint to re-fetch from",
        };
        tracing::warn!("{why} — Helius webhook receiver and provider sync DISABLED; deposits are found by the RPC backfill only");
    }
    if cfg.backfill_since_ms > 0 {
        tracing::warn!(since_ms = cfg.backfill_since_ms, "backfill ignores transactions older than INDEXER_BACKFILL_SINCE_MS");
    }

    let (hook_tx, hook_rx) = mpsc::channel::<String>(HOOK_QUEUE);
    let last = store::get_last_event_at(&redis, NETWORK).await.unwrap_or(0);
    let port = cfg.port;
    let walk_limits = detect::Limits {
        page: rpc::SIG_PAGE,
        max_pages: WALK_MAX_PAGES,
        tx_budget: WALK_TX_BUDGET,
        max_failures: MAX_SIG_FAILURES,
        since_ms: cfg.backfill_since_ms,
    };
    let sharder = Sharder::new(shards::Config {
        size: cfg.helius_shard_size,
        max: cfg.helius_webhook_max,
        min_interval_ms: cfg.helius_put_min_interval.as_millis() as i64,
    });
    tracing::info!(
        shards = sharder.cfg.max,
        shard_size = sharder.cfg.size,
        batch_every_s = cfg.helius_put_min_interval.as_secs(),
        recent_hours = cfg.backfill_recent_ms / 3_600_000,
        per_pass = cfg.backfill_max + cfg.backfill_sweep,
        rpc_pace_ms = rpc.as_ref().map(|r| r.pace.as_millis() as u64),
        "helius sharding + backfill budget"
    );
    let token_hashes = cfg.tenants.iter().map(|t| t.token_sha256).collect();
    let app = Arc::new(App {
        cfg,
        redis,
        tenants,
        default_tenant_idx,
        token_hashes,
        registry: Registry::default(),
        helius,
        rpc,
        webhook_on,
        walk_limits,
        decoded: RecentSigs::default(),
        hook_tx,
        sync_kick: Notify::new(),
        sharder,
        unconfirmed_pos: Mutex::new(None),
        hook_events: Mutex::new(BTreeMap::new()),
        last_event_at: AtomicI64::new(last),
        last_pass_at: AtomicI64::new(0),
        last_pass: Mutex::new(Value::Null),
    });

    for t in &app.tenants {
        match load_tenant(&app, t.idx).await {
            Ok((rows, invalid, _)) => tracing::info!(tenant = %t.name, rows, invalid, "tenant cold-loaded"),
            Err(e) => tracing::error!(
                tenant = %t.name,
                "cold-load FAILED ({e:#}) — its addresses are not watched yet; /watch and the periodic reload will fill them"
            ),
        }
    }
    tracing::info!(watched = app.registry.len(), tenants = app.tenants.len(), collisions = app.registry.collisions(), "cold-load complete");

    tokio::spawn(hook_worker(app.clone(), hook_rx));
    tokio::spawn(provider_sync_loop(app.clone()));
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
        .route("/sol/helius", post(hook_helius))
        .route("/sol/helius/:shard", post(hook_helius_shard))
        .with_state(app);
    let addr = format!("0.0.0.0:{port}");
    let listener = tokio::net::TcpListener::bind(&addr).await?;
    tracing::info!("sol-indexer listening on http://{addr}");
    // peer addresses feed the registry guard (loopback only when no token is set)
    axum::serve(listener, router.into_make_service_with_connect_info::<SocketAddr>()).await?;
    Ok(())
}

// ── detection adapters (Dragonfly + RPC behind the detect.rs traits) ───────────────────

impl App {
    fn tenant(&self, idx: usize) -> anyhow::Result<&Tenant> {
        self.tenants.get(idx).ok_or_else(|| anyhow::anyhow!("no tenant #{idx}"))
    }
}

impl detect::Sink for App {
    fn owners(&self, owner: &str) -> u64 {
        self.registry.owners(owner)
    }
    async fn seen(&self, d: &Deposit, tenant: usize) -> anyhow::Result<bool> {
        store::is_seen(&self.redis, NETWORK, self.tenant(tenant)?.seen_ns(), &d.txid, d.log_index).await
    }
    async fn emit(&self, d: &Deposit, tenant: usize, source: &str) -> anyhow::Result<()> {
        let t = self.tenant(tenant)?;
        let id = store::emit(&self.redis, &t.stream, &t.name, NETWORK, d, self.cfg.hub.as_ref()).await?;
        tracing::info!(tenant = %t.name, stream_id = %id, asset = %d.asset, to = %d.to, amount_raw = %d.amount_raw, txid = %d.txid, log_index = d.log_index, source, "deposit emitted");
        let now = store::now_ms();
        self.last_event_at.store(now, Ordering::Relaxed);
        let _ = store::set_last_event_at(&self.redis, NETWORK, now).await;
        let _ = store::touch_recent(&self.redis, NETWORK, &d.to).await;
        Ok(())
    }
    async fn mark_seen(&self, d: &Deposit, tenant: usize) -> anyhow::Result<()> {
        store::mark_seen(&self.redis, NETWORK, self.tenant(tenant)?.seen_ns(), &d.txid, d.log_index).await
    }
}

impl detect::Fetch for App {
    async fn transaction(&self, sig: &str) -> Result<Option<Value>, RpcError> {
        match &self.rpc {
            Some(rpc) => rpc.transaction(sig).await,
            None => Err(RpcError::Transport(anyhow::anyhow!("no RPC endpoint configured"))),
        }
    }
}

impl detect::Walker for App {
    async fn signatures(&self, target: &str, before: Option<&str>, until: Option<&str>, limit: usize) -> anyhow::Result<Vec<SigInfo>> {
        let rpc = self.rpc.as_ref().context("no RPC endpoint configured")?;
        Ok(rpc.signatures(target, before, until, limit).await?)
    }
    async fn decode(&self, sig: &str) -> anyhow::Result<Decoded> {
        if self.decoded.contains(sig) {
            return Ok(Decoded::Done { emitted: 0 });
        }
        let r = detect::decode_signature(self, self, sig, "backfill").await?;
        if matches!(r, Decoded::Done { .. }) {
            self.decoded.insert(sig);
        }
        Ok(r)
    }
    async fn cursor(&self, target: &str) -> anyhow::Result<Option<String>> {
        store::get_cursor(&self.redis, NETWORK, target).await
    }
    async fn set_cursor(&self, target: &str, sig: &str) -> anyhow::Result<()> {
        store::set_cursor(&self.redis, NETWORK, target, sig).await
    }
    async fn walk(&self, target: &str) -> anyhow::Result<Option<Walk>> {
        store::get_walk(&self.redis, NETWORK, target).await
    }
    async fn set_walk(&self, target: &str, w: &Walk) -> anyhow::Result<()> {
        store::set_walk(&self.redis, NETWORK, target, w).await
    }
    async fn clear_walk(&self, target: &str) -> anyhow::Result<()> {
        store::clear_walk(&self.redis, NETWORK, target).await
    }
    async fn bump_failure(&self, sig: &str) -> anyhow::Result<u32> {
        store::bump_failure(&self.redis, NETWORK, sig).await
    }
    async fn record_skipped(&self, target: &str, sig: &str, reason: &str) -> anyhow::Result<()> {
        store::record_skipped(&self.redis, NETWORK, target, sig, reason).await
    }
}

// ── registry loading ───────────────────────────────────────────────────────────────────

/// Merge one batch of a tenant's SQL rows (first column; `None` = not text) into the shared
/// registry under the tenant's owner bit. Returns (invalid rows, addresses new for this tenant).
fn merge_rows(reg: &Registry, idx: usize, rows: impl IntoIterator<Item = Option<String>>) -> (usize, Vec<String>) {
    let mut invalid = 0;
    let mut batch: Vec<String> = Vec::new();
    for r in rows {
        match r {
            Some(a) if rpc::is_valid_pubkey(a.trim()) => batch.push(a.trim().to_string()),
            _ => invalid += 1,
        }
    }
    (invalid, reg.load_deposits(batch.iter().map(String::as_str), idx))
}

/// Load tenant `idx` (cold-load and every reload): its deposits SQL, then its service-wallet SQL
/// if it has one. The result is the deposit load's alone: a service-wallet failure is logged and
/// changes neither it nor the tenant's `loaded` state.
async fn load_tenant(app: &Arc<App>, idx: usize) -> anyhow::Result<(usize, usize, Vec<String>)> {
    let deposits = load_deposits(app, idx).await;
    if let Ok(t) = app.tenant(idx) {
        if let Some(r) = load_services(&app.registry, t).await {
            after_watch(app, &r).await;
        }
    }
    deposits
}

/// Run tenant `idx`'s SQL on its own Postgres and merge the rows into the registry. Returns
/// (rows, invalid, addresses new for this tenant). Merge-only: an error leaves the set as it is.
async fn load_deposits(app: &Arc<App>, idx: usize) -> anyhow::Result<(usize, usize, Vec<String>)> {
    let t = app.tenant(idx)?;
    let rows = sqlx::query(&t.sql).fetch_all(&t.pg).await.context("tenant SQL")?;
    let total = rows.len();
    let mut invalid = 0;
    let mut fresh = Vec::new();
    // one registry lock per 10k rows (1M rows at every reload)
    for chunk in rows.chunks(10_000) {
        let (bad, new) = merge_rows(&app.registry, idx, chunk.iter().map(|r| r.try_get::<String, _>(0).ok()));
        invalid += bad;
        fresh.extend(new);
    }
    drop(rows);
    t.loaded.store(true, Ordering::Relaxed);
    if !fresh.is_empty() {
        app.decoded.clear();
        app.sync_kick.notify_one();
    }
    Ok((total, invalid, fresh))
}

/// A tenant's service-wallet rows sorted into the `/watch` service groups.
#[derive(Debug, Default, PartialEq)]
struct ServiceRows {
    /// Treasury, hotwallet, gaswallet (in `Group::ALL` order) with their valid addresses.
    work: Vec<(Group, Vec<String>)>,
    /// Rows whose type is none of the three (or not text): skipped.
    other_type: usize,
    /// Rows of a known type whose address is not a base58 pubkey (or not text): skipped.
    invalid: usize,
}

/// `treasury` / `hotwallet` / `gaswallet`, case-insensitive; anything else is not a service group.
fn service_group(ty: &str) -> Option<Group> {
    Group::ALL[1..].iter().copied().find(|g| g.as_str().eq_ignore_ascii_case(ty.trim()))
}

/// Sort (type, address) rows (`None` = NULL or not text) into the service groups.
fn service_rows(rows: impl IntoIterator<Item = (Option<String>, Option<String>)>) -> ServiceRows {
    let mut out = ServiceRows { work: Group::ALL[1..].iter().map(|g| (*g, Vec::new())).collect(), ..Default::default() };
    for (ty, addr) in rows {
        let Some(g) = ty.as_deref().and_then(service_group) else {
            out.other_type += 1;
            continue;
        };
        match addr.map(|a| a.trim().to_string()).filter(|a| rpc::is_valid_pubkey(a)) {
            Some(a) => {
                if let Some((_, v)) = out.work.iter_mut().find(|(wg, _)| *wg == g) {
                    v.push(a);
                }
            }
            None => out.invalid += 1,
        }
    }
    out
}

/// Run tenant `t`'s service-wallet SQL (column 1 type, column 2 address) and merge the rows into
/// its service groups exactly as a `/watch` push of them would (`apply_watch`; the caller runs
/// `after_watch` on the result: recent marks, webhook sync). Merge-only: a wallet that left the
/// table stays watched until `DELETE /watch/:address` or a restart. Returns None without a
/// service SQL or when it failed (logged; the service groups are left as they are).
async fn load_services(reg: &Registry, t: &Tenant) -> Option<Applied> {
    let sql = t.service_sql.as_deref()?;
    let rows = match tokio::time::timeout(SERVICE_SQL_TIMEOUT, sqlx::query(sql).fetch_all(&t.pg)).await {
        Ok(Ok(rows)) => rows,
        Ok(Err(e)) => {
            tracing::warn!(tenant = %t.name, "service-wallet SQL failed ({e:#}) — service groups unchanged");
            return None;
        }
        Err(_) => {
            tracing::warn!(tenant = %t.name, timeout_s = SERVICE_SQL_TIMEOUT.as_secs(), "service-wallet SQL timed out — service groups unchanged");
            return None;
        }
    };
    let total = rows.len();
    let s = service_rows(rows.iter().map(|r| (r.try_get::<String, _>(0).ok(), r.try_get::<String, _>(1).ok())));
    drop(rows);
    let r = apply_watch(reg, t.idx, &s.work);
    let (new_treasury, new_hotwallet, new_gaswallet) = (r.added[1], r.added[2], r.added[3]);
    let (other_type, invalid) = (s.other_type, s.invalid + r.invalid as usize);
    if other_type + invalid > 0 {
        tracing::warn!(tenant = %t.name, rows = total, new_treasury, new_hotwallet, new_gaswallet, other_type, invalid, "service wallets loaded; rows skipped (type not treasury|hotwallet|gaswallet, or not a base58 address)");
    } else {
        tracing::info!(tenant = %t.name, rows = total, new_treasury, new_hotwallet, new_gaswallet, "service wallets loaded");
    }
    Some(r)
}

/// A reload of one tenant: the load, then its new addresses are marked recent (walked next pass).
async fn reload_tenant(app: &Arc<App>, idx: usize) -> anyhow::Result<(usize, usize, usize)> {
    let (rows, invalid, fresh) = load_tenant(app, idx).await?;
    for a in &fresh {
        let _ = store::touch_recent(&app.redis, NETWORK, a).await;
    }
    Ok((rows, invalid, fresh.len()))
}

async fn reload_loop(app: Arc<App>) {
    if app.cfg.reload_interval.is_zero() || app.tenants.is_empty() {
        return;
    }
    let mut tick = tokio::time::interval(app.cfg.reload_interval);
    tick.tick().await;
    loop {
        tick.tick().await;
        for t in &app.tenants {
            match reload_tenant(&app, t.idx).await {
                Ok((rows, invalid, new)) => tracing::info!(tenant = %t.name, rows, invalid, new, watched = app.registry.len(), "watched-set reload"),
                Err(e) => tracing::warn!(tenant = %t.name, "reload failed ({e:#}) — keeping the current set"),
            }
        }
    }
}

// ── provider sync (Helius webhook address list) ───────────────────────────────────────

/// One Helius sync (see `shards.rs`): runs every 60 s and whenever addresses are added; new
/// addresses go out in one batch per HELIUS_WEBHOOK_MIN_INTERVAL_MS, one PUT per touched shard.
async fn provider_sync(app: &Arc<App>) -> anyhow::Result<()> {
    if !app.webhook_on {
        return Ok(());
    }
    app.sharder.sync(&app.registry, &app.helius, &**app, store::now_ms()).await?;
    Ok(())
}

impl shards::Store for App {
    async fn members(&self, shard: usize) -> anyhow::Result<Vec<String>> {
        store::shard_members(&self.redis, NETWORK, shard).await
    }
    async fn assign(&self, shard: usize, addresses: &[String]) -> anyhow::Result<()> {
        store::shard_assign(&self.redis, NETWORK, shard, addresses).await
    }
    async fn last_batch_at(&self) -> anyhow::Result<Option<i64>> {
        store::get_last_batch_at(&self.redis, NETWORK).await
    }
    async fn set_last_batch_at(&self, ms: i64) -> anyhow::Result<()> {
        store::set_last_batch_at(&self.redis, NETWORK, ms).await
    }
    async fn forget_legacy(&self) -> anyhow::Result<()> {
        store::drop_legacy_subscribed(&self.redis, NETWORK).await
    }
}

async fn provider_sync_loop(app: Arc<App>) {
    loop {
        tokio::select! {
            _ = app.sync_kick.notified() => { tokio::time::sleep(Duration::from_millis(500)).await; }
            _ = tokio::time::sleep(RECONCILE_EVERY) => {}
        }
        if let Err(e) = provider_sync(&app).await {
            tracing::warn!("helius provider sync failed: {e:#}");
        }
    }
}

// ── webhook worker: signatures → finalized re-fetch → the shared decoder ───────────────

type RetryHeap = BinaryHeap<Reverse<(Instant, usize, String)>>;

async fn hook_worker(app: Arc<App>, mut rx: mpsc::Receiver<String>) {
    let mut retry: RetryHeap = BinaryHeap::new();
    loop {
        let due = retry.peek().map(|Reverse((t, _, _))| *t);
        tokio::select! {
            m = rx.recv() => match m {
                Some(sig) => hook_decode(&app, sig, 0, &mut retry).await,
                None => return,
            },
            _ = async {
                match due {
                    Some(t) => tokio::time::sleep_until(t).await,
                    None => std::future::pending().await,
                }
            } => {
                while retry.peek().is_some_and(|Reverse((t, _, _))| *t <= Instant::now()) {
                    let Reverse((_, attempt, sig)) = retry.pop().unwrap();
                    hook_decode(&app, sig, attempt, &mut retry).await;
                }
            }
        }
    }
}

async fn hook_decode(app: &Arc<App>, sig: String, attempt: usize, retry: &mut RetryHeap) {
    let why = match detect::decode_signature(&**app, &**app, &sig, "webhook").await {
        Ok(Decoded::Done { emitted }) => {
            tracing::debug!(signature = %sig, emitted, "webhook signature decoded");
            app.decoded.insert(&sig);
            return;
        }
        Ok(Decoded::Unavailable(why)) => why,
        Err(e) => format!("{e:#}"),
    };
    match HOOK_RETRY_SECS.get(attempt) {
        Some(secs) if retry.len() < HOOK_RETRY_CAP => {
            tracing::debug!(signature = %sig, attempt, "webhook signature not decodable yet ({why}) — retry in {secs}s");
            retry.push(Reverse((Instant::now() + Duration::from_secs(*secs), attempt + 1, sig)));
        }
        _ => tracing::info!(signature = %sig, attempts = attempt + 1, "webhook signature still not decodable ({why}) — left to the backfill"),
    }
}

// ── backfill ───────────────────────────────────────────────────────────────────────────

#[derive(Default)]
struct PassStats {
    emitted: usize,
    decoded: usize,
    skipped: usize,
    partial: usize,
    failed: usize,
}

/// Every pass walks at most `BACKFILL_MAX_ADDRESSES` "recent" + `BACKFILL_SWEEP_ADDRESSES` swept
/// addresses (3 targets each: the owner, its USDC and USDT ATAs), however large the watched set:
///  1. recent, first: watched addresses no webhook covers yet (new since the last edit batch, or
///     their shard is being recreated) — only with the webhook on and the shards resolved;
///     round-robin if there are more than the cap;
///  2. recent, then: addresses added or active in the last `BACKFILL_RECENT_HOURS`, newest first;
///  3. the sweep: the next ones of the rest of the watched set, round-robin, so every address is
///     re-walked on a bounded schedule.
async fn backfill_loop(app: Arc<App>) {
    if app.cfg.backfill_interval.is_zero() || app.rpc.is_none() {
        return;
    }
    let mut tick = tokio::time::interval(app.cfg.backfill_interval);
    tick.set_missed_tick_behavior(tokio::time::MissedTickBehavior::Delay);
    loop {
        tick.tick().await;
        let started = Instant::now();
        let (recent, unconfirmed) = recent_for_pass(&app).await;
        let sweep = next_sweep(&app, &recent).await;
        let (sig0, tx0) = rpc_calls(&app);
        let mut st = PassStats::default();
        for a in recent.iter().chain(sweep.iter()) {
            if app.registry.contains(a) {
                backfill_address(&app, a, &mut st).await;
            }
        }
        let (sig1, tx1) = rpc_calls(&app);
        let now = store::now_ms();
        app.last_pass_at.store(now, Ordering::Relaxed);
        *app.last_pass.lock().unwrap() = json!({
            "at": now,
            "duration_ms": started.elapsed().as_millis() as u64,
            "addresses": recent.len() + sweep.len(),
            "unconfirmed": unconfirmed,
            "recent": recent.len(),
            "swept": sweep.len(),
            "get_signatures_calls": sig1 - sig0,
            // includes the webhook worker's re-fetches during the pass
            "get_transaction_calls": tx1 - tx0,
            "decoded": st.decoded,
            "emitted": st.emitted,
            "partial": st.partial,
            "failed": st.failed,
            "skipped": st.skipped,
        });
        tracing::info!(
            recent = recent.len(),
            unconfirmed,
            swept = sweep.len(),
            watched = app.registry.len(),
            sig_calls = sig1 - sig0,
            tx_calls = tx1 - tx0,
            decoded = st.decoded,
            emitted = st.emitted,
            partial = st.partial,
            failed = st.failed,
            skipped = st.skipped,
            secs = started.elapsed().as_secs(),
            "backfill pass"
        );
    }
}

/// (getSignaturesForAddress, getTransaction) calls made by this process.
fn rpc_calls(app: &App) -> (u64, u64) {
    app.rpc.as_ref().map_or((0, 0), |r| (r.calls.signatures.load(Ordering::Relaxed), r.calls.transactions.load(Ordering::Relaxed)))
}

/// The "recent" share of a pass, at most `backfill_max`: unconfirmed first, then the recent ZSET.
/// Returns it and how many of it are unconfirmed.
async fn recent_for_pass(app: &Arc<App>) -> (Vec<String>, usize) {
    let cap = app.cfg.backfill_max;
    let mut out: Vec<String> = Vec::new();
    if app.webhook_on && app.sharder.resolved() && cap > 0 {
        let pos = app.unconfirmed_pos.lock().unwrap().clone();
        out = app.registry.unconfirmed(pos.as_deref(), cap);
        if let Some(last) = out.last() {
            *app.unconfirmed_pos.lock().unwrap() = Some(last.clone());
        }
    }
    let unconfirmed = out.len();
    if out.len() < cap {
        match store::recent_addresses(&app.redis, NETWORK, app.cfg.backfill_recent_ms, cap).await {
            Ok(list) => {
                let mut have: HashSet<String> = out.iter().cloned().collect();
                for a in list {
                    if out.len() >= cap {
                        break;
                    }
                    if app.registry.contains(&a) && have.insert(a.clone()) {
                        out.push(a);
                    }
                }
            }
            Err(e) => tracing::warn!("backfill: recent set unavailable: {e}"),
        }
    }
    (out, unconfirmed)
}

async fn next_sweep(app: &Arc<App>, recent: &[String]) -> Vec<String> {
    if app.cfg.backfill_sweep == 0 {
        return Vec::new();
    }
    let pos = match store::get_sweep_pos(&app.redis, NETWORK).await {
        Ok(p) => p,
        Err(e) => {
            tracing::warn!("backfill: sweep position unavailable: {e}");
            return Vec::new();
        }
    };
    let skip: HashSet<String> = recent.iter().cloned().collect();
    let slice = app.registry.sweep(pos.as_deref(), app.cfg.backfill_sweep, &skip);
    if let Some(last) = slice.last() {
        if let Err(e) = store::set_sweep_pos(&app.redis, NETWORK, last).await {
            tracing::warn!("backfill: sweep position not saved: {e}");
        }
    }
    slice
}

/// Walk one owner: its own signatures + its USDC/USDT associated token accounts (a token transfer
/// into an existing ATA does not list the owner).
async fn backfill_address(app: &Arc<App>, owner: &str, st: &mut PassStats) {
    let mut targets = vec![owner.to_string()];
    for mint in [rpc::USDC_MINT, rpc::USDT_MINT] {
        match rpc::derive_ata(owner, mint) {
            Some(ata) => targets.push(ata),
            None => tracing::warn!(owner, mint, "ATA derivation failed — token backfill skipped"),
        }
    }
    for target in &targets {
        match detect::walk_target(&**app, target, &app.walk_limits).await {
            Ok(r) => {
                st.emitted += r.emitted;
                st.decoded += r.decoded;
                st.skipped += r.skipped;
                if !r.complete {
                    st.partial += 1;
                    tracing::info!(owner, target = %target, decoded = r.decoded, "backfill walk continues next pass (budget)");
                }
            }
            Err(e) => {
                st.failed += 1;
                tracing::warn!(owner, target = %target, "backfill walk stopped: {e:#}");
            }
        }
    }
}

// ── HTTP ───────────────────────────────────────────────────────────────────────────────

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

/// Admin-only routes (`/reload`): the response to return when refused.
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
fn watch_target(app: &App, headers: &HeaderMap, peer: IpAddr, q: &TenantQuery) -> Result<usize, Response> {
    let access = guard(app, headers, peer, auth::Route::Watch)?;
    let names: Vec<&str> = app.tenants.iter().map(|t| t.name.as_str()).collect();
    match auth::scope(access, q.tenant(), &names) {
        Ok(Some(idx)) => Ok(idx),
        Ok(None) => resolve(app, q),
        Err(_) => Err(forbidden()),
    }
}

async fn health(State(app): State<Arc<App>>, headers: HeaderMap) -> Response {
    match open_guard(&app, &headers) {
        Some(deny) => deny,
        None => "ok".into_response(),
    }
}

#[derive(Deserialize)]
struct TenantQuery {
    #[serde(default)]
    name: Option<String>,
    /// Alias of `name` (the payments reconciler uses `?tenant=`).
    #[serde(default)]
    tenant: Option<String>,
}

impl TenantQuery {
    fn tenant(&self) -> Option<&str> {
        self.name.as_deref().or(self.tenant.as_deref())
    }
}

/// The tenant a registry call is for: `?name=` (case-insensitive), absent → the default tenant.
/// 400 with no tenants configured, 404 for an unknown name. The `Err` is the ready response.
#[allow(clippy::result_large_err)]
fn resolve_tenant(tenants: &[Tenant], default_idx: usize, name: Option<&str>) -> Result<usize, Response> {
    if tenants.is_empty() {
        return Err(reply(StatusCode::BAD_REQUEST, json!({"error": "no tenants configured — set TENANT_IDS + TENANT_<id>_* and restart"})));
    }
    match name {
        None => Ok(default_idx),
        Some(n) => tenants
            .iter()
            .position(|t| t.name.eq_ignore_ascii_case(n))
            .ok_or_else(|| reply(StatusCode::NOT_FOUND, json!({"error": format!("unknown tenant `{n}`")}))),
    }
}

#[allow(clippy::result_large_err)]
fn resolve(app: &App, q: &TenantQuery) -> Result<usize, Response> {
    resolve_tenant(&app.tenants, app.default_tenant_idx, q.tenant())
}

fn counts_json(reg: &Registry, idx: usize) -> Value {
    json!({
        "deposits": reg.count(idx, Group::Deposits),
        "treasury": reg.count(idx, Group::Treasury),
        "hotwallet": reg.count(idx, Group::Hotwallet),
        "gaswallet": reg.count(idx, Group::Gaswallet),
    })
}

fn tenant_json(app: &App, t: &Tenant) -> Value {
    let mut v = counts_json(&app.registry, t.idx);
    v["id"] = json!(t.id);
    v["name"] = json!(t.name);
    v["stream"] = json!(t.stream);
    v["loaded"] = json!(t.loaded.load(Ordering::Relaxed));
    v["default"] = json!(t.idx == app.default_tenant_idx);
    v
}

/// `?name=` selects the tenant of the top-level `tenant` / `stream` / `counts` (default tenant
/// without it); `tenants` lists them all. Not gated (health monitoring reads it).
async fn status(State(app): State<Arc<App>>, headers: HeaderMap, Query(q): Query<TenantQuery>) -> Response {
    if let Some(deny) = open_guard(&app, &headers) {
        return deny;
    }
    let selected = match (app.tenants.is_empty(), q.tenant()) {
        (true, None) => None,
        _ => match resolve(&app, &q) {
            Ok(i) => Some(&app.tenants[i]),
            Err(r) => return r,
        },
    };
    let last = app.last_event_at.load(Ordering::Relaxed);
    let pass = app.last_pass_at.load(Ordering::Relaxed);
    let (sig, tx) = rpc_calls(&app);
    let events: BTreeMap<usize, u64> = app.hook_events.lock().unwrap().clone();
    let events_total: u64 = events.values().sum();
    let edits = app.sharder.state().edits;
    let (webhooks, unconfirmed, subscribed) = if app.webhook_on {
        let counts = app.registry.shard_counts();
        (app.sharder.status(&app.registry), Value::from(app.registry.unconfirmed_count()), Value::from(counts.iter().map(|c| c.confirmed).sum::<usize>()))
    } else {
        (Value::Null, Value::Null, Value::Null)
    };
    reply(
        StatusCode::OK,
        json!({
            "network": NETWORK,
            "tenant": selected.map(|t| t.name.as_str()),
            "stream": selected.map(|t| t.stream.as_str()),
            "counts": selected.map(|t| counts_json(&app.registry, t.idx)),
            "tenants": app.tenants.iter().map(|t| tenant_json(&app, t)).collect::<Vec<_>>(),
            // distinct addresses over all tenants
            "watched": app.registry.len(),
            "collisions": app.registry.collisions(),
            "provider": {
                "name": "helius",
                "enabled": app.webhook_on,
                // addresses the provider holds (all shards)
                "subscribed": subscribed,
                // watched addresses no webhook covers yet (walked by the backfill as recent)
                "unconfirmed": unconfirmed,
                "rpc_backfill": app.rpc.is_some(),
                "rpc_pace_ms": app.rpc.as_ref().map(|r| r.pace.as_millis() as u64),
                "webhooks": webhooks,
            },
            "backfill": {
                "interval_ms": app.cfg.backfill_interval.as_millis() as u64,
                "recent_hours": app.cfg.backfill_recent_ms / 3_600_000,
                "recent_per_pass": app.cfg.backfill_max,
                "sweep_per_pass": app.cfg.backfill_sweep,
                // each address = 3 targets (owner + USDC ATA + USDT ATA), ≥ 1 getSignaturesForAddress each
                "targets_per_address": 3,
                "since_ms": app.cfg.backfill_since_ms,
                "last_pass_at": if pass > 0 { Value::from(pass) } else { Value::Null },
                "last_pass": *app.last_pass.lock().unwrap(),
                "skipped_signatures": store::skipped_count(&app.redis, NETWORK).await,
            },
            // Helius credits spent by this process (since its start), all tenants together
            "credits": {
                "webhook_edits": edits * shards::CREDITS_PER_EDIT,
                "webhook_events": events_total,
                "webhook_events_by_shard": events,
                "get_signatures_for_address": sig,
                "get_transaction": tx,
                "total": edits * shards::CREDITS_PER_EDIT + events_total + sig + tx,
            },
            "last_event_at": if last > 0 { Value::from(last) } else { Value::Null },
        }),
    )
}

/// Grouped registration, as tron-indexer: a legacy single `address` (→ deposits) and/or per-group
/// arrays. Deposit addresses are unique across tenants; service wallets may be shared.
#[derive(Deserialize, Default)]
struct WatchReq {
    #[serde(default)]
    address: Option<String>,
    /// Accepted for compatibility; the registry is address-only.
    #[serde(default)]
    #[allow(dead_code)]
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

#[derive(Deserialize)]
struct BulkReq {
    addresses: Vec<String>,
}

/// What a grouped push did, per group in `Group::ALL` order.
#[derive(Debug, Default, PartialEq)]
struct Applied {
    added: [u64; 4],
    rejected: [u64; 4],
    invalid: u64,
    /// Valid addresses now watched by this tenant (added or already there): marked recent.
    accepted: Vec<String>,
    /// Something became watched by this tenant.
    fresh: bool,
}

/// Apply a grouped push for tenant `idx` to the shared registry (no I/O).
fn apply_watch(reg: &Registry, idx: usize, work: &[(Group, Vec<String>)]) -> Applied {
    let mut r = Applied::default();
    for (group, addrs) in work {
        let gi = Group::ALL.iter().position(|g| g == group).unwrap_or(0);
        for a in addrs {
            let a = a.trim();
            match reg.watch(a, idx, *group) {
                Watch::Added => {
                    r.added[gi] += 1;
                    r.fresh = true;
                    r.accepted.push(a.to_string());
                }
                Watch::Duplicate => r.accepted.push(a.to_string()),
                Watch::RejectedCrossTenant(owner) => {
                    r.rejected[gi] += 1;
                    tracing::warn!(address = %a, group = group.as_str(), owner_tenant_idx = owner, "watch rejected: deposit address already owned by a different tenant");
                }
                Watch::Invalid => r.invalid += 1,
            }
        }
    }
    r
}

/// After a push: every accepted address is (re)marked recent — the api re-watches an address
/// whenever its owner opens the deposit screen, which keeps the backfill focused on live
/// depositors — and new ones reach the webhooks and may be re-decoded for this tenant.
async fn after_watch(app: &Arc<App>, r: &Applied) {
    for a in &r.accepted {
        let _ = store::touch_recent(&app.redis, NETWORK, a).await;
    }
    if r.fresh {
        app.decoded.clear();
        app.sync_kick.notify_one();
    }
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
    let idx = match watch_target(&app, &headers, peer.ip(), &q) {
        Ok(i) => i,
        Err(r) => return r,
    };
    let mut deposits = req.deposits;
    deposits.extend(req.address);
    let work = [(Group::Deposits, deposits), (Group::Treasury, req.treasury), (Group::Hotwallet, req.hotwallet), (Group::Gaswallet, req.gaswallet)];
    if work.iter().map(|(_, v)| v.len()).sum::<usize>() > MAX_BULK {
        return reply(StatusCode::BAD_REQUEST, json!({"error": format!("too many addresses (max {MAX_BULK})")}));
    }
    let r = apply_watch(&app.registry, idx, &work);
    after_watch(&app, &r).await;
    reply(
        StatusCode::OK,
        json!({
            "tenant": app.tenants[idx].name,
            "added": groups_json(&r.added),
            "rejected": groups_json(&r.rejected),
            "invalid": r.invalid,
            "counts": counts_json(&app.registry, idx),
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
    let idx = match watch_target(&app, &headers, peer.ip(), &q) {
        Ok(i) => i,
        Err(r) => return r,
    };
    if req.addresses.len() > MAX_BULK {
        return reply(StatusCode::BAD_REQUEST, json!({"error": format!("too many addresses (max {MAX_BULK})")}));
    }
    let r = apply_watch(&app.registry, idx, &[(Group::Deposits, req.addresses)]);
    after_watch(&app, &r).await;
    reply(
        StatusCode::OK,
        json!({"tenant": app.tenants[idx].name, "added": r.added[0], "rejected": r.rejected[0], "invalid": r.invalid, "watched": app.registry.len()}),
    )
}

/// Per-group counts of one tenant — the payments reconciler compares them with its own DB.
async fn watch_count(State(app): State<Arc<App>>, ConnectInfo(peer): ConnectInfo<SocketAddr>, headers: HeaderMap, Query(q): Query<TenantQuery>) -> Response {
    let idx = match watch_target(&app, &headers, peer.ip(), &q) {
        Ok(i) => i,
        Err(r) => return r,
    };
    let mut body = counts_json(&app.registry, idx);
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
    let idx = match watch_target(&app, &headers, peer.ip(), &q) {
        Ok(i) => i,
        Err(r) => return r,
    };
    if !rpc::is_valid_pubkey(address.trim()) {
        return reply(StatusCode::BAD_REQUEST, json!({"error": "invalid Solana address"}));
    }
    // This tenant's ownership only (other tenants keep theirs). Its webhook shard keeps it (and its
    // slot) for good — harmless: a `to` nobody watches is dropped at emit time. See shards.rs.
    let removed = app.registry.unwatch(address.trim(), idx);
    reply(StatusCode::OK, json!({"tenant": app.tenants[idx].name, "removed": removed, "watched": app.registry.len()}))
}

/// Re-run the SQL and merge it into the live set: `?name=` that tenant (503 when its DB fails),
/// absent every tenant (503 only when all of them failed).
async fn reload(State(app): State<Arc<App>>, ConnectInfo(peer): ConnectInfo<SocketAddr>, headers: HeaderMap, Query(q): Query<TenantQuery>) -> Response {
    if let Some(r) = admin_guard(&app, &headers, peer.ip()) {
        return r;
    }
    let targets: Vec<usize> = match q.tenant() {
        Some(_) => match resolve(&app, &q) {
            Ok(i) => vec![i],
            Err(r) => return r,
        },
        None => (0..app.tenants.len()).collect(),
    };
    let (mut rows, mut new, mut failed) = (0usize, 0usize, 0usize);
    let mut per = Vec::new();
    for idx in &targets {
        let name = &app.tenants[*idx].name;
        match reload_tenant(&app, *idx).await {
            Ok((r, _invalid, n)) => {
                rows += r;
                new += n;
                per.push(json!({"tenant": name, "rows": r, "new": n}));
            }
            Err(e) => {
                failed += 1;
                per.push(json!({"tenant": name, "error": format!("reload failed: {e}")}));
            }
        }
    }
    if failed > 0 && failed == targets.len() {
        let error = if targets.len() == 1 { per[0]["error"].clone() } else { json!("reload failed for every tenant") };
        return reply(StatusCode::SERVICE_UNAVAILABLE, json!({"error": error, "tenants": per}));
    }
    reply(StatusCode::OK, json!({"rows": rows, "new": new, "watched": app.registry.len(), "tenants": per}))
}

/// Helius enhanced-webhook receiver, shard 0 (`/sol/helius`, also the pre-sharding webhook).
async fn hook_helius(State(app): State<Arc<App>>, headers: HeaderMap, body: axum::body::Bytes) -> Response {
    receive(&app, 0, &headers, &body)
}

/// Shard `n` ≥ 1 (`/sol/helius/<n>`); the same secret for every shard.
async fn hook_helius_shard(State(app): State<Arc<App>>, Path(shard): Path<String>, headers: HeaderMap, body: axum::body::Bytes) -> Response {
    match shard.parse::<usize>() {
        Ok(n) if n > 0 && n.to_string() == shard => receive(&app, n, &headers, &body),
        _ => reply(StatusCode::NOT_FOUND, json!({"error": "unknown webhook shard"})),
    }
}

/// Refused (404) unless an API key, a webhook URL, a non-empty secret and an RPC endpoint are all
/// configured. Verifies `Authorization`, queues the named signatures for a finalized re-fetch and
/// answers 200 at once; the payload body is not trusted.
fn receive(app: &App, shard: usize, headers: &HeaderMap, body: &[u8]) -> Response {
    if !app.webhook_on {
        return reply(
            StatusCode::NOT_FOUND,
            json!({"error": "webhook receiver disabled: needs HELIUS_API_KEY, HELIUS_WEBHOOK_URL, a non-empty HELIUS_WEBHOOK_SECRET and an RPC endpoint"}),
        );
    }
    let presented = headers.get("authorization").and_then(|h| h.to_str().ok()).unwrap_or("");
    if !ct_eq(presented, &app.cfg.helius_webhook_secret) {
        return reply(StatusCode::UNAUTHORIZED, json!({"error": "bad webhook secret"}));
    }
    let payload: Value = match serde_json::from_slice(body) {
        Ok(v) => v,
        Err(e) => return reply(StatusCode::BAD_REQUEST, json!({"error": format!("invalid json: {e}")})),
    };
    let (sigs, rejected) = helius::webhook_signatures(&payload);
    *app.hook_events.lock().unwrap().entry(shard).or_default() += (sigs.len() + rejected) as u64;
    let (mut queued, mut dropped) = (0, 0);
    for sig in sigs {
        match app.hook_tx.try_send(sig) {
            Ok(()) => queued += 1,
            Err(_) => dropped += 1,
        }
    }
    if dropped > 0 {
        tracing::warn!(dropped, "helius receiver queue full — dropped signatures (the backfill will find them)");
    }
    reply(StatusCode::OK, json!({"queued": queued, "dropped": dropped, "rejected": rejected}))
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::registry::tests::addrs;
    use axum::http::Uri;

    fn tenant(id: u32, idx: usize, name: &str) -> Tenant {
        Tenant {
            id,
            idx,
            name: name.into(),
            sql: config::DEFAULT_SQL.into(),
            service_sql: None,
            stream: format!("solana:deposits:{name}"),
            pg: sqlx::postgres::PgPoolOptions::new().connect_lazy("postgresql://u:p@127.0.0.1:1/db").unwrap(),
            loaded: AtomicBool::new(false),
        }
    }

    /// The tenant index a registry request URI is routed to (the handlers' first step).
    fn route(tenants: &[Tenant], default_idx: usize, uri: &str) -> Result<usize, StatusCode> {
        let q: Query<TenantQuery> = Query::try_from_uri(&uri.parse::<Uri>().unwrap()).unwrap();
        resolve_tenant(tenants, default_idx, q.tenant()).map_err(|r| r.status())
    }

    #[tokio::test]
    async fn watch_is_routed_by_name_into_the_shared_registry() {
        let tenants = vec![tenant(0, 0, "zenith"), tenant(1, 1, "other")];
        let reg = Registry::default();
        let a = addrs(4);
        // no ?name= → the default tenant
        let idx = route(&tenants, 0, "/watch").unwrap();
        assert_eq!(idx, 0);
        let r = apply_watch(&reg, idx, &[(Group::Deposits, vec![a[0].clone(), format!(" {} ", a[1]), "junk".into()])]);
        assert_eq!((r.added, r.invalid, r.fresh), ([2, 0, 0, 0], 1, true));
        assert_eq!(r.accepted, vec![a[0].clone(), a[1].clone()]);
        // ?name= (case-insensitive) and its ?tenant= alias
        assert_eq!(route(&tenants, 0, "/watch?name=OTHER").unwrap(), 1);
        assert_eq!(route(&tenants, 0, "/watch?tenant=other").unwrap(), 1);
        let r = apply_watch(&reg, 1, &[(Group::Deposits, vec![a[2].clone()]), (Group::Gaswallet, vec![a[3].clone()])]);
        assert_eq!((r.added, r.rejected), ([1, 0, 0, 1], [0; 4]));
        assert_eq!(reg.owners(&a[0]), 0b01);
        assert_eq!(reg.owners(&a[2]), 0b10);
        // tenant 1 cannot take tenant 0's deposit address; a shared gas wallet is fine
        let r = apply_watch(&reg, 1, &[(Group::Deposits, vec![a[0].clone()])]);
        assert_eq!((r.added, r.rejected, r.fresh), ([0; 4], [1, 0, 0, 0], false));
        assert!(r.accepted.is_empty(), "a rejected address is not marked recent for the wrong tenant");
        assert_eq!(reg.owners(&a[0]), 0b01);
        let r = apply_watch(&reg, 0, &[(Group::Gaswallet, vec![a[3].clone()])]);
        assert_eq!(r.added, [0, 0, 0, 1]);
        assert_eq!(reg.owners(&a[3]), 0b11);
        // a re-push is a no-op that still marks the addresses recent
        let r = apply_watch(&reg, 0, &[(Group::Deposits, vec![a[0].clone()])]);
        assert_eq!((r.added, r.fresh, r.accepted.len()), ([0; 4], false, 1));
        assert_eq!((reg.count(0, Group::Deposits), reg.count(1, Group::Deposits), reg.count(1, Group::Gaswallet)), (2, 1, 1));
        // unknown tenant → 404; no tenants at all → 400; a non-zero default tenant is honoured
        assert_eq!(route(&tenants, 0, "/watch?name=nope"), Err(StatusCode::NOT_FOUND));
        assert_eq!(route(&[], 0, "/watch"), Err(StatusCode::BAD_REQUEST));
        assert_eq!(route(&tenants, 1, "/reload"), Ok(1));
    }

    #[test]
    fn each_tenants_sql_rows_load_into_the_shared_registry() {
        let reg = Registry::default();
        let a = addrs(4);
        let rows = |v: &[&str]| v.iter().map(|s| Some(s.to_string())).collect::<Vec<_>>();
        // tenant 0's DB: two addresses, one bad row and one non-text column
        let mut t0 = rows(&[&a[0], &a[1], "not-a-pubkey"]);
        t0.push(None);
        let (invalid, fresh) = merge_rows(&reg, 0, t0);
        assert_eq!((invalid, fresh), (2, vec![a[0].clone(), a[1].clone()]));
        // tenant 1's DB, loaded into the same registry under its own bit
        let (invalid, fresh) = merge_rows(&reg, 1, rows(&[&a[2], &format!("{}\n", a[3])]));
        assert_eq!((invalid, fresh), (0, vec![a[2].clone(), a[3].clone()]));
        assert_eq!((reg.owners(&a[1]), reg.owners(&a[3])), (0b01, 0b10));
        // a reload of tenant 1 reports only its new rows; the other tenant is untouched
        let (_, fresh) = merge_rows(&reg, 1, rows(&[&a[2], &a[3]]));
        assert!(fresh.is_empty());
        assert_eq!((reg.count(0, Group::Deposits), reg.count(1, Group::Deposits), reg.len()), (2, 2, 4));
        // overlapping SQL is trusted but counted (the tron-indexer rule)
        let (_, fresh) = merge_rows(&reg, 1, rows(&[&a[0]]));
        assert_eq!(fresh, vec![a[0].clone()]);
        assert_eq!((reg.owners(&a[0]), reg.collisions(), reg.len()), (0b11, 1, 4));
    }

    #[test]
    fn service_rows_sort_into_the_service_groups() {
        let a = addrs(4);
        let row = |t: Option<&str>, ad: Option<&str>| (t.map(str::to_string), ad.map(str::to_string));
        let s = service_rows([
            row(Some("treasury"), Some(&a[0])),
            row(Some(" HotWallet "), Some(&format!(" {}\n", a[1]))),
            row(Some("GASWALLET"), Some(&a[2])),
            row(Some("gaswallet"), Some(&a[3])),
            // other types (deposits included: those come from the deposits SQL only), NULL type
            row(Some("deposits"), Some(&a[0])),
            row(Some("cold"), Some(&a[0])),
            row(None, Some(&a[0])),
            // a known type with a bad or NULL address
            row(Some("treasury"), Some("not-a-pubkey")),
            row(Some("hotwallet"), None),
        ]);
        assert_eq!(
            s,
            ServiceRows {
                work: vec![(Group::Treasury, vec![a[0].clone()]), (Group::Hotwallet, vec![a[1].clone()]), (Group::Gaswallet, vec![a[2].clone(), a[3].clone()])],
                other_type: 3,
                invalid: 2,
            }
        );
        assert_eq!(service_rows([]).work.iter().map(|(_, v)| v.len()).sum::<usize>(), 0);
    }

    #[test]
    fn service_rows_merge_like_a_watch_push() {
        let reg = Registry::default();
        let a = addrs(5);
        let row = |t: &str, ad: &str| (Some(t.to_string()), Some(ad.to_string()));
        // tenant 1 owns a deposit address; tenant 0's service SQL names its own wallets
        reg.load_deposits([a[4].as_str()], 1);
        let rows = vec![row("treasury", &a[0]), row("hotwallet", &a[1]), row("gaswallet", &a[2])];
        let r = apply_watch(&reg, 0, &service_rows(rows.clone()).work);
        assert_eq!((r.added, r.fresh, r.accepted.len()), ([0, 1, 1, 1], true, 3));
        // /watch/count and /status read the same registry counts
        assert_eq!(counts_json(&reg, 0), json!({"deposits": 0, "treasury": 1, "hotwallet": 1, "gaswallet": 1}));
        // a reload of the same rows adds nothing but still marks them recent (as a /watch re-push)
        let r = apply_watch(&reg, 0, &service_rows(rows).work);
        assert_eq!((r.added, r.fresh, r.accepted.len()), ([0; 4], false, 3));
        // merge-only: a smaller result removes nothing
        apply_watch(&reg, 0, &service_rows([row("treasury", &a[0])]).work);
        assert_eq!(counts_json(&reg, 0), json!({"deposits": 0, "treasury": 1, "hotwallet": 1, "gaswallet": 1}));
        // a gas wallet shared with tenant 1 (as /watch allows); tenant 1's deposits are untouched
        apply_watch(&reg, 1, &service_rows([row("GasWallet", &a[2])]).work);
        assert_eq!((reg.owners(&a[2]), reg.owners(&a[4]), reg.collisions()), (0b11, 0b10, 0));
        assert_eq!(counts_json(&reg, 1), json!({"deposits": 1, "treasury": 0, "hotwallet": 0, "gaswallet": 1}));
        assert_eq!(reg.len(), 4);
    }

    #[tokio::test]
    async fn a_failing_service_sql_changes_nothing() {
        let reg = Registry::default();
        let a = addrs(1);
        reg.load_deposits([a[0].as_str()], 0);
        // no service SQL: nothing runs
        let mut t = tenant(0, 0, "zenith");
        assert!(load_services(&reg, &t).await.is_none());
        // an unreachable database: logged, the registry and the tenant's loaded state are as before
        t.service_sql = Some("SELECT \"type\", address FROM service_wallet WHERE network='solana'".into());
        t.pg = sqlx::postgres::PgPoolOptions::new().acquire_timeout(Duration::from_millis(300)).connect_lazy("postgresql://u:p@127.0.0.1:1/db").unwrap();
        t.loaded.store(true, Ordering::Relaxed);
        assert!(load_services(&reg, &t).await.is_none());
        assert!(t.loaded.load(Ordering::Relaxed));
        assert_eq!(counts_json(&reg, 0), json!({"deposits": 1, "treasury": 0, "hotwallet": 0, "gaswallet": 0}));
        assert_eq!(reg.len(), 1);
    }

    /// The service-wallet SQL against a real Postgres (the projects' `service_wallet` shape).
    /// `docker run --rm -d -p 127.0.0.1:15432:5432 -e POSTGRES_PASSWORD=t postgres:18-alpine`, then
    /// `HUB_TEST_POSTGRES_URL=postgresql://postgres:t@127.0.0.1:15432/postgres cargo test -- --ignored service_sql`
    #[tokio::test]
    #[ignore]
    async fn service_sql_against_postgres() {
        let url = std::env::var("HUB_TEST_POSTGRES_URL").expect("HUB_TEST_POSTGRES_URL");
        let pg = sqlx::postgres::PgPoolOptions::new().max_connections(1).connect(&url).await.unwrap();
        let a = addrs(3);
        sqlx::query("CREATE TEMP TABLE service_wallet (network text, \"type\" text, address text, label text)").execute(&pg).await.unwrap();
        for (net, ty, ad) in [("solana", "TREASURY", a[0].as_str()), ("solana", "gaswallet", a[1].as_str()), ("tron", "hotwallet", a[2].as_str()), ("solana", "cold", a[2].as_str()), ("solana", "hotwallet", "bad")] {
            sqlx::query("INSERT INTO service_wallet VALUES ($1, $2, $3, 'x')").bind(net).bind(ty).bind(ad).execute(&pg).await.unwrap();
        }
        let mut t = tenant(0, 0, "zenith");
        t.pg = pg;
        t.service_sql = Some("SELECT \"type\", address FROM service_wallet WHERE network='solana'".into());
        let reg = Registry::default();
        let r = load_services(&reg, &t).await.unwrap();
        assert_eq!((r.added, r.invalid), ([0, 1, 0, 1], 0));
        assert_eq!(counts_json(&reg, 0), json!({"deposits": 0, "treasury": 1, "hotwallet": 0, "gaswallet": 1}));
        // a broken query is a warning, not an error
        t.service_sql = Some("SELECT nope FROM missing_table".into());
        assert!(load_services(&reg, &t).await.is_none());
        assert_eq!(reg.len(), 2);
    }

    #[tokio::test]
    async fn markers_of_tenant_0_keep_the_pre_tenant_key() {
        assert_eq!(tenant(0, 0, "zenith").seen_ns(), None);
        assert_eq!(tenant(4, 1, "other").seen_ns(), Some("other"));
    }

    /// The pre-project-token rule: what `guard` does when no tenant has a token.
    fn registry_allowed(token: Option<&str>, presented: Option<&str>, peer: IpAddr) -> bool {
        auth::authorize(token, &[None], presented, peer, auth::Route::Admin).is_ok()
    }

    /// Where a request lands: the tenant index, or the refusal's status. `token` = X-Indexer-Token.
    fn route_as(tenants: &[Tenant], hashes: &[Option<auth::TokenHash>], uri: &str, token: Option<&str>, route: auth::Route) -> Result<usize, StatusCode> {
        let q: Query<TenantQuery> = Query::try_from_uri(&uri.parse::<Uri>().unwrap()).unwrap();
        let lan: IpAddr = "172.18.0.9".parse().unwrap();
        let deny = |d: auth::Deny| match d {
            auth::Deny::Forbidden => StatusCode::FORBIDDEN,
            auth::Deny::Unauthorized => StatusCode::UNAUTHORIZED,
        };
        let access = auth::authorize(Some("admin-tok"), hashes, token, lan, route).map_err(deny)?;
        let names: Vec<&str> = tenants.iter().map(|t| t.name.as_str()).collect();
        match auth::scope(access, q.tenant(), &names).map_err(deny)? {
            Some(idx) => Ok(idx),
            None => resolve_tenant(tenants, 0, q.tenant()).map_err(|r| r.status()),
        }
    }

    #[tokio::test]
    async fn a_project_token_is_routed_to_its_own_tenant_only() {
        use auth::Route::{Admin, Open, Watch};
        let tenants = vec![tenant(0, 0, "zenith"), tenant(1, 1, "other")];
        let hashes = [None, Some(auth::sha256("tok-other"))];
        let r = |uri: &str, tok: Option<&str>, route| route_as(&tenants, &hashes, uri, tok, route);
        let p = Some("tok-other");
        // own tenant: implicit (NOT the default tenant), ?name= and the ?tenant= alias
        assert_eq!(r("/watch", p, Watch), Ok(1));
        assert_eq!(r("/watch/count?name=OTHER", p, Watch), Ok(1));
        assert_eq!(r("/watch/bulk?tenant=other", p, Watch), Ok(1));
        // another / unknown tenant → 403; /status, /health, /reload → 403
        assert_eq!(r("/watch?tenant=zenith", p, Watch), Err(StatusCode::FORBIDDEN));
        assert_eq!(r("/watch?name=nope", p, Watch), Err(StatusCode::FORBIDDEN));
        assert_eq!(r("/status", p, Open), Err(StatusCode::FORBIDDEN));
        assert_eq!(r("/reload", p, Admin), Err(StatusCode::FORBIDDEN));
        // the admin token is unchanged: default tenant, ?name= routing (404 for unknown), every route
        let a = Some("admin-tok");
        assert_eq!(r("/watch", a, Watch), Ok(0));
        assert_eq!(r("/watch?tenant=other", a, Watch), Ok(1));
        assert_eq!(r("/watch?name=nope", a, Watch), Err(StatusCode::NOT_FOUND));
        assert_eq!(r("/reload", a, Admin), Ok(0));
        // no token: open routes stay open, the registry is 401
        assert_eq!(r("/status", None, Open), Ok(0));
        assert_eq!(r("/watch", None, Watch), Err(StatusCode::UNAUTHORIZED));
        assert_eq!(r("/watch", Some("tok-zenith"), Watch), Err(StatusCode::UNAUTHORIZED));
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
    }

    #[test]
    fn registry_with_a_token_needs_the_exact_token_even_from_loopback() {
        let lo: IpAddr = "127.0.0.1".parse().unwrap();
        let lan: IpAddr = "10.0.0.7".parse().unwrap();
        assert!(registry_allowed(Some("s3cret"), Some("s3cret"), lan));
        assert!(!registry_allowed(Some("s3cret"), Some("s3cre"), lan));
        assert!(!registry_allowed(Some("s3cret"), Some("s3cret!"), lan));
        assert!(!registry_allowed(Some("s3cret"), None, lo));
        assert!(!registry_allowed(Some("s3cret"), Some(""), lo));
    }
}
