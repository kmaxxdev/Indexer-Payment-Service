//! Standalone TRON deposit indexer (library), multi-tenant.
//!
//! Scans finalized blocks near the head, matches every transfer against a large
//! watched-address set held in memory (one map for ALL tenants), and emits deposit events
//! to a durable Redis stream **per tenant** (`tron:deposits:<name>`; at-least-once, the
//! consumer dedupes). Node load is constant (~2 RPC calls per block) regardless of how many
//! addresses are watched OR how many tenants (projects) share the indexer.
//!
//! Storage split (so the service is portable into any infra):
//!  - Each tenant's Postgres (`TENANT_<N>_DATABASE_URL`) is **read-only** — its watched set
//!    is cold-loaded via `TENANT_<N>_SQL` (first column = base58 address). The indexer owns
//!    no schema and writes nothing there.
//!  - Redis/Dragonfly (`DRAGONFLY_URL`, the indexer's OWN) holds the follower cursor
//!    (`tron:cursor:*`) and every tenant's output stream. Projects connect here to read.

use std::net::{IpAddr, SocketAddr};
use std::sync::atomic::{AtomicBool, AtomicU64, AtomicU8, Ordering};
use std::sync::Arc;
use std::time::Duration;

use anyhow::Context;
use axum::extract::{ConnectInfo, Path, Query, State};
use axum::http::{HeaderMap, StatusCode};
use axum::response::{IntoResponse, Response};
use axum::routing::{delete, get, post};
use axum::{Json, Router};
use serde::Deserialize;
use serde_json::{json, Value};
use sqlx::postgres::PgPoolOptions;
use sqlx::PgPool;

pub mod auth;
pub mod backfills;
pub mod config;
pub mod deposit;
pub mod emit;
pub mod follower;
pub mod matcher;
pub mod model;
pub mod provider;
pub mod service;
pub mod state;
pub mod store;
pub mod supervise;
pub mod tron;

use config::Config;
use matcher::{Group, GroupAdd, Matcher};
use provider::HttpProvider;

/// One tenant (project) served by the indexer, resolved at boot. `idx` is the position in
/// `App.tenants` and doubles as the owner bit in the matcher's mask. `pg` is a lazy pool to
/// the tenant's own read-only Postgres; `stream` is its output stream on the shared redis.
pub struct Tenant {
    pub id: u32,
    pub idx: usize,
    pub name: String,
    pub sql: String,
    /// `TENANT_<id>_SERVICE_SQL` (see `service.rs`); None = service wallets only via `/watch`.
    pub service_sql: Option<String>,
    pub stream: String,
    pub pg: PgPool,
    /// Whether this tenant's watched set has been cold-loaded from its DB at least once
    /// (query ran without error). False means the DB was unreachable at boot — the shared
    /// follower advances the global cursor past this tenant's blocks meanwhile, so when the
    /// DB recovers we must backfill the WHOLE gap since boot (from `App.boot_cursor`), not
    /// just the recent window, or those deposits are lost.
    pub loaded: AtomicBool,
}

/// Follower phases (`App.follower_phase`). `/health` is ok only while FOLLOWING.
pub const PHASE_STOPPED: u8 = 0;
pub const PHASE_STARTING: u8 = 1;
pub const PHASE_FOLLOWING: u8 = 2;

fn phase_name(p: u8) -> &'static str {
    match p {
        PHASE_STARTING => "starting",
        PHASE_FOLLOWING => "following",
        _ => "stopped",
    }
}

/// Wall-clock milliseconds since the epoch (liveness stamps).
pub fn now_ms() -> u64 {
    std::time::SystemTime::now()
        .duration_since(std::time::UNIX_EPOCH)
        .map(|d| d.as_millis() as u64)
        .unwrap_or(0)
}

pub struct App {
    pub cfg: Config,
    pub redis: redis::aio::ConnectionManager,
    pub provider: HttpProvider,
    pub matcher: Matcher,
    pub tenants: Vec<Arc<Tenant>>,
    /// Index into `tenants` used by `/watch` when no `?name=` is supplied.
    pub default_tenant_idx: usize,
    /// `tenants[i]`'s project token hash (`TENANT_<id>_TOKEN_SHA256`), same order.
    pub token_hashes: Vec<Option<auth::TokenHash>>,
    pub head: AtomicU64,
    pub last_block: AtomicU64,
    /// The block the follower resumed from at boot. A tenant whose DB was down at boot is
    /// backfilled from here (bounded by the lite window) once it first loads, so no deposit
    /// processed during its downtime is missed. 0 until the follower has resolved its cursor.
    pub boot_cursor: AtomicU64,
    /// PHASE_*: stopped (not running / being restarted), starting (resolving the cursor),
    /// following.
    pub follower_phase: AtomicU8,
    /// When the head was last polled successfully (ms since the epoch; 0 = never).
    pub head_polled_at_ms: AtomicU64,
    /// When a head poll last returned a higher block than the one before (a node whose head stops
    /// moving is out of sync, even though its answers succeed).
    pub head_moved_at_ms: AtomicU64,
    /// When the cursor last advanced (ms since the epoch; set when the follower starts).
    pub last_advance_at_ms: AtomicU64,
    /// How many times the supervisor restarted the follower.
    pub follower_restarts: Arc<AtomicU64>,
    /// The follower's lag behind the finalized tip at the start and at the end of its last full
    /// health window (`health_stale`). Growing by more than `LAG_GROWTH_SLACK` = falling behind.
    pub lag_from: AtomicU64,
    pub lag_to: AtomicU64,
    /// Backfill work, run by one worker on its own share of the request budget.
    pub backfills: Arc<backfills::BackfillQueue>,
    /// How many times the supervisor restarted the backfill worker.
    pub backfill_restarts: Arc<AtomicU64>,
}

/// How much the follower's lag may grow over one health window before `/health` calls it falling
/// behind (20 blocks ≈ 1 min of chain time: more than a retried fetch or two).
pub const LAG_GROWTH_SLACK: u64 = 20;

/// A snapshot of the follower's liveness, judged by `health_verdict`.
#[derive(Clone, Copy, Debug)]
pub struct Liveness {
    pub phase: u8,
    pub head: u64,
    pub head_polled_at_ms: u64,
    pub head_moved_at_ms: u64,
    pub last_block: u64,
    pub last_advance_at_ms: u64,
    pub lag_from: u64,
    pub lag_to: u64,
}

impl App {
    fn liveness(&self) -> Liveness {
        Liveness {
            phase: self.follower_phase.load(Ordering::Relaxed),
            head: self.head.load(Ordering::Relaxed),
            head_polled_at_ms: self.head_polled_at_ms.load(Ordering::Relaxed),
            head_moved_at_ms: self.head_moved_at_ms.load(Ordering::Relaxed),
            last_block: self.last_block.load(Ordering::Relaxed),
            last_advance_at_ms: self.last_advance_at_ms.load(Ordering::Relaxed),
            lag_from: self.lag_from.load(Ordering::Relaxed),
            lag_to: self.lag_to.load(Ordering::Relaxed),
        }
    }
}

/// Is the follower doing its job? `Err(reason)` when it is not running or has never seen the
/// head; otherwise ok while the cursor advanced within `stale_ms` (this also covers a long
/// catch-up, which does not re-poll the head until it reaches it). When the cursor has not moved
/// for `stale_ms`: no successful head poll for that long, a head that stopped moving (node out of
/// sync), or a cursor stuck behind the finalized tip (a block that keeps failing to emit or save).
/// A cursor that advances but falls further behind the chain (its lag grew by more than
/// `LAG_GROWTH_SLACK` over the last window and it is still behind) is unhealthy too.
pub fn health_verdict(l: &Liveness, now_ms: u64, confirmations: u64, stale_ms: u64) -> Result<(), String> {
    if l.phase != PHASE_FOLLOWING {
        return Err(format!("follower {}", phase_name(l.phase)));
    }
    if l.head == 0 || l.head_polled_at_ms == 0 {
        return Err("head not polled yet".into());
    }
    let behind = l.head.saturating_sub(confirmations).saturating_sub(l.last_block);
    if l.lag_to > l.lag_from + LAG_GROWTH_SLACK && behind > LAG_GROWTH_SLACK {
        return Err(format!(
            "falling behind the chain: lag grew from {} to {} blocks over {}s ({} behind now)",
            l.lag_from,
            l.lag_to,
            stale_ms / 1000,
            behind
        ));
    }
    let idle = now_ms.saturating_sub(l.last_advance_at_ms);
    if idle <= stale_ms {
        return Ok(());
    }
    let head_age = now_ms.saturating_sub(l.head_polled_at_ms);
    if head_age > stale_ms {
        return Err(format!("no successful head poll for {}s", head_age / 1000));
    }
    let head_still = now_ms.saturating_sub(l.head_moved_at_ms);
    if head_still > stale_ms {
        return Err(format!("the node's head has not moved from block {} for {}s (node out of sync?)", l.head, head_still / 1000));
    }
    let target = l.head.saturating_sub(confirmations);
    if l.last_block < target {
        return Err(format!(
            "cursor stuck at block {} for {}s ({} blocks behind the finalized tip)",
            l.last_block,
            idle / 1000,
            target - l.last_block
        ));
    }
    Ok(())
}

impl App {
    /// Resolve a tenant index from an optional `?name=`. `None` → the default tenant.
    /// Returns `None` when there are no tenants configured (zero-tenant bootstrap mode).
    fn tenant_idx(&self, name: Option<&str>) -> Option<usize> {
        if self.tenants.is_empty() {
            return None;
        }
        match name {
            None => Some(self.default_tenant_idx),
            Some(n) => self.tenants.iter().position(|t| t.name.eq_ignore_ascii_case(n)),
        }
    }
}

/// Boot: connect, cold-load each tenant's watched set, spawn the follower, serve the API.
pub async fn run() -> anyhow::Result<()> {
    let cfg = Config::from_env()?;
    tracing::info!(
        network = %cfg.network,
        endpoints = ?cfg.http_endpoints,
        tokens = cfg.tokens.len(),
        confirmations = cfg.confirmations,
        tenants = cfg.tenants.len(),
        "tron-indexer starting"
    );

    // The indexer's OWN redis (cursor + every tenant's output stream). Essential — fail
    // boot if it can't be reached.
    let redis = redis::Client::open(cfg.dragonfly_url.clone())?
        .get_connection_manager()
        .await
        .context("connect dragonfly")?;

    let provider = HttpProvider::new(&cfg)?;
    let matcher = Matcher::new(cfg.tokens.clone());

    // Build each tenant: a LAZY pool to its read-only Postgres (so a momentarily-down
    // project DB never blocks boot — that tenant just loads 0 addresses now and self-heals
    // on the next reload; the shared follower and other tenants are unaffected), then
    // cold-load its watched set into the shared matcher under its owner bit.
    let mut tenants: Vec<Arc<Tenant>> = Vec::with_capacity(cfg.tenants.len());
    for (idx, tc) in cfg.tenants.iter().enumerate() {
        let pg = PgPoolOptions::new()
            .max_connections(3)
            .connect_lazy(&tc.database_url)
            .with_context(|| format!("tenant `{}` database url", tc.name))?;
        // `loaded` = the query RAN (even if it returned 0 rows). A DB that's down at boot
        // errors here → loaded=false → the tenant is gap-backfilled once its DB recovers.
        let loaded = match cold_load(&pg, &tc.sql, &matcher, idx).await {
            Ok(n) => {
                tracing::info!(tenant = %tc.name, id = tc.id, stream = %tc.stream, loaded = n, "tenant cold-loaded");
                true
            }
            Err(e) => {
                tracing::error!(
                    tenant = %tc.name, id = tc.id,
                    "tenant cold-load FAILED at boot ({e:#}) — its existing addresses are NOT watched yet; \
                     they will be loaded and gap-backfilled once the DB is reachable (bounded by the lite window)"
                );
                false
            }
        };
        // Then its service wallets, independently of the deposit load (a failure is only logged).
        // Nothing to backfill: the follower has not started, and it resumes from the saved cursor
        // with these already watched (as for the deposit cold-load).
        service::load_logged(&tc.name, &pg, tc.service_sql.as_deref(), &matcher, idx, true).await;
        tenants.push(Arc::new(Tenant {
            id: tc.id,
            idx,
            name: tc.name.clone(),
            sql: tc.sql.clone(),
            service_sql: tc.service_sql.clone(),
            stream: tc.stream.clone(),
            pg,
            loaded: AtomicBool::new(loaded),
        }));
    }
    tracing::info!(watched = matcher.len(), tenants = tenants.len(), "cold-load complete");

    if tenants.is_empty() {
        tracing::warn!(
            "no tenants configured — the follower will scan the chain but emit nothing. \
             Set TENANT_IDS + per-tenant TENANT_<N>_NAME/DATABASE_URL/SQL and restart to enable deposit detection."
        );
    }

    // Index of the default tenant (id 0, or the first). Unused/0 when there are no tenants
    // (the /watch handlers guard on tenants.is_empty()).
    let default_tenant_idx = tenants
        .iter()
        .position(|t| t.id == cfg.default_tenant_id)
        .unwrap_or(0);

    let port = cfg.port;
    let token_hashes = cfg.tenants.iter().map(|t| t.token_sha256).collect();
    let app = Arc::new(App {
        cfg,
        redis,
        provider,
        matcher,
        tenants,
        default_tenant_idx,
        token_hashes,
        head: AtomicU64::new(0),
        last_block: AtomicU64::new(0),
        boot_cursor: AtomicU64::new(0),
        follower_phase: AtomicU8::new(PHASE_STOPPED),
        head_polled_at_ms: AtomicU64::new(0),
        head_moved_at_ms: AtomicU64::new(0),
        last_advance_at_ms: AtomicU64::new(0),
        follower_restarts: Arc::new(AtomicU64::new(0)),
        lag_from: AtomicU64::new(0),
        lag_to: AtomicU64::new(0),
        backfills: Arc::new(backfills::BackfillQueue::default()),
        backfill_restarts: Arc::new(AtomicU64::new(0)),
    });

    if app.cfg.admin_token.is_none() {
        tracing::warn!(
            "INDEXER_ADMIN_TOKEN is not set — the registry API (/watch, /reload) only accepts loopback callers"
        );
    }

    // The follower is supervised: if it ever ends (error, panic) it is restarted with backoff,
    // and /health reports 503 until it is following again.
    {
        let sup_app = app.clone();
        let exit_app = app.clone();
        let restarts = app.follower_restarts.clone();
        tokio::spawn(async move {
            supervise::supervise(
                "follower",
                supervise::Backoff::new(Duration::from_secs(1), Duration::from_secs(60)),
                restarts,
                move || exit_app.follower_phase.store(PHASE_STOPPED, Ordering::Relaxed),
                move || follower::run(sup_app.clone()),
            )
            .await
        });
    }

    // The one backfill worker, supervised like the follower (a panic must not stop backfills).
    {
        let bf_app = app.clone();
        let restarts = app.backfill_restarts.clone();
        tokio::spawn(async move {
            supervise::supervise(
                "backfill worker",
                supervise::Backoff::new(Duration::from_secs(1), Duration::from_secs(60)),
                restarts,
                || {},
                move || backfills::worker(bf_app.clone()),
            )
            .await
        });
    }

    // Safety-net behind request-driven /watch: periodically re-run each tenant's query,
    // merge in any addresses that bypassed /watch, and backfill their recent history.
    // Merge-only — never drops live entries. One status line per cycle.
    if !app.cfg.reload_interval.is_zero() && !app.tenants.is_empty() {
        let reload_app = app.clone();
        let interval = app.cfg.reload_interval;
        let boot_count = app.matcher.len();
        tokio::spawn(async move {
            let mut tick = tokio::time::interval(interval);
            tick.tick().await; // skip the immediate tick — cold_load already ran at boot
            let mut reloads: u64 = 0;
            loop {
                tick.tick().await;
                reloads += 1;
                let (rows, new_this_cycle) = reload_and_backfill(&reload_app).await;
                let current = reload_app.matcher.len();
                tracing::info!(
                    boot = boot_count,
                    current,
                    added = current.saturating_sub(boot_count),
                    new_this_cycle,
                    rows,
                    reloads,
                    collisions = reload_app.matcher.collisions(),
                    "watched-set reload status"
                );
            }
        });
        tracing::info!(interval_ms = app.cfg.reload_interval.as_millis() as u64, "periodic watched-set reload enabled");
    }

    let router = Router::new()
        .route("/health", get(health))
        .route("/status", get(status))
        .route("/watch", post(watch))
        .route("/watch/bulk", post(watch_bulk))
        .route("/watch/count", get(watch_count))
        .route("/watch/:address", delete(unwatch))
        .route("/reload", post(reload))
        .with_state(app);

    let addr = format!("0.0.0.0:{port}");
    let listener = tokio::net::TcpListener::bind(&addr).await?;
    tracing::info!("tron-indexer listening on http://{addr}");
    // Peer addresses are needed by the registry guard (loopback-only when no token is set).
    axum::serve(listener, router.into_make_service_with_connect_info::<SocketAddr>()).await?;
    Ok(())
}

/// Run one tenant's watched-address query and add the results to the matcher under its owner
/// bit. Returns rows loaded on success; `Err` if the query couldn't run (table missing yet,
/// DB down) — the caller marks the tenant not-yet-loaded so it's gap-backfilled on recovery.
/// The in-memory set is left intact on error (addresses can still arrive via /watch).
async fn cold_load(pg: &PgPool, query: &str, matcher: &Matcher, idx: usize) -> anyhow::Result<usize> {
    let (seen, invalid) =
        store::stream_watched(pg, query, |batch| {
            matcher.load_deposits(batch.into_iter(), idx);
        })
        .await?;
    if invalid > 0 {
        tracing::warn!(invalid, "watched query: skipped undecodable addresses");
    }
    Ok(seen)
}

/// Reload one tenant: its deposit query (`reload_deposits`), then its service wallets
/// (`TENANT_<id>_SERVICE_SQL`), whatever the deposit query did. Returns the deposit query's
/// `(rows_seen, new_count)`.
async fn reload_tenant(app: &Arc<App>, idx: usize) -> (usize, usize) {
    let out = reload_deposits(app, idx).await;
    let tenant = &app.tenants[idx];
    // A failure here is only logged: it never touches the deposit load, `loaded` or the gap
    // recovery. Freshly watched service wallets get the backfill a `/watch` push of them gets.
    let fresh = service::load_logged(&tenant.name, &tenant.pg, tenant.service_sql.as_deref(), &app.matcher, idx, false).await;
    spawn_backfill(app, idx, fresh);
    out
}

/// Re-run one tenant's query, add addresses that bypassed `/watch` to the live set (under
/// its owner bit), and queue a backfill of their recent history for that tenant. Returns
/// `(rows_seen, new_count)`.
async fn reload_deposits(app: &Arc<App>, idx: usize) -> (usize, usize) {
    let tenant = app.tenants[idx].clone();
    let was_loaded = tenant.loaded.load(Ordering::Relaxed);
    let mut new: Vec<tron::Addr20> = Vec::new();
    let res = store::stream_watched(&tenant.pg, &tenant.sql, |batch| {
        new.extend(app.matcher.load_deposits(batch.into_iter(), idx));
    })
    .await;
    let total = match res {
        Ok((seen, invalid)) => {
            if invalid > 0 {
                tracing::warn!(tenant = %tenant.name, invalid, "reload: skipped undecodable addresses");
            }
            seen
        }
        Err(e) => {
            // Still couldn't reach the DB — leave `loaded` as-is (a boot-failed tenant stays
            // not-loaded and will be gap-backfilled once it finally loads).
            tracing::warn!(tenant = %tenant.name, "watched query failed ({e}) — keeping the current set");
            return (0, 0);
        }
    };
    // The query ran — this tenant is loaded (a gap recovery that does not finish is retried by
    // the backfill queue, from the same gap start).
    tenant.loaded.store(true, Ordering::Relaxed);
    let n_new = new.len();
    if n_new > 0 {
        // First successful load after a boot where this tenant's DB was down → the follower
        // has advanced the global cursor past its blocks, so backfill the WHOLE gap since boot
        // (bounded by the lite window), not just the recent window. Otherwise these addresses
        // merely bypassed /watch → the recent window suffices.
        let from = if !was_loaded {
            follower::BackfillFrom::Gap(app.boot_cursor.load(Ordering::Relaxed))
        } else {
            follower::BackfillFrom::Window
        };
        tracing::info!(
            tenant = %tenant.name, new = n_new, gap_recovery = !was_loaded, mode = ?from,
            "reload: backfilling new address history"
        );
        app.backfills.push(backfills::Job { tenant_idx: idx, addrs: new, from, attempt: 0 });
    }
    (total, n_new)
}

/// Reload every tenant. Returns aggregate `(rows_seen, new_count)`.
async fn reload_and_backfill(app: &Arc<App>) -> (usize, usize) {
    let mut rows = 0usize;
    let mut new = 0usize;
    for idx in 0..app.tenants.len() {
        let (r, n) = reload_tenant(app, idx).await;
        rows += r;
        new += n;
    }
    (rows, new)
}

/// 200 while the follower is following and keeping up; 503 (with the reason) when it is not
/// running, has never seen the head, or the head / cursor went stale (`INDEXER_HEALTH_STALE_SECS`).
async fn health(State(app): State<Arc<App>>, headers: HeaderMap) -> Response {
    if let Some(deny) = open_guard(&app, &headers) {
        return deny;
    }
    let l = app.liveness();
    match health_verdict(&l, now_ms(), app.cfg.confirmations, app.cfg.health_stale.as_millis() as u64) {
        Ok(()) => reply(StatusCode::OK, json!({"status": "ok", "follower": phase_name(l.phase), "head_block": l.head, "last_block": l.last_block})),
        Err(reason) => reply(
            StatusCode::SERVICE_UNAVAILABLE,
            json!({"status": "unhealthy", "reason": reason, "follower": phase_name(l.phase), "head_block": l.head, "last_block": l.last_block}),
        ),
    }
}

async fn status(State(app): State<Arc<App>>, headers: HeaderMap) -> Response {
    if let Some(deny) = open_guard(&app, &headers) {
        return deny;
    }
    let l = app.liveness();
    let now = now_ms();
    let (head, last) = (l.head, l.last_block);
    let healthy = health_verdict(&l, now, app.cfg.confirmations, app.cfg.health_stale.as_millis() as u64);
    Json(json!({
        "network": app.cfg.network,
        "head_block": head,
        "last_block": last,
        // unknown until the head has been polled — never a reassuring 0
        "lag": if head == 0 { Value::Null } else { json!(head.saturating_sub(last)) },
        "follower": phase_name(l.phase),
        "follower_restarts": app.follower_restarts.load(Ordering::Relaxed),
        "head_age_secs": if l.head_polled_at_ms == 0 { Value::Null } else { json!(now.saturating_sub(l.head_polled_at_ms) / 1000) },
        "healthy": healthy.is_ok(),
        "unhealthy_reason": healthy.err(),
        "watched": app.matcher.len(),
        "collisions": app.matcher.collisions(),
        "tokens": app.cfg.tokens.iter().map(|t| t.symbol.as_str()).collect::<Vec<_>>(),
        "confirmations": app.cfg.confirmations,
        "tenants": app.tenants.iter().map(|t| json!({
            "id": t.id, "name": t.name, "stream": t.stream,
        })).collect::<Vec<_>>(),
        // addresses whose backfill is queued / running / waiting to be retried after an incomplete one
        "backfill": {
            "queued": app.backfills.queued(),
            "running": app.backfills.running.load(Ordering::Relaxed),
            "retry_waiting": app.backfills.retry_waiting.load(Ordering::Relaxed),
            "incomplete_total": app.backfills.incomplete.load(Ordering::Relaxed),
            "worker_restarts": app.backfill_restarts.load(Ordering::Relaxed),
        },
    }))
    .into_response()
}

#[derive(Deserialize)]
struct TenantQuery {
    #[serde(default)]
    name: Option<String>,
    /// Alias of `name` (the payments reconciler + the spec use `?tenant=`).
    #[serde(default)]
    tenant: Option<String>,
}
impl TenantQuery {
    fn tenant(&self) -> Option<&str> {
        self.name.as_deref().or(self.tenant.as_deref())
    }
}

/// Grouped watch registration. Accepts the legacy single `address` (→ deposits) AND/OR any of the
/// per-group arrays; multiple groups can be pushed in one request. Payments is the sole caller.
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

#[derive(Deserialize)]
struct BulkReq {
    addresses: Vec<String>,
}

const MAX_BULK: usize = 10_000;

// The registry mutates the IN-MEMORY set only — durable ownership of watched addresses is
// each tenant's own DB (the TENANT_<N>_SQL source). The reload backstop re-syncs from it.
// `?name=<tenant>` routes the address to that project; absent → the default tenant.

/// 400 if there are no tenants (bootstrap mode) or `?name=` names a tenant that doesn't
/// exist; otherwise the resolved index. The Err is the ready-to-return HTTP response by
/// design (handlers early-return it), hence the allow.
#[allow(clippy::result_large_err)]
fn resolve_tenant(app: &App, name: Option<&str>) -> Result<usize, Response> {
    if app.tenants.is_empty() {
        return Err(reply(
            StatusCode::BAD_REQUEST,
            json!({"error": "no tenants configured — set TENANT_IDS + TENANT_<N>_* and restart"}),
        ));
    }
    app.tenant_idx(name).ok_or_else(|| {
        reply(
            StatusCode::BAD_REQUEST,
            json!({"error": format!("unknown tenant `{}`", name.unwrap_or_default())}),
        )
    })
}

/// Apply a grouped push to the matcher (`/watch`, and the service wallets of `service.rs`). Returns
/// (added[4], rejected[4], invalid, freshly-watched addrs) in Group::ALL order.
fn apply_watch(matcher: &Matcher, idx: usize, work: &[(Group, Vec<String>); 4]) -> ([u64; 4], [u64; 4], u64, Vec<tron::Addr20>) {
    let mut added = [0u64; 4];
    let mut rejected = [0u64; 4];
    let mut invalid = 0u64;
    let mut fresh: Vec<tron::Addr20> = Vec::new();
    for (gi, (group, addrs)) in work.iter().enumerate() {
        for a in addrs {
            match tron::base58_to_h20(a) {
                None => invalid += 1,
                Some(h20) => match matcher.add_grouped(h20, idx, *group) {
                    GroupAdd::Added => {
                        added[gi] += 1;
                        fresh.push(h20);
                    }
                    GroupAdd::Duplicate => {}
                    GroupAdd::RejectedCrossTenant(oidx) => {
                        rejected[gi] += 1;
                        tracing::warn!(address = %a, group = group.as_str(), owner_tenant_idx = oidx,
                            "watch rejected: deposit address already owned by a different tenant");
                    }
                },
            }
        }
    }
    (added, rejected, invalid, fresh)
}

/// Backfill freshly-watched addresses' recent history so a delayed push never misses a recent deposit.
/// Queued, not run here: the one backfill worker merges a burst of pushes into one scan.
fn spawn_backfill(app: &Arc<App>, idx: usize, fresh: Vec<tron::Addr20>) {
    app.backfills.push(backfills::Job { tenant_idx: idx, addrs: fresh, from: follower::BackfillFrom::Window, attempt: 0 });
}

fn group_counts_json(arr: &[u64; 4]) -> Value {
    json!({"deposits": arr[0], "treasury": arr[1], "hotwallet": arr[2], "gaswallet": arr[3]})
}

fn current_counts_json(app: &Arc<App>, idx: usize) -> Value {
    json!({
        "deposits": app.matcher.count_group(idx, Group::Deposits),
        "treasury": app.matcher.count_group(idx, Group::Treasury),
        "hotwallet": app.matcher.count_group(idx, Group::Hotwallet),
        "gaswallet": app.matcher.count_group(idx, Group::Gaswallet),
    })
}

/// Register watched addresses, grouped. Accepts a legacy single `address` (→ deposits) and/or the
/// per-group arrays; deposit addresses are unique per-tenant + across tenants, service groups shared.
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
    let _ = &req.label; // accepted for forward-compat; the in-memory set is address-only

    // Grouped work list (order matches Group::ALL). A legacy single `address` → deposits.
    let mut work: [(Group, Vec<String>); 4] = [
        (Group::Deposits, req.deposits),
        (Group::Treasury, req.treasury),
        (Group::Hotwallet, req.hotwallet),
        (Group::Gaswallet, req.gaswallet),
    ];
    if let Some(a) = req.address {
        work[0].1.push(a);
    }
    let total: usize = work.iter().map(|(_, v)| v.len()).sum();
    if total > MAX_BULK {
        return reply(StatusCode::BAD_REQUEST, json!({"error": format!("too many addresses (max {MAX_BULK} per request)")}));
    }

    let (added, rejected, invalid, fresh) = apply_watch(&app.matcher, idx, &work);
    spawn_backfill(&app, idx, fresh);

    reply(
        StatusCode::OK,
        json!({
            "tenant": app.tenants[idx].name,
            "added": group_counts_json(&added),
            "rejected": group_counts_json(&rejected),
            "invalid": invalid,
            "counts": current_counts_json(&app, idx),
        }),
    )
}

/// Legacy bulk deposit registration (`{addresses:[…]}` → deposits). Kept for back-compat.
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
    let work: [(Group, Vec<String>); 4] = [
        (Group::Deposits, req.addresses),
        (Group::Treasury, Vec::new()),
        (Group::Hotwallet, Vec::new()),
        (Group::Gaswallet, Vec::new()),
    ];
    let (added, _rejected, invalid, fresh) = apply_watch(&app.matcher, idx, &work);
    spawn_backfill(&app, idx, fresh);
    reply(
        StatusCode::OK,
        json!({"tenant": app.tenants[idx].name, "added": added[0], "invalid": invalid, "watched": app.matcher.len()}),
    )
}

/// Per-group watched-address counts for a tenant — the payments reconciler compares these to its own
/// DB and pushes only the groups that drifted.
async fn watch_count(
    State(app): State<Arc<App>>,
    ConnectInfo(peer): ConnectInfo<SocketAddr>,
    headers: HeaderMap,
    Query(q): Query<TenantQuery>,
) -> Response {
    let idx = match watch_target(&app, &headers, peer.ip(), q.tenant()) {
        Ok(i) => i,
        Err(r) => return r,
    };
    reply(
        StatusCode::OK,
        json!({
            "network": app.cfg.network,
            "tenant": app.tenants[idx].name,
            "deposits": app.matcher.count_group(idx, Group::Deposits),
            "treasury": app.matcher.count_group(idx, Group::Treasury),
            "hotwallet": app.matcher.count_group(idx, Group::Hotwallet),
            "gaswallet": app.matcher.count_group(idx, Group::Gaswallet),
        }),
    )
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
    let Some(h20) = tron::base58_to_h20(&address) else {
        return reply(StatusCode::BAD_REQUEST, json!({"error": "invalid TRON address"}));
    };
    let removed = app.matcher.remove(&h20, idx);
    reply(
        StatusCode::OK,
        json!({"tenant": app.tenants[idx].name, "removed": removed, "watched": app.matcher.len()}),
    )
}

/// Re-run the watched query and merge it into the live set. `?name=<tenant>` reloads just
/// that tenant; absent reloads all tenants.
async fn reload(
    State(app): State<Arc<App>>,
    ConnectInfo(peer): ConnectInfo<SocketAddr>,
    headers: HeaderMap,
    Query(q): Query<TenantQuery>,
) -> Response {
    if let Some(deny) = admin_guard(&app, &headers, peer.ip()) {
        return deny;
    }
    let (rows, new) = match q.tenant() {
        Some(_) => {
            let idx = match resolve_tenant(&app, q.tenant()) {
                Ok(i) => i,
                Err(r) => return r,
            };
            reload_tenant(&app, idx).await
        }
        None => reload_and_backfill(&app).await,
    };
    reply(StatusCode::OK, json!({"rows": rows, "new": new, "watched": app.matcher.len()}))
}

/// May this caller use `route`? See `auth.rs`: the admin token (or, without one, a loopback
/// caller) has full access; a project token only its own tenant's watch routes. 401 without a valid
/// token, 403 for a project token elsewhere.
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
fn watch_target(app: &App, headers: &HeaderMap, peer: IpAddr, name: Option<&str>) -> Result<usize, Response> {
    let access = guard(app, headers, peer, auth::Route::Watch)?;
    let names: Vec<&str> = app.tenants.iter().map(|t| t.name.as_str()).collect();
    match auth::scope(access, name, &names) {
        Ok(Some(idx)) => Ok(idx),
        Ok(None) => resolve_tenant(app, name),
        Err(_) => Err(forbidden()),
    }
}

fn reply(code: StatusCode, body: Value) -> Response {
    (code, Json(body)).into_response()
}

#[cfg(test)]
mod tests {
    use super::*;

    const STALE: u64 = 180_000;

    fn following(now: u64) -> Liveness {
        Liveness {
            phase: PHASE_FOLLOWING,
            head: 1_000,
            head_polled_at_ms: now - 1_000,
            head_moved_at_ms: now - 1_000,
            last_block: 975,
            last_advance_at_ms: now - 2_000,
            lag_from: 0,
            lag_to: 0,
        }
    }

    #[test]
    fn health_is_ok_while_following_and_keeping_up() {
        let now = 10_000_000;
        assert_eq!(health_verdict(&following(now), now, 20, STALE), Ok(()));
    }

    #[test]
    fn health_fails_when_the_follower_is_not_running() {
        let now = 10_000_000;
        for phase in [PHASE_STOPPED, PHASE_STARTING] {
            let l = Liveness { phase, ..following(now) };
            let e = health_verdict(&l, now, 20, STALE).unwrap_err();
            assert!(e.starts_with("follower "), "{e}");
        }
    }

    #[test]
    fn health_fails_before_the_first_head_poll() {
        let now = 10_000_000;
        let l = Liveness { head: 0, head_polled_at_ms: 0, head_moved_at_ms: 0, last_block: 0, ..following(now) };
        assert_eq!(health_verdict(&l, now, 20, STALE).unwrap_err(), "head not polled yet");
    }

    #[test]
    fn health_fails_when_the_head_poll_goes_stale() {
        let now = 10_000_000;
        let old = now - STALE - 1;
        let l = Liveness { head_polled_at_ms: old, head_moved_at_ms: old, last_advance_at_ms: old, ..following(now) };
        assert!(health_verdict(&l, now, 20, STALE).unwrap_err().contains("no successful head poll"));
    }

    #[test]
    fn a_long_catch_up_is_healthy_while_the_cursor_advances() {
        // catching up thousands of blocks: the head is not re-polled until the target is reached
        let now = 10_000_000;
        let l = Liveness { head: 100_000, head_polled_at_ms: now - 30 * 60_000, head_moved_at_ms: now - 30 * 60_000, last_block: 60_000, last_advance_at_ms: now - 500, ..following(now) };
        assert_eq!(health_verdict(&l, now, 20, STALE), Ok(()));
    }

    #[test]
    fn health_fails_when_the_node_head_stops_moving() {
        let now = 10_000_000;
        let l = Liveness { head_moved_at_ms: now - STALE - 1, last_block: 980, last_advance_at_ms: now - STALE - 1, ..following(now) };
        assert!(health_verdict(&l, now, 20, STALE).unwrap_err().contains("has not moved"));
    }

    #[test]
    fn health_fails_when_the_cursor_is_stuck_behind_the_tip() {
        let now = 10_000_000;
        let l = Liveness { last_block: 500, last_advance_at_ms: now - STALE - 1, ..following(now) };
        assert!(health_verdict(&l, now, 20, STALE).unwrap_err().contains("cursor stuck at block 500"));
    }

    #[test]
    fn health_fails_when_the_follower_falls_behind_while_advancing() {
        // the cursor moves (idle is tiny) but the lag grew from 5 to 90 blocks in the last window
        let now = 10_000_000;
        let l = Liveness { last_block: 890, lag_from: 5, lag_to: 90, ..following(now) };
        let e = health_verdict(&l, now, 20, STALE).unwrap_err();
        assert!(e.contains("falling behind") && e.contains("from 5 to 90"), "{e}");
        // within the slack: fine
        let l = Liveness { last_block: 960, lag_from: 5, lag_to: 20, ..following(now) };
        assert_eq!(health_verdict(&l, now, 20, STALE), Ok(()));
        // it grew, but has caught up since: fine
        let l = Liveness { last_block: 975, lag_from: 5, lag_to: 90, ..following(now) };
        assert_eq!(health_verdict(&l, now, 20, STALE), Ok(()));
        // a catch-up shrinks the lag: fine
        let l = Liveness { last_block: 500, lag_from: 9_000, lag_to: 480, ..following(now) };
        assert_eq!(health_verdict(&l, now, 20, STALE), Ok(()));
    }

    /// What a request gets: the tenant index (`None` = resolved as before by `?name=`), or 401/403.
    fn route(uri: &str, token: Option<&str>, route: auth::Route) -> Result<Option<usize>, StatusCode> {
        let hashes = [Some(auth::sha256("tok-meridian")), None, Some(auth::sha256("tok-zenith"))];
        let names = ["meridian", "polaris", "zenith"];
        let q: Query<TenantQuery> = Query::try_from_uri(&uri.parse().unwrap()).unwrap();
        let lan: IpAddr = "172.18.0.9".parse().unwrap();
        let deny = |d: auth::Deny| match d {
            auth::Deny::Forbidden => StatusCode::FORBIDDEN,
            auth::Deny::Unauthorized => StatusCode::UNAUTHORIZED,
        };
        let access = auth::authorize(Some("admin-tok"), &hashes, token, lan, route).map_err(deny)?;
        auth::scope(access, q.tenant(), &names).map_err(deny)
    }

    #[test]
    fn a_project_token_is_routed_to_its_own_tenant_only() {
        use auth::Route::{Admin, Open, Watch};
        let p = Some("tok-zenith");
        // own tenant: implicit, ?name= and its ?tenant= alias (any case)
        assert_eq!(route("/watch", p, Watch), Ok(Some(2)));
        assert_eq!(route("/watch/count?name=zenith", p, Watch), Ok(Some(2)));
        assert_eq!(route("/watch/bulk?tenant=ZENITH", p, Watch), Ok(Some(2)));
        // another tenant (or an unknown one) → 403
        assert_eq!(route("/watch?name=meridian", p, Watch), Err(StatusCode::FORBIDDEN));
        assert_eq!(route("/watch?tenant=polaris", p, Watch), Err(StatusCode::FORBIDDEN));
        assert_eq!(route("/watch?tenant=nobody", p, Watch), Err(StatusCode::FORBIDDEN));
        // /status, /health, /reload → 403
        assert_eq!(route("/status", p, Open), Err(StatusCode::FORBIDDEN));
        assert_eq!(route("/reload", p, Admin), Err(StatusCode::FORBIDDEN));
        // a tenant without a project token cannot be reached by guessing
        assert_eq!(route("/watch?name=polaris", Some("tok-polaris"), Watch), Err(StatusCode::UNAUTHORIZED));
        // the admin token: unchanged (any tenant through ?name= / ?tenant=, every route)
        let a = Some("admin-tok");
        assert_eq!(route("/watch?tenant=meridian", a, Watch), Ok(None));
        assert_eq!(route("/reload", a, Admin), Ok(None));
        assert_eq!(route("/status", None, Open), Ok(None));
        assert_eq!(route("/watch", None, Watch), Err(StatusCode::UNAUTHORIZED));
    }

    /// The pre-project-token rule: what `guard` does when no tenant has a token.
    fn registry_allowed(token: Option<&str>, presented: Option<&str>, peer: IpAddr) -> bool {
        auth::authorize(token, &[None, None], presented, peer, auth::Route::Admin).is_ok()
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
