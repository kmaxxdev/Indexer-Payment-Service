//! EVM deposit indexer (library), multi-tenant — one instance per chain
//! (`EVM_CHAIN=ethereum|bsc|polygon|base|arbitrum|optimism`).
//!
//! Follows final blocks over JSON-RPC, matches every native value transfer and every Transfer of
//! the configured tokens against a watched-address set held in memory (one map for ALL tenants),
//! and emits deposit events to a durable Redis stream **per tenant** (`<chain>:deposits:<name>`;
//! at-least-once, the consumer dedupes). RPC cost is per block, not per address: one head call per
//! poll, one `eth_getLogs` per range (plus one by block hash for a block its answer may have
//! stopped short of, see `follower::prove_complete`), one `eth_getBlockByNumber` per block
//! (EVM_NATIVE) and one receipt per native match. A copy of services/tron-indexer with the TRON
//! specifics replaced; the HTTP registry API and the stream message are the same.
//!
//! Storage split (so the service is portable into any infra):
//!  - Each tenant's Postgres (`TENANT_<N>_DATABASE_URL`) is **read-only** — its watched set is
//!    cold-loaded via `TENANT_<N>_SQL` (first column = hex address), its service wallets
//!    (treasury / hotwallet / gaswallet) via the optional `TENANT_<N>_SERVICE_SQL` (`type, address`).
//!    The indexer owns no schema and writes nothing there.
//!  - Redis/Dragonfly (`DRAGONFLY_URL`, the indexer's OWN) holds the follower cursor
//!    (`evm:<chain>:cursor`), the balances-mode baselines (`evm:<chain>:bal:block`,
//!    `evm:<chain>:bal`), every tenant's output stream and the optional hub copy
//!    (HUB_DEPOSITS_STREAM). Projects connect here to read.
//!
//! Native deposits: EVM_NATIVE_MODE=blocks (the Ethereum default) reads every block (the cost grows
//! with the chain); balances (every other chain's default, `balances.rs`) reads the watched deposit
//! addresses' balances each round and only the blocks where one changed (the cost grows with the
//! watched set).
//!
//! Registry access: INDEXER_ADMIN_TOKEN may do everything; a project token (its sha256 is
//! `TENANT_<id>_TOKEN_SHA256`) only the `/watch` routes of its own tenant.

use std::collections::{BTreeMap, HashSet};
use std::net::{IpAddr, SocketAddr};
use std::sync::atomic::{AtomicBool, AtomicU64, AtomicU8, Ordering};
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
use sqlx::postgres::PgPoolOptions;
use sha2::{Digest, Sha256};
use sqlx::PgPool;
use subtle::{Choice, ConditionallySelectable, ConstantTimeEq};

pub mod balances;
pub mod balstore;
pub mod config;
pub mod deposit;
pub mod emit;
pub mod evm;
pub mod follower;
pub mod matcher;
pub mod model;
pub mod provider;
pub mod reader;
pub mod state;
pub mod stats;
pub mod store;
pub mod supervise;
pub mod window;

use balstore::BalanceStore;
use config::{Config, TenantCfg};
use emit::DepositSink;
use follower::Scope;
use matcher::{Group, GroupAdd, Matcher};
use provider::RpcProvider;
use state::CursorStore;
use stats::{Method, Stats};
use window::Window;

/// One tenant (project) served by the indexer, resolved at boot. `idx` is the position in
/// `App.tenants` and doubles as the owner bit in the matcher's mask. `pg` is a lazy pool to the
/// tenant's own read-only Postgres; `stream` is its output stream on the indexer's Dragonfly.
pub struct Tenant {
    pub id: u32,
    pub idx: usize,
    pub name: String,
    pub sql: String,
    /// `TENANT_<N>_SERVICE_SQL`: the service wallets, merged into their groups at every load.
    pub service_sql: Option<String>,
    pub stream: String,
    pub pg: PgPool,
    /// sha256 of the project token that may use this tenant's `/watch` routes.
    pub token_sha256: Option<[u8; 32]>,
    /// Whether this tenant's watched set has been loaded from its DB at least once (the query ran
    /// without error). While any tenant is not loaded, the follower reads on from where it
    /// resumed at boot (the boot rewind's start) only as far as the recent window reaches back, and
    /// the saved cursor stays at the boot cursor: its first load back-fills everything this
    /// process read, the boot rewind included, from the window.
    pub loaded: AtomicBool,
}

impl Tenant {
    /// A tenant with a lazy pool (nothing connects until the first query).
    pub fn new(idx: usize, tc: &TenantCfg, loaded: bool) -> anyhow::Result<Self> {
        let pg = PgPoolOptions::new()
            .max_connections(3)
            .connect_lazy(&tc.database_url)
            .with_context(|| format!("tenant `{}` database url", tc.name))?;
        Ok(Self {
            id: tc.id,
            idx,
            name: tc.name.clone(),
            sql: tc.sql.clone(),
            service_sql: tc.service_sql.clone(),
            stream: tc.stream.clone(),
            pg,
            token_sha256: tc.token_sha256,
            loaded: AtomicBool::new(loaded),
        })
    }
}

/// Follower phases (`App.follower_phase`). `/health` is ok only while FOLLOWING.
pub const PHASE_STOPPED: u8 = 0;
pub const PHASE_STARTING: u8 = 1;
pub const PHASE_FOLLOWING: u8 = 2;

/// `App.boot_cursor` before the follower first resolved its cursor.
pub const UNSET: u64 = u64::MAX;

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
    pub provider: RpcProvider,
    pub sink: Arc<dyn DepositSink>,
    pub cursor: Arc<dyn CursorStore>,
    pub matcher: Matcher,
    /// Candidate transfers of the last `EVM_RECENT_BLOCKS` blocks read (back-fill source).
    pub window: Mutex<Window>,
    pub tenants: Vec<Arc<Tenant>>,
    /// Index into `tenants` used by `/watch` when no `?name=` is supplied.
    pub default_tenant_idx: usize,
    pub stats: Arc<Stats>,
    /// The followed (final) head.
    pub head: AtomicU64,
    /// The last block whose deposits are all delivered.
    pub last_block: AtomicU64,
    /// The cursor last saved (may sit below `last_block` while a back-fill or a tenant load holds
    /// it, and above it right after a restart, while the boot rewind is read again).
    pub saved_cursor: AtomicU64,
    /// The saved cursor this process booted from (`UNSET` until the follower resolved it). The
    /// follower starts EVM_BOOT_REWIND blocks below it.
    pub boot_cursor: AtomicU64,
    /// The block the follower resumed from at boot: the boot cursor minus EVM_BOOT_REWIND (the boot
    /// cursor itself on a first run). Stored before `boot_cursor`; `UNSET` until then.
    pub boot_resume: AtomicU64,
    /// PHASE_*: stopped (not running / being restarted), starting (resolving the cursor), following.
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
    /// Why the follower is holding (a tenant not loaded yet), for `/health` and `/status`.
    paused: Mutex<Option<String>>,
    /// Blocks with back-filled transfers not delivered yet (block → count): the saved cursor stays
    /// below the lowest.
    holds: Mutex<BTreeMap<u64, usize>>,
    /// Serialises cursor saves, so a hold is never overwritten by a save computed before it.
    cursor_lock: tokio::sync::Mutex<()>,
    /// Balances mode: where the baselines persist (Dragonfly; in memory until `with_balance_store`).
    pub bal_store: Arc<dyn BalanceStore>,
    /// Balances mode: when the scanner started and last completed a round (ms since the epoch).
    pub bal_started_ms: AtomicU64,
    pub bal_last_ok_ms: AtomicU64,
    /// Balances mode: what `/status` shows, and the recent alerts.
    pub bal_status: Mutex<balances::BalanceStatus>,
    pub bal_alerts: Mutex<std::collections::VecDeque<balances::BalanceAlert>>,
}

/// A snapshot of the follower's liveness, judged by `health_verdict`.
#[derive(Clone, Copy, Debug)]
pub struct Liveness {
    pub phase: u8,
    pub head: u64,
    pub head_polled_at_ms: u64,
    pub head_moved_at_ms: u64,
    pub last_block: u64,
    pub last_advance_at_ms: u64,
}

impl App {
    pub fn new(
        cfg: Config,
        provider: RpcProvider,
        sink: Arc<dyn DepositSink>,
        cursor: Arc<dyn CursorStore>,
        matcher: Matcher,
        tenants: Vec<Arc<Tenant>>,
    ) -> Self {
        // /watch without ?name= → tenant id 0, or the first
        let default_tenant_idx = tenants.iter().position(|t| t.id == cfg.default_tenant_id).unwrap_or(0);
        let stats = provider.stats.clone();
        let window = Mutex::new(Window::new(cfg.recent_blocks));
        Self {
            cfg,
            provider,
            sink,
            cursor,
            matcher,
            window,
            tenants,
            default_tenant_idx,
            stats,
            head: AtomicU64::new(0),
            last_block: AtomicU64::new(0),
            saved_cursor: AtomicU64::new(0),
            boot_cursor: AtomicU64::new(UNSET),
            boot_resume: AtomicU64::new(UNSET),
            follower_phase: AtomicU8::new(PHASE_STOPPED),
            head_polled_at_ms: AtomicU64::new(0),
            head_moved_at_ms: AtomicU64::new(0),
            last_advance_at_ms: AtomicU64::new(0),
            follower_restarts: Arc::new(AtomicU64::new(0)),
            paused: Mutex::new(None),
            holds: Mutex::new(BTreeMap::new()),
            cursor_lock: tokio::sync::Mutex::new(()),
            bal_store: Arc::new(balstore::MemBalanceStore::default()),
            bal_started_ms: AtomicU64::new(0),
            bal_last_ok_ms: AtomicU64::new(0),
            bal_status: Mutex::new(balances::BalanceStatus::default()),
            bal_alerts: Mutex::new(std::collections::VecDeque::new()),
        }
    }

    /// Keep the balances-mode baselines in `store` (the indexer's Dragonfly in production).
    pub fn with_balance_store(mut self, store: Arc<dyn BalanceStore>) -> Self {
        self.bal_store = store;
        self
    }

    /// Balances mode: how long without a successful round before `/health` fails (five scan
    /// intervals, at least a minute).
    pub fn balance_stale(&self) -> Duration {
        (self.cfg.balance_scan * 5).max(Duration::from_secs(60))
    }

    fn liveness(&self) -> Liveness {
        Liveness {
            phase: self.follower_phase.load(Ordering::Relaxed),
            head: self.head.load(Ordering::Relaxed),
            head_polled_at_ms: self.head_polled_at_ms.load(Ordering::Relaxed),
            head_moved_at_ms: self.head_moved_at_ms.load(Ordering::Relaxed),
            last_block: self.last_block.load(Ordering::Relaxed),
            last_advance_at_ms: self.last_advance_at_ms.load(Ordering::Relaxed),
        }
    }

    pub fn paused(&self) -> Option<String> {
        self.paused.lock().unwrap_or_else(|p| p.into_inner()).clone()
    }

    pub fn set_paused(&self, why: Option<String>) {
        let mut p = self.paused.lock().unwrap_or_else(|p| p.into_inner());
        if *p != why {
            match &why {
                Some(w) => tracing::warn!("follower {w}"),
                None if p.is_some() => tracing::info!("follower resumed"),
                None => {}
            }
            *p = why;
        }
    }

    /// Hold these blocks: the saved cursor stays below them until `release`d.
    pub fn hold(&self, blocks: impl IntoIterator<Item = u64>) {
        let mut h = self.holds.lock().unwrap_or_else(|p| p.into_inner());
        for b in blocks {
            *h.entry(b).or_insert(0) += 1;
        }
    }

    pub fn release(&self, blocks: impl IntoIterator<Item = u64>) {
        let mut h = self.holds.lock().unwrap_or_else(|p| p.into_inner());
        for b in blocks {
            if let Some(n) = h.get_mut(&b) {
                *n -= 1;
                if *n == 0 {
                    h.remove(&b);
                }
            }
        }
    }

    fn hold_floor(&self) -> Option<u64> {
        self.holds.lock().unwrap_or_else(|p| p.into_inner()).keys().next().copied()
    }

    fn boot(&self) -> Option<u64> {
        Some(self.boot_cursor.load(Ordering::Relaxed)).filter(|b| *b != UNSET)
    }

    fn unloaded_tenant(&self) -> Option<&Arc<Tenant>> {
        self.tenants.iter().find(|t| !t.loaded.load(Ordering::Relaxed))
    }

    /// While a tenant has not loaded its addresses: `(its name, the last block the follower may
    /// read)` — the block it resumed from at boot plus the window, so the window still reaches
    /// back to the boot rewind's first block when the tenant loads, and its first load back-fills
    /// everything this process read (a transfer the last run read to an address it did not watch
    /// yet is found only there). With the default EVM_BOOT_REWIND (= the window) the follower
    /// holds at the boot cursor until then.
    pub fn load_cap(&self) -> Option<(String, u64)> {
        let t = self.unloaded_tenant()?;
        // never above the boot cursor (`boot_resume` is stored before it, UNSET = u64::MAX)
        let start = self.boot()?.min(self.boot_resume.load(Ordering::Relaxed));
        Some((t.name.clone(), start.saturating_add(self.cfg.recent_blocks)))
    }

    /// Save the cursor for a follower at `last`, but never above a held block (minus one) or,
    /// while a tenant is not loaded, above the boot cursor. Never below the boot cursor either:
    /// every block this process read below it (the boot rewind, a reorg rewind) and every held
    /// block lies within EVM_BOOT_REWIND of it, and a restart reads that far back again, while a
    /// lower save would move the rewind further back on each restart during a catch-up. Returns
    /// the value saved.
    pub async fn persist_cursor(&self, last: u64) -> anyhow::Result<u64> {
        let _g = self.cursor_lock.lock().await;
        let Some(boot) = self.boot() else {
            // the follower has not resolved a cursor yet: there is nothing to hold
            return Ok(self.saved_cursor.load(Ordering::Relaxed));
        };
        let mut c = last;
        if let Some(h) = self.hold_floor() {
            c = c.min(h.saturating_sub(1));
        }
        if self.unloaded_tenant().is_some() {
            c = c.min(boot);
        }
        let c = c.max(boot);
        self.cursor.save(c).await?;
        self.saved_cursor.store(c, Ordering::Relaxed);
        Ok(c)
    }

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

/// Is the follower doing its job? `Err(reason)` when it is not running or has never seen the
/// head; otherwise ok while the cursor advanced within `stale_ms` (this also covers a long
/// catch-up, which does not re-poll the head until it reaches it). When the cursor has not moved
/// for `stale_ms`: no successful head poll for that long, a head that stopped moving (node out of
/// sync, or finality stalled), or a cursor stuck behind the head (a range that keeps failing to be
/// read, emitted or saved, or a hold for a tenant that has not loaded).
pub fn health_verdict(l: &Liveness, now_ms: u64, stale_ms: u64) -> Result<(), String> {
    if l.phase != PHASE_FOLLOWING {
        return Err(format!("follower {}", phase_name(l.phase)));
    }
    if l.head == 0 || l.head_polled_at_ms == 0 {
        return Err("head not polled yet".into());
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
        return Err(format!("the node's final head has not moved from block {} for {}s (node out of sync?)", l.head, head_still / 1000));
    }
    if l.last_block < l.head {
        return Err(format!(
            "cursor stuck at block {} for {}s ({} blocks behind the final head)",
            l.last_block,
            idle / 1000,
            l.head - l.last_block
        ));
    }
    Ok(())
}

/// Boot: connect, cold-load each tenant's watched set, spawn the follower, serve the API.
pub async fn run() -> anyhow::Result<()> {
    let cfg = Config::from_env()?;
    let stats = Arc::new(Stats::default());
    let provider = RpcProvider::new(&cfg, stats)?;
    tracing::info!(
        chain = cfg.chain.name(),
        chain_id = cfg.chain_id,
        endpoints = ?provider.labels(),
        tokens = ?cfg.tokens.iter().map(|t| format!("{}:{}:{}", t.symbol, t.contract_checksum, t.decimals)).collect::<Vec<_>>(),
        native = cfg.native,
        native_mode = cfg.native_mode.name(),
        balance_scan_secs = cfg.balance_scan.as_secs(),
        balance_batch = cfg.balance_batch,
        finality = %cfg.finality.label(),
        poll_ms = cfg.poll_interval.as_millis() as u64,
        max_range = cfg.max_range,
        recent_blocks = cfg.recent_blocks,
        boot_rewind = cfg.boot_rewind,
        tenants = cfg.tenants.len(),
        "evm-indexer starting"
    );
    if cfg.recent_blocks == 0 {
        tracing::warn!("EVM_RECENT_BLOCKS=0 — newly watched addresses are NOT back-filled");
    }
    let reload_every = cfg.reload_every(None);
    if reload_every < cfg.reload_interval {
        tracing::warn!(
            configured_ms = cfg.reload_interval.as_millis() as u64,
            reload_every_ms = reload_every.as_millis() as u64,
            window_secs = cfg.window_span(None).as_secs(),
            "the tenant reload runs at least twice per window span (EVM_RECENT_BLOCKS × block time), so an address only the reload finds is still back-filled: reloading more often than INDEXER_RELOAD_INTERVAL_MS says"
        );
    }
    if reload_every > cfg.reload_interval {
        tracing::warn!(
            configured_ms = cfg.reload_interval.as_millis() as u64,
            reload_every_ms = reload_every.as_millis() as u64,
            "INDEXER_RELOAD_INTERVAL_MS is below the floor: each reload runs every tenant's query against its database, so it runs every {} s",
            config::RELOAD_FLOOR.as_secs()
        );
    }
    if !cfg.reload_interval.is_zero() && cfg.recent_blocks > 0 && config::RELOAD_FLOOR > cfg.window_span(None) / 2 {
        tracing::warn!(
            window_secs = cfg.window_span(None).as_secs(),
            "the window (EVM_RECENT_BLOCKS × block time) spans less than twice the reload floor ({} s): an address only the reload finds may have left it by then — raise EVM_RECENT_BLOCKS",
            config::RELOAD_FLOOR.as_secs()
        );
    }
    // Every endpoint that answers must serve this chain: refuse to start otherwise.
    provider.verify_chain().await?;

    // The indexer's OWN redis (cursor + every tenant's output stream). Essential — fail boot if it
    // can't be reached. Bounded timeouts: the crate's default retry waits minutes before giving up,
    // and a server that accepts but never answers would hang an XADD (a timed-out XADD that did
    // land is re-emitted: the consumer dedupes).
    let redis_cfg = redis::aio::ConnectionManagerConfig::new()
        .set_number_of_retries(3)
        .set_max_delay(2_000)
        .set_connection_timeout(Duration::from_secs(5))
        .set_response_timeout(Duration::from_secs(10));
    let redis = redis::Client::open(cfg.dragonfly_url.clone())?
        .get_connection_manager_with_config(redis_cfg)
        .await
        .context("connect dragonfly")?;
    let sink: Arc<dyn DepositSink> = Arc::new(emit::RedisSink::new(redis.clone()).with_hub(cfg.hub_stream.clone(), cfg.hub_maxlen));
    let cursor: Arc<dyn CursorStore> = Arc::new(state::RedisCursor::new(redis.clone(), cfg.cursor_key()));
    let bal_store: Arc<dyn BalanceStore> = Arc::new(balstore::RedisBalanceStore::new(redis, cfg.balance_keys()));
    let matcher = Matcher::new();

    // Each tenant: a LAZY pool to its read-only Postgres (a momentarily-down project DB never
    // blocks boot), then its watched set cold-loaded into the shared matcher under its owner bit
    // BEFORE the follower starts, so a restart resuming from the saved cursor misses nothing.
    let mut tenants: Vec<Arc<Tenant>> = Vec::with_capacity(cfg.tenants.len());
    for (idx, tc) in cfg.tenants.iter().enumerate() {
        let t = Tenant::new(idx, tc, false)?;
        match cold_load(&t.pg, &t.sql, &matcher, idx).await {
            Ok(n) => {
                tracing::info!(tenant = %t.name, id = t.id, stream = %t.stream, loaded = n, "tenant cold-loaded");
                t.loaded.store(true, Ordering::Relaxed);
                // the service wallets right after (the window is empty: nothing to back-fill). A
                // failed cold load skips them, not to wait out a down database twice: its retry
                // (`load_until_loaded` → `reload_tenant`) runs both within seconds.
                load_service(&t, &matcher).await;
            }
            Err(e) => tracing::error!(
                tenant = %t.name, id = t.id,
                "tenant cold-load FAILED at boot ({e:#}) — retrying; the follower holds within the recent window until it loads"
            ),
        }
        tenants.push(Arc::new(t));
    }
    tracing::info!(watched = matcher.len(), tenants = tenants.len(), "cold-load complete");
    if tenants.is_empty() {
        tracing::warn!(
            "no tenants configured — the follower will scan the chain but emit nothing. \
             Set TENANT_IDS + per-tenant TENANT_<N>_NAME/DATABASE_URL and restart to enable deposit detection."
        );
    }

    let port = cfg.port;
    let app = Arc::new(App::new(cfg, provider, sink, cursor, matcher, tenants).with_balance_store(bal_store));

    if app.cfg.admin_token.is_none() {
        tracing::warn!("INDEXER_ADMIN_TOKEN is not set — the registry API (/watch, /reload) only accepts loopback callers (and project tokens)");
    }
    if let Some(h) = &app.cfg.hub_stream {
        tracing::info!(stream = %h, maxlen = app.cfg.hub_maxlen, "every deposit is also written to the hub stream");
    }

    // The follower is supervised: if it ever ends (error, panic) it is restarted with backoff, and
    // /health reports 503 until it is following again.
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

    // Balances mode: native deposits from the deposit addresses' balances, supervised the same way.
    if app.cfg.native_balances() {
        let sup_app = app.clone();
        tokio::spawn(async move {
            supervise::supervise(
                "balance scanner",
                supervise::Backoff::new(Duration::from_secs(1), Duration::from_secs(60)),
                Arc::new(AtomicU64::new(0)),
                || {},
                move || balances::run(sup_app.clone()),
            )
            .await
        });
    }

    // A tenant that did not load at boot is retried until it does (not only on the slow reload).
    for idx in 0..app.tenants.len() {
        if !app.tenants[idx].loaded.load(Ordering::Relaxed) {
            let a = app.clone();
            tokio::spawn(async move { load_until_loaded(a, idx).await });
        }
    }

    // Safety net behind request-driven /watch: periodically re-run each tenant's query and merge in
    // any addresses that bypassed /watch (back-filled from the window). Merge-only. At least twice
    // per window span (Config::reload_every), measured from the window once it is full.
    if !app.cfg.reload_interval.is_zero() && !app.tenants.is_empty() {
        let reload_app = app.clone();
        let boot_count = app.matcher.len();
        tokio::spawn(async move {
            let mut reloads: u64 = 0;
            loop {
                // the cold load already ran at boot: the first reload comes one period later
                let every = reload_app.cfg.reload_every(window_span(&reload_app));
                tokio::time::sleep(every).await;
                reloads += 1;
                let (rows, new_this_cycle) = reload_all(&reload_app).await;
                let current = reload_app.matcher.len();
                tracing::info!(
                    boot = boot_count,
                    current,
                    added = current.saturating_sub(boot_count),
                    new_this_cycle,
                    rows,
                    reloads,
                    every_ms = every.as_millis() as u64,
                    collisions = reload_app.matcher.collisions(),
                    "watched-set reload status"
                );
            }
        });
        tracing::info!(interval_ms = app.cfg.reload_every(None).as_millis() as u64, "periodic watched-set reload enabled");
    }

    {
        let a = app.clone();
        tokio::spawn(async move { summary_loop(a).await });
    }

    let router = router(app);
    let addr = format!("0.0.0.0:{port}");
    let listener = tokio::net::TcpListener::bind(&addr).await?;
    tracing::info!("evm-indexer listening on http://{addr}");
    // Peer addresses are needed by the registry guard (loopback-only when no token is set).
    axum::serve(listener, router.into_make_service_with_connect_info::<SocketAddr>()).await?;
    Ok(())
}

/// The HTTP API (the tron-indexer's routes and JSON shapes).
pub fn router(app: Arc<App>) -> Router {
    Router::new()
        .route("/health", get(health))
        .route("/status", get(status))
        .route("/watch", post(watch))
        .route("/watch/bulk", post(watch_bulk))
        .route("/watch/count", get(watch_count))
        .route("/watch/:address", delete(unwatch))
        .route("/reload", post(reload))
        .with_state(app)
}

/// The chain time the window spans, once it is full (None before).
fn window_span(app: &App) -> Option<Duration> {
    app.window.lock().unwrap_or_else(|p| p.into_inner()).span()
}

/// Once a minute at info: what the follower did and what it cost.
async fn summary_loop(app: Arc<App>) {
    let mut tick = tokio::time::interval(Duration::from_secs(60));
    tick.tick().await;
    loop {
        tick.tick().await;
        let s = app.stats.take();
        let head = app.head.load(Ordering::Relaxed);
        let last = app.last_block.load(Ordering::Relaxed);
        let (window_blocks, window_candidates) = {
            let w = app.window.lock().unwrap_or_else(|p| p.into_inner());
            (w.blocks(), w.candidates())
        };
        tracing::info!(
            blocks = s.blocks,
            logs = s.logs,
            matches = s.matches,
            emitted = s.emitted,
            reverted = s.reverted,
            get_block = s.calls_of(Method::GetBlockByNumber),
            get_logs = s.calls_of(Method::GetLogs),
            receipts = s.calls_of(Method::GetReceipt),
            chain_id = s.calls_of(Method::ChainId),
            native_mode = if app.cfg.native { app.cfg.native_mode.name() } else { "off" },
            balance_calls = s.calls_of(Method::Call),
            bisect_calls = s.calls_of(Method::GetBalance),
            rounds = s.rounds,
            bal_alerts = s.bal_alerts,
            credits_est = s.credits(),
            head,
            last,
            lag = head.saturating_sub(last),
            watched = app.matcher.len(),
            window_blocks,
            window_candidates,
            endpoint = %app.provider.active_label(),
            "last minute"
        );
    }
}

/// Run one tenant's watched-address query and add the results to the matcher under its owner
/// bit. Returns rows loaded on success; `Err` if the query couldn't run (table missing yet, DB
/// down). The in-memory set is left intact on error (addresses can still arrive via /watch).
async fn cold_load(pg: &PgPool, query: &str, matcher: &Matcher, idx: usize) -> anyhow::Result<usize> {
    let (seen, invalid) = store::stream_watched(pg, query, |batch| {
        matcher.load_deposits(batch.into_iter(), idx);
    })
    .await?;
    if invalid > 0 {
        tracing::warn!(invalid, "watched query: skipped undecodable addresses");
    }
    Ok(seen)
}

/// Re-run one tenant's query, add addresses that bypassed `/watch` to the live set (under its
/// owner bit), and back-fill them from the recent window. A tenant's first successful load (its
/// boot load failed) back-fills ALL its addresses. Then its service query (`reload_service`),
/// which never changes the outcome. Returns the deposits' `(rows_seen, new_count)`.
pub async fn reload_tenant(app: &Arc<App>, idx: usize) -> (usize, usize) {
    let r = reload_deposits(app, idx).await;
    reload_service(app, idx).await;
    r
}

async fn reload_deposits(app: &Arc<App>, idx: usize) -> (usize, usize) {
    let tenant = app.tenants[idx].clone();
    let was_loaded = tenant.loaded.load(Ordering::Relaxed);
    let mut new: Vec<evm::Addr20> = Vec::new();
    let mut n_new = 0usize;
    let res = store::stream_watched(&tenant.pg, &tenant.sql, |batch| {
        let fresh = app.matcher.load_deposits(batch.into_iter(), idx);
        n_new += fresh.len();
        // a first load back-fills the whole tenant; no need to keep millions of addresses
        if was_loaded {
            new.extend(fresh);
        }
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
            tracing::warn!(tenant = %tenant.name, "watched query failed ({e:#}) — keeping the current set");
            // The batches that did arrive are in the matcher already, so the next reload will not
            // see them as new: back-fill them now. (A first load that fails keeps the tenant
            // unloaded; its next load back-fills the whole tenant anyway.)
            if was_loaded && !new.is_empty() {
                let found = follower::backfill(app, idx, Scope::Only(new.into_iter().collect()));
                tracing::info!(tenant = %tenant.name, new = n_new, found, "reload: the addresses added before the query failed were back-filled from the recent window");
            }
            return (0, n_new);
        }
    };
    if was_loaded {
        if !new.is_empty() {
            let found = follower::backfill(app, idx, Scope::Only(new.into_iter().collect()));
            tracing::info!(tenant = %tenant.name, new = n_new, found, "reload: new addresses back-filled from the recent window");
        }
    } else {
        // Scan (and hold) BEFORE marking the tenant loaded, so the cursor never passes an
        // undelivered block in between.
        let found = follower::backfill(app, idx, Scope::Tenant);
        tenant.loaded.store(true, Ordering::Relaxed);
        tracing::info!(tenant = %tenant.name, rows = total, found, "tenant loaded — everything since boot back-filled from the recent window");
        let last = app.last_block.load(Ordering::Relaxed);
        if let Err(e) = app.persist_cursor(last).await {
            tracing::warn!("cursor save after the tenant load failed: {e:#} (the follower saves on its next range)");
        }
    }
    (total, n_new)
}

/// What one run of a tenant's service query did (`load_service`).
#[derive(Debug, Default)]
pub struct ServiceLoad {
    pub rows: usize,
    /// Newly recorded per group, in `Group::ALL` order (deposits always 0).
    pub added: [u64; 4],
    /// Rows whose type is not treasury / hotwallet / gaswallet (any case).
    pub skipped_type: usize,
    /// Rows of a service type whose address does not parse.
    pub invalid: u64,
    /// The addresses newly recorded in a group: what `/watch` would back-fill.
    pub fresh: HashSet<evm::Addr20>,
}

/// Sort service-query rows into `/watch`'s grouped work list (`Group::ALL` order, deposits left
/// empty). Returns the work and how many rows named no service group.
fn service_work(rows: Vec<(Option<String>, Option<String>)>) -> ([(Group, Vec<String>); 4], usize) {
    let mut work: [(Group, Vec<String>); 4] =
        [(Group::Deposits, Vec::new()), (Group::Treasury, Vec::new()), (Group::Hotwallet, Vec::new()), (Group::Gaswallet, Vec::new())];
    let mut skipped = 0usize;
    for (kind, address) in rows {
        let gi = match kind.as_deref().and_then(Group::parse) {
            Some(Group::Treasury) => 1,
            Some(Group::Hotwallet) => 2,
            Some(Group::Gaswallet) => 3,
            // a deposit address is never taken from here: TENANT_<N>_SQL owns that group
            Some(Group::Deposits) | None => {
                skipped += 1;
                continue;
            }
        };
        // a NULL address is pushed as "", which `apply_watch` counts invalid
        work[gi].1.push(address.unwrap_or_default());
    }
    (work, skipped)
}

/// Run a tenant's service query (`TENANT_<N>_SERVICE_SQL`) and merge its rows into the tenant's
/// treasury / hotwallet / gaswallet groups through `/watch`'s own path (`apply_watch`: the same
/// address parsing, detection bit and group bookkeeping). Merge-only: a wallet the query no longer
/// returns stays watched until `DELETE /watch`. None when no query is configured or it failed — a
/// warning, and nothing else changes (the deposit load, `loaded`, the cursor). Back-filling the
/// fresh addresses is the caller's (`reload_service`); at boot the window is still empty.
pub async fn load_service(tenant: &Tenant, matcher: &Matcher) -> Option<ServiceLoad> {
    let query = tenant.service_sql.as_deref()?;
    let rows = match store::fetch_service(&tenant.pg, query).await {
        Ok(r) => r,
        Err(e) => {
            tracing::warn!(tenant = %tenant.name, "service wallet query failed ({e:#}) — keeping the current service groups");
            return None;
        }
    };
    let n = rows.len();
    let (work, skipped_type) = service_work(rows);
    let (added, _rejected, invalid, fresh) = apply_watch(matcher, tenant.idx, &work);
    let l = ServiceLoad { rows: n, added, skipped_type, invalid, fresh };
    let count = |g| matcher.count_group(tenant.idx, g);
    let (treasury, hotwallet, gaswallet) = (count(Group::Treasury), count(Group::Hotwallet), count(Group::Gaswallet));
    let added: u64 = l.added.iter().sum();
    if l.skipped_type > 0 || l.invalid > 0 {
        tracing::warn!(
            tenant = %tenant.name, rows = l.rows, added, skipped_type = l.skipped_type, invalid = l.invalid, treasury, hotwallet, gaswallet,
            "service wallets loaded; skipped rows whose type is not treasury/hotwallet/gaswallet or whose address does not parse"
        );
    } else {
        tracing::info!(tenant = %tenant.name, rows = l.rows, added, treasury, hotwallet, gaswallet, "service wallets loaded");
    }
    Some(l)
}

/// `load_service` into the live set, then back-fill what it newly recorded from the recent window,
/// as `POST /watch` does.
pub async fn reload_service(app: &Arc<App>, idx: usize) -> Option<ServiceLoad> {
    let mut l = load_service(&app.tenants[idx], &app.matcher).await?;
    follower::backfill(app, idx, Scope::Only(std::mem::take(&mut l.fresh)));
    Some(l)
}

/// Reload every tenant. Returns aggregate `(rows_seen, new_count)`.
async fn reload_all(app: &Arc<App>) -> (usize, usize) {
    let mut rows = 0usize;
    let mut new = 0usize;
    for idx in 0..app.tenants.len() {
        let (r, n) = reload_tenant(app, idx).await;
        rows += r;
        new += n;
    }
    (rows, new)
}

/// Retry a tenant's load (5 s … 60 s) until its query runs.
async fn load_until_loaded(app: Arc<App>, idx: usize) {
    let mut backoff = supervise::Backoff::new(Duration::from_secs(5), Duration::from_secs(60));
    while !app.tenants[idx].loaded.load(Ordering::Relaxed) {
        tokio::time::sleep(backoff.next_delay()).await;
        reload_tenant(&app, idx).await;
    }
}

/// 200 while the follower is following and keeping up; 503 (with the reason) when it is not
/// running, has never seen the head, or the head / cursor went stale (`EVM_HEALTH_STALE_SECS`).
async fn health(State(app): State<Arc<App>>, ConnectInfo(peer): ConnectInfo<SocketAddr>, headers: HeaderMap) -> Response {
    if let Some(deny) = refuse_project_token(&app, &headers, peer.ip()) {
        return deny;
    }
    let l = app.liveness();
    match verdict(&app, &l, now_ms()) {
        Ok(()) => reply(StatusCode::OK, json!({"status": "ok", "follower": phase_name(l.phase), "head_block": l.head, "last_block": l.last_block})),
        Err(reason) => reply(
            StatusCode::SERVICE_UNAVAILABLE,
            json!({"status": "unhealthy", "reason": reason, "follower": phase_name(l.phase), "head_block": l.head, "last_block": l.last_block}),
        ),
    }
}

/// `health_verdict`, with the follower's hold reason appended when it explains a stuck cursor; in
/// balances mode also `balances::balance_verdict` (rounds must keep succeeding).
fn verdict(app: &App, l: &Liveness, now: u64) -> Result<(), String> {
    health_verdict(l, now, app.cfg.health_stale.as_millis() as u64).map_err(|r| match app.paused() {
        Some(p) if r.starts_with("cursor stuck") => format!("{r}: {p}"),
        _ => r,
    })?;
    if app.cfg.native_balances() {
        balances::balance_verdict(
            app.bal_started_ms.load(Ordering::Relaxed),
            app.bal_last_ok_ms.load(Ordering::Relaxed),
            now,
            app.balance_stale().as_millis() as u64,
        )?;
    }
    Ok(())
}

async fn status(State(app): State<Arc<App>>, ConnectInfo(peer): ConnectInfo<SocketAddr>, headers: HeaderMap) -> Response {
    if let Some(deny) = refuse_project_token(&app, &headers, peer.ip()) {
        return deny;
    }
    let l = app.liveness();
    let now = now_ms();
    let (head, last) = (l.head, l.last_block);
    let healthy = verdict(&app, &l, now);
    let window = {
        let w = app.window.lock().unwrap_or_else(|p| p.into_inner());
        json!({
            "blocks": w.blocks(), "candidates": w.candidates(), "oldest": w.oldest(), "newest": w.newest(), "capacity": app.cfg.recent_blocks,
            // null while filling
            "span_secs": w.span().map(|d| d.as_secs()),
        })
    };
    Json(json!({
        "network": app.cfg.chain.name(),
        "chain_id": app.cfg.chain_id,
        "head_block": head,
        "last_block": last,
        "saved_cursor": app.saved_cursor.load(Ordering::Relaxed),
        // unknown until the head has been polled — never a reassuring 0
        "lag": if head == 0 { Value::Null } else { json!(head.saturating_sub(last)) },
        "follower": phase_name(l.phase),
        "follower_restarts": app.follower_restarts.load(Ordering::Relaxed),
        "paused": app.paused(),
        "head_age_secs": if l.head_polled_at_ms == 0 { Value::Null } else { json!(now.saturating_sub(l.head_polled_at_ms) / 1000) },
        "healthy": healthy.is_ok(),
        "unhealthy_reason": healthy.err(),
        "watched": app.matcher.len(),
        "collisions": app.matcher.collisions(),
        "tokens": app.cfg.tokens.iter().map(|t| t.symbol.as_str()).collect::<Vec<_>>(),
        "native": app.cfg.native,
        "native_mode": app.cfg.native_mode.name(),
        "balances": if app.cfg.native_balances() {
            let st = app.bal_status.lock().unwrap_or_else(|p| p.into_inner()).clone();
            let last_ok = app.bal_last_ok_ms.load(Ordering::Relaxed);
            json!({
                "scan_secs": app.cfg.balance_scan.as_secs(),
                "round_block": st.round_block,
                "last_ok_age_secs": if last_ok == 0 { Value::Null } else { json!(now.saturating_sub(last_ok) / 1000) },
                "tracked": st.tracked,
                "nonzero": st.nonzero,
                "held": st.held,
                "batch": st.batch,
                "last_round_ms": st.last_round_ms,
                "last_changed": st.last_changed,
                "last_deposits": st.last_deposits,
                "last_deferred": st.last_deferred,
                "last_failed": st.last_failed,
                "alerts_total": app.stats.bal_alerts_total.load(Ordering::Relaxed),
                "alerts": app.bal_alerts.lock().unwrap_or_else(|p| p.into_inner()).iter().cloned().collect::<Vec<_>>(),
            })
        } else {
            Value::Null
        },
        "finality": app.cfg.finality.label(),
        "confirmations": app.cfg.finality.offset(),
        "window": window,
        "boot_rewind": app.cfg.boot_rewind,
        "reload_every_secs": app.cfg.reload_every(window_span(&app)).as_secs(),
        "rpc": app.provider.status(),
        "rpc_calls": app.stats.calls_total().into_iter().collect::<BTreeMap<_, _>>(),
        "tenants": app.tenants.iter().map(|t| json!({
            "id": t.id, "name": t.name, "stream": t.stream, "loaded": t.loaded.load(Ordering::Relaxed),
        })).collect::<Vec<_>>(),
        "hub_stream": app.cfg.hub_stream,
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
/// per-group arrays; multiple groups can be pushed in one request. Payments is the sole pusher (the
/// api pings single deposit addresses).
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

// The registry mutates the IN-MEMORY set only — durable ownership of watched addresses is each
// tenant's own DB (the TENANT_<N>_SQL source, and TENANT_<N>_SERVICE_SQL for the service groups).
// The reload backstop re-syncs from it.
// `?name=<tenant>` routes the address to that project; absent → the default tenant.

/// 400 if there are no tenants (bootstrap mode) or `?name=` names a tenant that doesn't exist;
/// otherwise the resolved index. The Err is the ready-to-return HTTP response by design (handlers
/// early-return it), hence the allow.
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

/// Apply a grouped push to the matcher. Returns (added[4], rejected[4], invalid, freshly-watched
/// addrs) in Group::ALL order.
fn apply_watch(matcher: &Matcher, idx: usize, work: &[(Group, Vec<String>); 4]) -> ([u64; 4], [u64; 4], u64, HashSet<evm::Addr20>) {
    let mut added = [0u64; 4];
    let mut rejected = [0u64; 4];
    let mut invalid = 0u64;
    let mut fresh: HashSet<evm::Addr20> = HashSet::new();
    for (gi, (group, addrs)) in work.iter().enumerate() {
        for a in addrs {
            match evm::parse_addr(a) {
                None => invalid += 1,
                Some(h20) => match matcher.add_grouped(h20, idx, *group) {
                    GroupAdd::Added => {
                        added[gi] += 1;
                        fresh.insert(h20);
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
/// per-group arrays; deposit addresses are unique per-tenant + across tenants, service groups
/// shared. Fresh addresses are back-filled from the recent window.
async fn watch(
    State(app): State<Arc<App>>,
    ConnectInfo(peer): ConnectInfo<SocketAddr>,
    headers: HeaderMap,
    Query(q): Query<TenantQuery>,
    Json(req): Json<WatchReq>,
) -> Response {
    let idx = match watch_tenant(&app, &headers, peer.ip(), q.tenant()) {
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
    follower::backfill(&app, idx, Scope::Only(fresh));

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
    let idx = match watch_tenant(&app, &headers, peer.ip(), q.tenant()) {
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
    follower::backfill(&app, idx, Scope::Only(fresh));
    reply(
        StatusCode::OK,
        json!({"tenant": app.tenants[idx].name, "added": added[0], "invalid": invalid, "watched": app.matcher.len()}),
    )
}

/// Per-group watched-address counts for a tenant — the payments reconciler compares these to its
/// own DB and pushes only the groups that drifted.
async fn watch_count(
    State(app): State<Arc<App>>,
    ConnectInfo(peer): ConnectInfo<SocketAddr>,
    headers: HeaderMap,
    Query(q): Query<TenantQuery>,
) -> Response {
    let idx = match watch_tenant(&app, &headers, peer.ip(), q.tenant()) {
        Ok(i) => i,
        Err(r) => return r,
    };
    reply(
        StatusCode::OK,
        json!({
            "network": app.cfg.chain.name(),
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
    let idx = match watch_tenant(&app, &headers, peer.ip(), q.tenant()) {
        Ok(i) => i,
        Err(r) => return r,
    };
    let Some(h20) = evm::parse_addr(&address) else {
        return reply(StatusCode::BAD_REQUEST, json!({"error": "invalid EVM address"}));
    };
    let removed = app.matcher.remove(&h20, idx);
    reply(
        StatusCode::OK,
        json!({"tenant": app.tenants[idx].name, "removed": removed, "watched": app.matcher.len()}),
    )
}

/// Re-run the watched query and merge it into the live set. `?name=<tenant>` reloads just that
/// tenant; absent reloads all tenants.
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
        None => reload_all(&app).await,
    };
    reply(StatusCode::OK, json!({"rows": rows, "new": new, "watched": app.matcher.len()}))
}

/// Constant-time string compare (a length mismatch returns early; the length is not secret).
fn ct_eq(a: &str, b: &str) -> bool {
    a.len() == b.len() && bool::from(a.as_bytes().ct_eq(b.as_bytes()))
}

/// May this caller use the registry API? With `INDEXER_ADMIN_TOKEN` set: only with a matching
/// `X-Indexer-Token` (constant-time). Without one (the dev stack): loopback callers only.
fn registry_allowed(token: Option<&str>, presented: Option<&str>, peer: IpAddr) -> bool {
    match token {
        Some(t) => ct_eq(presented.unwrap_or(""), t),
        None => peer.to_canonical().is_loopback(),
    }
}

/// Who is calling the registry API.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum Caller {
    /// INDEXER_ADMIN_TOKEN (or loopback without one): every route, any tenant.
    Admin,
    /// A project token: the `/watch` routes of this tenant (index into `App.tenants`) only.
    Tenant(usize),
}

/// The tenant whose token hash `presented` hashes to. Every configured hash is compared in
/// constant time, with no early exit on a match (the hashes are unique, so at most one matches).
pub fn tenant_of_token(hashes: &[Option<[u8; 32]>], presented: &str) -> Option<usize> {
    let digest: [u8; 32] = Sha256::digest(presented.as_bytes()).into();
    let mut found = 0u64;
    let mut any = Choice::from(0);
    for (i, h) in hashes.iter().enumerate() {
        // whether a tenant has a hash at all is configuration, not a secret
        let Some(h) = h else { continue };
        let eq = digest.ct_eq(h);
        found.conditional_assign(&(i as u64), eq);
        any |= eq;
    }
    bool::from(any).then_some(found as usize)
}

/// Classify a request: the admin token, else a project token, else (no admin token set) a
/// loopback caller as admin. None: refused.
pub fn caller(admin: Option<&str>, hashes: &[Option<[u8; 32]>], presented: Option<&str>, peer: IpAddr) -> Option<Caller> {
    if let (Some(t), Some(p)) = (admin, presented) {
        if ct_eq(p, t) {
            return Some(Caller::Admin);
        }
    }
    if let Some(i) = presented.and_then(|p| tenant_of_token(hashes, p)) {
        return Some(Caller::Tenant(i));
    }
    (admin.is_none() && registry_allowed(None, None, peer)).then_some(Caller::Admin)
}

fn caller_of(app: &App, headers: &HeaderMap, peer: IpAddr) -> Option<Caller> {
    let presented = headers.get("x-indexer-token").and_then(|h| h.to_str().ok());
    let hashes: Vec<Option<[u8; 32]>> = app.tenants.iter().map(|t| t.token_sha256).collect();
    caller(app.cfg.admin_token.as_deref(), &hashes, presented, peer)
}

fn unauthorized(app: &App, peer: IpAddr) -> Response {
    if app.cfg.admin_token.is_none() {
        tracing::warn!(%peer, "registry call refused: INDEXER_ADMIN_TOKEN is not set, so only loopback callers (and project tokens) are allowed");
    }
    reply(StatusCode::UNAUTHORIZED, json!({"error": "unauthorized"}))
}

fn forbidden() -> Response {
    reply(StatusCode::FORBIDDEN, json!({"error": "forbidden: a project token may only use the /watch routes of its own tenant"}))
}

/// The admin-only routes (`/reload`): 401 for an unknown caller, 403 for a project token.
fn admin_guard(app: &App, headers: &HeaderMap, peer: IpAddr) -> Option<Response> {
    match caller_of(app, headers, peer) {
        Some(Caller::Admin) => None,
        Some(Caller::Tenant(_)) => Some(forbidden()),
        None => Some(unauthorized(app, peer)),
    }
}

/// The open routes (`/health`, `/status`) stay open, but not to a project token.
fn refuse_project_token(app: &App, headers: &HeaderMap, peer: IpAddr) -> Option<Response> {
    matches!(caller_of(app, headers, peer), Some(Caller::Tenant(_))).then(forbidden)
}

/// The `/watch` routes: the tenant they act on. Admin: `?name=` (or the default); a project
/// token: its own tenant, and 403 when `?name=` / `?tenant=` names any other.
#[allow(clippy::result_large_err)]
fn watch_tenant(app: &App, headers: &HeaderMap, peer: IpAddr, name: Option<&str>) -> Result<usize, Response> {
    match caller_of(app, headers, peer) {
        None => Err(unauthorized(app, peer)),
        Some(Caller::Admin) => resolve_tenant(app, name),
        Some(Caller::Tenant(i)) => match name {
            Some(n) if !n.eq_ignore_ascii_case(&app.tenants[i].name) => Err(forbidden()),
            _ => Ok(i),
        },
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
            last_block: 1_000,
            last_advance_at_ms: now - 2_000,
        }
    }

    #[test]
    fn health_is_ok_while_following_and_keeping_up() {
        let now = 10_000_000;
        assert_eq!(health_verdict(&following(now), now, STALE), Ok(()));
    }

    #[test]
    fn health_fails_when_the_follower_is_not_running() {
        let now = 10_000_000;
        for phase in [PHASE_STOPPED, PHASE_STARTING] {
            let l = Liveness { phase, ..following(now) };
            let e = health_verdict(&l, now, STALE).unwrap_err();
            assert!(e.starts_with("follower "), "{e}");
        }
    }

    #[test]
    fn health_fails_before_the_first_head_poll() {
        let now = 10_000_000;
        let l = Liveness { head: 0, head_polled_at_ms: 0, head_moved_at_ms: 0, last_block: 0, ..following(now) };
        assert_eq!(health_verdict(&l, now, STALE).unwrap_err(), "head not polled yet");
    }

    #[test]
    fn health_fails_when_the_head_poll_goes_stale() {
        let now = 10_000_000;
        let old = now - STALE - 1;
        let l = Liveness { head_polled_at_ms: old, head_moved_at_ms: old, last_advance_at_ms: old, ..following(now) };
        assert!(health_verdict(&l, now, STALE).unwrap_err().contains("no successful head poll"));
    }

    #[test]
    fn a_long_catch_up_is_healthy_while_the_cursor_advances() {
        let now = 10_000_000;
        let l = Liveness { head: 100_000, head_polled_at_ms: now - 30 * 60_000, head_moved_at_ms: now - 30 * 60_000, last_block: 60_000, last_advance_at_ms: now - 500, ..following(now) };
        assert_eq!(health_verdict(&l, now, STALE), Ok(()));
    }

    #[test]
    fn an_idle_cursor_at_the_head_is_healthy_between_final_head_moves() {
        // Ethereum's finalized head jumps once per epoch: nothing to read in between
        let now = 10_000_000;
        let l = Liveness { head_moved_at_ms: now - 60_000, last_advance_at_ms: now - STALE - 1, ..following(now) };
        assert_eq!(health_verdict(&l, now, STALE), Ok(()));
    }

    #[test]
    fn health_fails_when_the_node_head_stops_moving() {
        let now = 10_000_000;
        let l = Liveness { head_moved_at_ms: now - STALE - 1, last_advance_at_ms: now - STALE - 1, ..following(now) };
        assert!(health_verdict(&l, now, STALE).unwrap_err().contains("has not moved"));
    }

    #[test]
    fn health_fails_when_the_cursor_is_stuck_behind_the_head() {
        let now = 10_000_000;
        let l = Liveness { last_block: 500, last_advance_at_ms: now - STALE - 1, ..following(now) };
        assert!(health_verdict(&l, now, STALE).unwrap_err().contains("cursor stuck at block 500"));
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

    #[test]
    fn service_rows_sort_into_the_service_groups_only() {
        let row = |t: Option<&str>, a: Option<&str>| (t.map(str::to_string), a.map(str::to_string));
        let rows = vec![
            row(Some("Treasury"), Some("0xaa")),
            row(Some("HOTWALLET"), Some("0xbb")),
            row(Some(" gaswallet "), None),
            row(Some("deposits"), Some("0xcc")),
            row(Some("cold"), Some("0xdd")),
            row(None, Some("0xee")),
        ];
        let (work, skipped) = service_work(rows);
        assert_eq!(skipped, 3, "deposits, an unknown type and a NULL type");
        let groups: Vec<(Group, Vec<String>)> = work.into_iter().collect();
        assert_eq!(
            groups,
            vec![
                (Group::Deposits, vec![]),
                (Group::Treasury, vec!["0xaa".to_string()]),
                (Group::Hotwallet, vec!["0xbb".to_string()]),
                (Group::Gaswallet, vec![String::new()]),
            ],
            "a NULL address is left for apply_watch to count invalid"
        );
        let m = Matcher::new();
        let (added, _, invalid, fresh) = apply_watch(&m, 0, &service_work(vec![row(Some("treasury"), Some(&format!("0x{}", "AB".repeat(20)))), row(Some("gaswallet"), None)]).0);
        assert_eq!((added, invalid, fresh.len()), ([0, 1, 0, 0], 1, 1));
        assert_eq!(m.count_group(0, Group::Treasury), 1);
        assert!(m.deposit_addresses().is_empty(), "service wallets stay out of balances mode");
    }

    fn sha(token: &str) -> [u8; 32] {
        Sha256::digest(token.as_bytes()).into()
    }

    #[test]
    fn a_project_token_is_its_tenant_and_the_admin_token_stays_admin() {
        let lo: IpAddr = "127.0.0.1".parse().unwrap();
        let lan: IpAddr = "10.0.0.7".parse().unwrap();
        let hashes = [Some(sha("zenith-tok")), None, Some(sha("polaris-tok"))];
        assert_eq!(caller(Some("s3cret"), &hashes, Some("s3cret"), lan), Some(Caller::Admin));
        assert_eq!(caller(Some("s3cret"), &hashes, Some("zenith-tok"), lan), Some(Caller::Tenant(0)));
        assert_eq!(caller(Some("s3cret"), &hashes, Some("polaris-tok"), lo), Some(Caller::Tenant(2)), "loopback does not widen a project token");
        assert_eq!(caller(Some("s3cret"), &hashes, Some("other"), lan), None);
        assert_eq!(caller(Some("s3cret"), &hashes, None, lo), None);
        // no admin token: loopback is admin, a project token still works from anywhere
        assert_eq!(caller(None, &hashes, None, lo), Some(Caller::Admin));
        assert_eq!(caller(None, &hashes, Some("polaris-tok"), lan), Some(Caller::Tenant(2)));
        assert_eq!(caller(None, &hashes, Some("polaris-tok"), lo), Some(Caller::Tenant(2)));
        assert_eq!(caller(None, &hashes, Some("x"), lan), None);
        // the hash itself is not a token
        assert_eq!(tenant_of_token(&hashes, &hex::encode(sha("zenith-tok"))), None);
        assert_eq!(tenant_of_token(&[None, None], "zenith-tok"), None);
    }
}
