//! JSON-RPC over HTTP with ordered failover.
//!
//! `EVM_RPC_URLS` is a preference list: every call goes to the first endpoint that is not cooling
//! down. A transport error, a timeout, a 5xx, a rate limit (429, or a JSON-RPC "request limit"
//! error; `Retry-After` is honoured) or a `null` where a block / receipt must exist cools that
//! endpoint down (exponential, per endpoint) and the call moves on to the next one; once the
//! cooldown is over the preferred endpoint is used again. Before an endpoint is used for the first
//! time it must answer `eth_chainId` with this chain's id; one that serves another chain is never
//! used (and at boot it refuses the start).
//!
//! The URLs are secrets (QuickNode puts the API key in the path): only `scheme://host` is ever
//! logged, and reqwest errors are stripped of their URL.
//!
//! Methods used: `eth_chainId`, `eth_getBlockByNumber`, `eth_getLogs` (by range, and by block hash
//! to prove a range answer complete), `eth_getTransactionReceipt`, and in balances mode `eth_call`
//! (the balance reader, `reader.rs`) and `eth_getBalance` (bisection).

use std::sync::atomic::{AtomicU64, AtomicUsize, Ordering};
use std::sync::{Arc, Mutex};
use std::time::Duration;

use anyhow::anyhow;
use serde_json::{json, Value};
use tokio::sync::Semaphore;
use tokio::time::Instant;

use crate::config::{Config, Finality};
use crate::evm::{self, Addr20, H256, U256};
use crate::model::{self, BlockTxs, FullBlock, Header, Log, Receipt};
use crate::reader;
use crate::stats::{Method, Stats};

/// The node refused an `eth_getLogs` range (too many results, range too wide, response too big) or
/// a balance-reader batch (out of gas under its `eth_call` gas cap, request or answer too big): the
/// caller splits it. Found with `anyhow::Error::downcast_ref`.
#[derive(Debug)]
pub struct RangeTooLarge(pub String);

impl std::fmt::Display for RangeTooLarge {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        write!(f, "eth_getLogs range refused: {}", self.0)
    }
}

impl std::error::Error for RangeTooLarge {}

/// The node no longer keeps the state of the asked block (a pruned, non-archive node): balances
/// mode then reads the blocks themselves. Found with `anyhow::Error::downcast_ref`.
#[derive(Debug)]
pub struct StateUnavailable(pub String);

impl std::fmt::Display for StateUnavailable {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        write!(f, "state not available: {}", self.0)
    }
}

impl std::error::Error for StateUnavailable {}

/// `scheme://host[:port]` of a URL: the only part of an RPC URL that may be logged.
pub fn url_label(url: &str) -> String {
    match reqwest::Url::parse(url) {
        Ok(u) => {
            let host = u.host_str().unwrap_or("?");
            match u.port() {
                Some(p) => format!("{}://{host}:{p}", u.scheme()),
                None => format!("{}://{host}", u.scheme()),
            }
        }
        Err(_) => "<invalid url>".to_string(),
    }
}

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
enum ChainCheck {
    Unknown,
    Ok,
    Wrong(u64),
}

struct EpState {
    chain: ChainCheck,
    /// Consecutive failures (drives the cooldown).
    fails: u32,
    cool_until: Option<Instant>,
}

struct Endpoint {
    url: String,
    label: String,
    state: Mutex<EpState>,
}

/// What one request to one endpoint produced.
enum Outcome {
    Ok(Value),
    RangeTooLarge(String),
    StateUnavailable(String),
    RateLimited(Option<u64>, String),
    Failed(String),
}

/// Why an endpoint is being cooled down.
enum Cool {
    Backoff,
    RateLimit(Option<u64>),
}

/// An endpoint's state for `/status`.
#[derive(Clone, Debug, serde::Serialize)]
pub struct EndpointStatus {
    pub endpoint: String,
    pub chain_ok: Option<bool>,
    pub consecutive_failures: u32,
    pub cooling_ms: u64,
}

pub struct RpcProvider {
    client: reqwest::Client,
    endpoints: Vec<Endpoint>,
    chain_id: u64,
    throttle: Option<Throttle>,
    next_id: AtomicU64,
    /// The endpoint the last call went to (a change is logged).
    active: AtomicUsize,
    /// First cooldown after a failure; doubles per consecutive failure (capped at `cool_max`).
    cool_base: Duration,
    cool_max: Duration,
    pub stats: Arc<Stats>,
}

impl RpcProvider {
    pub fn new(cfg: &Config, stats: Arc<Stats>) -> anyhow::Result<Self> {
        Self::from_parts(&cfg.rpc_urls, cfg.chain_id, cfg.rps, Duration::from_secs(2), Duration::from_secs(20), stats)
    }

    /// `cool_base` is the first cooldown of a failed endpoint (tests shorten it).
    pub fn from_parts(
        urls: &[String],
        chain_id: u64,
        rps: Option<f64>,
        cool_base: Duration,
        timeout: Duration,
        stats: Arc<Stats>,
    ) -> anyhow::Result<Self> {
        anyhow::ensure!(!urls.is_empty(), "no RPC endpoint");
        let client = reqwest::Client::builder().timeout(timeout).connect_timeout(Duration::from_secs(5)).build()?;
        Ok(Self {
            client,
            endpoints: urls
                .iter()
                .map(|u| Endpoint {
                    url: u.clone(),
                    label: url_label(u),
                    state: Mutex::new(EpState { chain: ChainCheck::Unknown, fails: 0, cool_until: None }),
                })
                .collect(),
            chain_id,
            throttle: rps.map(Throttle::new),
            next_id: AtomicU64::new(1),
            active: AtomicUsize::new(0),
            cool_base,
            cool_max: cool_base * 60,
            stats,
        })
    }

    /// The endpoint labels (scheme://host), in preference order.
    pub fn labels(&self) -> Vec<String> {
        self.endpoints.iter().map(|e| e.label.clone()).collect()
    }

    pub fn active_label(&self) -> String {
        self.endpoints[self.active.load(Ordering::Relaxed).min(self.endpoints.len() - 1)].label.clone()
    }

    pub fn status(&self) -> Vec<EndpointStatus> {
        let now = Instant::now();
        self.endpoints
            .iter()
            .map(|e| {
                let st = e.state.lock().unwrap_or_else(|p| p.into_inner());
                EndpointStatus {
                    endpoint: e.label.clone(),
                    chain_ok: match st.chain {
                        ChainCheck::Unknown => None,
                        ChainCheck::Ok => Some(true),
                        ChainCheck::Wrong(_) => Some(false),
                    },
                    consecutive_failures: st.fails,
                    cooling_ms: st.cool_until.map_or(0, |t| t.saturating_duration_since(now).as_millis() as u64),
                }
            })
            .collect()
    }

    fn state(&self, i: usize) -> std::sync::MutexGuard<'_, EpState> {
        self.endpoints[i].state.lock().unwrap_or_else(|p| p.into_inner())
    }

    fn succeeded(&self, i: usize) {
        let mut st = self.state(i);
        st.fails = 0;
        st.cool_until = None;
    }

    fn failed(&self, i: usize, why: Cool) {
        let mut st = self.state(i);
        st.fails = st.fails.saturating_add(1);
        let exp = self.cool_base.saturating_mul(1u32 << (st.fails - 1).min(10)).min(self.cool_max);
        let wait = match why {
            Cool::Backoff => exp,
            // Retry-After wins (capped at a minute); otherwise the same exponential
            Cool::RateLimit(Some(secs)) => Duration::from_secs(secs.clamp(1, 60)),
            Cool::RateLimit(None) => exp,
        };
        st.cool_until = Some(Instant::now() + wait);
    }

    /// The first endpoint (in preference order) that serves this chain, is not cooling down and is
    /// not in `exclude`; when all are cooling, wait for the one that is free first. None when every
    /// endpoint that serves this chain is excluded.
    async fn pick(&self, exclude: &[bool]) -> anyhow::Result<Option<usize>> {
        let now = Instant::now();
        let mut soonest: Option<(usize, Instant)> = None;
        let mut usable = false;
        for i in 0..self.endpoints.len() {
            let st = self.state(i);
            if matches!(st.chain, ChainCheck::Wrong(_)) {
                continue;
            }
            usable = true;
            if exclude.get(i).copied().unwrap_or(false) {
                continue;
            }
            match st.cool_until {
                Some(t) if t > now => {
                    if soonest.is_none_or(|(_, s)| t < s) {
                        soonest = Some((i, t));
                    }
                }
                _ => return Ok(Some(i)),
            }
        }
        anyhow::ensure!(usable, "no usable RPC endpoint: every one serves another chain");
        let Some((i, t)) = soonest else { return Ok(None) };
        tokio::time::sleep_until(t.min(now + Duration::from_secs(60))).await;
        Ok(Some(i))
    }

    /// Check (once) that endpoint `i` serves our chain. Ok(false) when it cannot be used now: it
    /// did not answer (cooled down, try another) or serves another chain (never used again).
    async fn ensure_chain(&self, i: usize) -> anyhow::Result<bool> {
        if self.state(i).chain == ChainCheck::Ok {
            return Ok(true);
        }
        match self.send(i, "eth_chainId", &json!([])).await {
            Outcome::Ok(v) => {
                let got = v.as_str().and_then(evm::parse_quantity);
                let mut st = self.state(i);
                match got {
                    Some(id) if id == self.chain_id => {
                        st.chain = ChainCheck::Ok;
                        st.fails = 0;
                        st.cool_until = None;
                        Ok(true)
                    }
                    Some(id) => {
                        st.chain = ChainCheck::Wrong(id);
                        tracing::error!(endpoint = %self.endpoints[i].label, chain_id = id, expected = self.chain_id, "RPC endpoint serves another chain — never used");
                        Ok(false)
                    }
                    None => {
                        drop(st);
                        self.failed(i, Cool::Backoff);
                        Ok(false)
                    }
                }
            }
            Outcome::RateLimited(ra, e) => {
                tracing::warn!(endpoint = %self.endpoints[i].label, "eth_chainId: {e}");
                self.failed(i, Cool::RateLimit(ra));
                Ok(false)
            }
            Outcome::Failed(e) | Outcome::RangeTooLarge(e) | Outcome::StateUnavailable(e) => {
                tracing::warn!(endpoint = %self.endpoints[i].label, "eth_chainId: {e}");
                self.failed(i, Cool::Backoff);
                Ok(false)
            }
        }
    }

    /// Boot check: every endpoint that answers must serve our chain. Err (refuse to start) when
    /// one serves another chain; one that does not answer is checked before its first use.
    pub async fn verify_chain(&self) -> anyhow::Result<()> {
        let mut verified = 0;
        for i in 0..self.endpoints.len() {
            self.ensure_chain(i).await?;
            let st = self.state(i).chain;
            match st {
                ChainCheck::Ok => verified += 1,
                ChainCheck::Wrong(id) => anyhow::bail!(
                    "RPC endpoint {} answers eth_chainId {id}, this indexer follows chain {} — refusing to start",
                    self.endpoints[i].label,
                    self.chain_id
                ),
                ChainCheck::Unknown => {
                    tracing::warn!(endpoint = %self.endpoints[i].label, "RPC endpoint did not answer eth_chainId at boot — it is checked before its first use")
                }
            }
        }
        tracing::info!(verified, endpoints = self.endpoints.len(), chain_id = self.chain_id, "RPC endpoints checked");
        Ok(())
    }

    /// One JSON-RPC request to endpoint `i`.
    async fn send(&self, i: usize, method: &str, params: &Value) -> Outcome {
        if let Some(t) = &self.throttle {
            t.acquire().await;
        }
        self.stats.count_call(Method::of(method));
        let ep = &self.endpoints[i];
        let id = self.next_id.fetch_add(1, Ordering::Relaxed);
        let body = json!({"jsonrpc": "2.0", "id": id, "method": method, "params": params});
        let resp = match self.client.post(&ep.url).json(&body).send().await {
            Ok(r) => r,
            // without_url: the URL carries the API key
            Err(e) => return Outcome::Failed(format!("{}: {method}: {}", ep.label, e.without_url())),
        };
        let status = resp.status();
        let retry_after = resp
            .headers()
            .get("retry-after")
            .and_then(|v| v.to_str().ok())
            .and_then(|s| s.trim().parse::<u64>().ok());
        let bytes = match resp.bytes().await {
            Ok(b) => b,
            Err(e) => return Outcome::Failed(format!("{}: {method}: reading the body: {}", ep.label, e.without_url())),
        };
        if status.as_u16() == 429 {
            return Outcome::RateLimited(retry_after, format!("{}: {method}: HTTP 429", ep.label));
        }
        let parsed: Option<Value> = serde_json::from_slice(&bytes).ok();
        // A JSON-RPC error object (some providers send it with a 4xx status).
        if let Some(err) = parsed.as_ref().and_then(|v| v.get("error")).filter(|e| !e.is_null()) {
            let code = err.get("code").and_then(Value::as_i64).unwrap_or(0);
            let msg = err.get("message").and_then(Value::as_str).unwrap_or("").to_string();
            return classify_rpc_error(method, code, &msg, &ep.label, retry_after);
        }
        if status.as_u16() == 413 {
            return Outcome::RangeTooLarge(format!("{}: {method}: HTTP 413 (request too large)", ep.label));
        }
        if !status.is_success() {
            return Outcome::Failed(format!("{}: {method}: HTTP {status}", ep.label));
        }
        let Some(mut v) = parsed else {
            return Outcome::Failed(format!("{}: {method}: the answer is not JSON", ep.label));
        };
        if v.get("id").and_then(Value::as_u64) != Some(id) {
            return Outcome::Failed(format!("{}: {method}: the answer carries another request id", ep.label));
        }
        match v.get_mut("result") {
            Some(r) => Outcome::Ok(r.take()),
            None => Outcome::Failed(format!("{}: {method}: no result", ep.label)),
        }
    }

    /// Call `method`, failing over across the endpoints. `need_result`: a `null` result means this
    /// node does not have the object yet (a lagging node) — try the next endpoint. `splittable`: an
    /// `eth_getLogs` range the node refuses goes back to the caller to split; a refused single block
    /// cannot be split, so that node does not serve logs (e.g. bsc-dataseed) — try the next one.
    async fn call(&self, method: &str, params: Value, need_result: bool, splittable: bool) -> anyhow::Result<Value> {
        self.call_checked(method, params, need_result, splittable, &|_| Ok(())).await
    }

    /// `call`, and an answer `check` refuses counts as a failure of that endpoint (cooled down, the
    /// call moves on): the balance reader's answer from a node that ignores state overrides.
    /// A node without the asked state answers `StateUnavailable` right away (it is healthy; the
    /// caller reads the blocks instead).
    async fn call_checked(
        &self,
        method: &str,
        params: Value,
        need_result: bool,
        splittable: bool,
        check: &(dyn Fn(&Value) -> Result<(), String> + Sync),
    ) -> anyhow::Result<Value> {
        let attempts = (self.endpoints.len() * 2 + 1).max(3);
        let mut last_err = String::new();
        // endpoints that said they do not keep the asked state: the others are asked first
        let mut no_state = vec![false; self.endpoints.len()];
        let mut state_err: Option<String> = None;
        for _ in 0..attempts {
            let Some(i) = self.pick(&no_state).await? else { break };
            if !self.ensure_chain(i).await? {
                last_err = format!("{}: not usable (no or wrong eth_chainId)", self.endpoints[i].label);
                continue;
            }
            let prev = self.active.swap(i, Ordering::Relaxed);
            if prev != i {
                tracing::info!(from = %self.endpoints[prev.min(self.endpoints.len() - 1)].label, to = %self.endpoints[i].label, "RPC endpoint switched");
            }
            match self.send(i, method, &params).await {
                Outcome::Ok(v) if v.is_null() && need_result => {
                    last_err = format!("{}: {method}: null (the node does not have it yet)", self.endpoints[i].label);
                    self.failed(i, Cool::Backoff);
                }
                Outcome::Ok(v) => match check(&v) {
                    Ok(()) => {
                        self.succeeded(i);
                        return Ok(v);
                    }
                    Err(e) => {
                        tracing::warn!(endpoint = %self.endpoints[i].label, "{method}: unusable answer: {e}");
                        last_err = format!("{}: {method}: {e}", self.endpoints[i].label);
                        self.failed(i, Cool::Backoff);
                    }
                },
                Outcome::StateUnavailable(msg) => {
                    // the endpoint is healthy; another one may be an archive node
                    self.succeeded(i);
                    no_state[i] = true;
                    state_err = Some(msg);
                }
                Outcome::RangeTooLarge(msg) if splittable => {
                    // the node is fine; the range is the problem
                    self.succeeded(i);
                    return Err(RangeTooLarge(msg).into());
                }
                Outcome::RangeTooLarge(e) => {
                    tracing::warn!("a single block's logs refused, trying the next endpoint: {e}");
                    last_err = e;
                    self.failed(i, Cool::Backoff);
                }
                Outcome::RateLimited(ra, e) => {
                    tracing::warn!(retry_after_secs = ra, "rate limited: {e}");
                    last_err = e;
                    self.failed(i, Cool::RateLimit(ra));
                }
                Outcome::Failed(e) => {
                    tracing::debug!("RPC failure: {e}");
                    last_err = e;
                    self.failed(i, Cool::Backoff);
                }
            }
        }
        if let Some(msg) = state_err {
            return Err(StateUnavailable(msg).into());
        }
        Err(anyhow!("{method} failed on every attempt; last: {last_err}"))
    }

    /// The header of the head this indexer follows: the `finalized` / `safe` block, or `latest` for
    /// a confirmation count (the caller subtracts it).
    pub async fn head(&self, finality: Finality) -> anyhow::Result<Header> {
        let v = self.call("eth_getBlockByNumber", json!([finality.tag(), false]), true, false).await?;
        model::decode_header(&v, None)
    }

    pub async fn header(&self, n: u64) -> anyhow::Result<Header> {
        let v = self.call("eth_getBlockByNumber", json!([format!("0x{n:x}"), false]), true, false).await?;
        model::decode_header(&v, Some(n))
    }

    /// Block `n` with full transactions, reduced to its native candidates.
    pub async fn block(&self, n: u64) -> anyhow::Result<FullBlock> {
        let v = self.call("eth_getBlockByNumber", json!([format!("0x{n:x}"), true]), true, false).await?;
        model::decode_full_block(&v, n)
    }

    /// Transfer logs of `contracts` in blocks `from..=to`, in (block, log index) order. A removed
    /// log (reorged away) is dropped; a log outside the range is an error (the node is wrong).
    ///
    /// The answer may be SHORT: a node behind `to` (a lagging member of a load-balanced pool, or the
    /// failover endpoint) can answer with the logs it has and no error. The caller proves the tail
    /// after the last returned log empty, or reads it with `block_transfer_logs`
    /// (`follower::prove_complete`).
    pub async fn transfer_logs(&self, from: u64, to: u64, contracts: &[Addr20]) -> anyhow::Result<Vec<Log>> {
        let params = json!([{
            "fromBlock": format!("0x{from:x}"),
            "toBlock": format!("0x{to:x}"),
            "address": contracts.iter().map(evm::to_checksum).collect::<Vec<_>>(),
            "topics": [evm::TRANSFER_TOPIC0],
        }]);
        let v = self.call("eth_getLogs", params, true, from < to).await?;
        logs_of(&v, &format!("eth_getLogs {from}..{to}"), |l| (from..=to).contains(&l.block_number))
    }

    /// Transfer logs of `contracts` in the ONE block `hash` (number `n`), by block hash (EIP-234).
    /// Unlike a range, this answer is complete or an error: a node that does not have the block
    /// refuses it ("unknown block"), so an empty answer means the block holds no such log.
    pub async fn block_transfer_logs(&self, n: u64, hash: H256, contracts: &[Addr20]) -> anyhow::Result<Vec<Log>> {
        let params = json!([{
            "blockHash": evm::h256_hex(&hash),
            "address": contracts.iter().map(evm::to_checksum).collect::<Vec<_>>(),
            "topics": [evm::TRANSFER_TOPIC0],
        }]);
        let v = self.call("eth_getLogs", params, true, false).await?;
        logs_of(&v, &format!("eth_getLogs block {n} ({})", evm::h256_hex(&hash)), |l| l.block_number == n && l.block_hash == hash)
    }

    /// Block `n` with every transaction (balances mode reads a block where a balance changed).
    pub async fn block_txs(&self, n: u64) -> anyhow::Result<BlockTxs> {
        let v = self.call("eth_getBlockByNumber", json!([format!("0x{n:x}"), true]), true, false).await?;
        model::decode_block_txs(&v, n)
    }

    /// The native balances of `addrs` at block `block`, in order: ONE `eth_call` of the balance
    /// reader (`reader.rs`). A batch the node refuses as too big (out of gas, request or answer
    /// size) is `RangeTooLarge` (the caller halves it); an answer that is not the reader's (a node
    /// that ignores state overrides) fails over to the next endpoint.
    pub async fn balances_at(&self, block: u64, addrs: &[Addr20]) -> anyhow::Result<Vec<U256>> {
        let n = addrs.len();
        let check = move |v: &Value| match v.as_str() {
            Some(s) => reader::decode(s, n, block).map(|_| ()).map_err(|e| e.to_string()),
            None => Err("the answer is not a string".to_string()),
        };
        let v = self.call_checked("eth_call", reader::call_params(block, addrs), true, n > 1, &check).await?;
        reader::decode(v.as_str().unwrap_or(""), n, block)
    }

    /// One address's native balance at block `block` (`eth_getBalance`). `StateUnavailable` when
    /// the node no longer keeps that block's state.
    pub async fn balance_at(&self, a: &Addr20, block: u64) -> anyhow::Result<U256> {
        let v = self.call("eth_getBalance", json!([format!("0x{}", hex::encode(a)), format!("0x{block:x}")]), true, false).await?;
        let s = v.as_str().ok_or_else(|| anyhow!("eth_getBalance: the answer is not a string"))?;
        evm::parse_u256_quantity(s).ok_or_else(|| anyhow!("eth_getBalance: bad quantity {s}"))
    }

    pub async fn receipt(&self, tx: &H256) -> anyhow::Result<Receipt> {
        let v = self.call("eth_getTransactionReceipt", json!([evm::h256_hex(tx)]), true, false).await?;
        let r = model::decode_receipt(&v)?;
        anyhow::ensure!(r.tx_hash == *tx, "receipt of {} answered for {}", evm::h256_hex(tx), evm::h256_hex(&r.tx_hash));
        Ok(r)
    }
}

/// Decode an `eth_getLogs` answer in (block, log index) order. A log `inside` refuses is an error
/// (the node answered another question); a removed (reorged) log is dropped.
fn logs_of(v: &Value, what: &str, inside: impl Fn(&Log) -> bool) -> anyhow::Result<Vec<Log>> {
    let arr = v.as_array().ok_or_else(|| anyhow!("{what}: the result is not an array"))?;
    let mut out = Vec::with_capacity(arr.len());
    for l in arr {
        let log = model::decode_log(l).map_err(|e| anyhow!("{what}: {e:#}"))?;
        anyhow::ensure!(inside(&log), "{what} returned a log of block {} ({})", log.block_number, evm::h256_hex(&log.block_hash));
        if log.removed {
            tracing::warn!(block = log.block_number, tx = %evm::h256_hex(&log.tx_hash), "dropping a removed (reorged) log");
            continue;
        }
        out.push(log);
    }
    out.sort_by_key(|l| (l.block_number, l.log_index));
    Ok(out)
}

/// Sort a JSON-RPC error: a rate limit (cool down, fail over), an `eth_getLogs` range the node
/// will not serve (split it), or anything else (fail over).
fn classify_rpc_error(method: &str, code: i64, msg: &str, label: &str, retry_after: Option<u64>) -> Outcome {
    let m = msg.to_ascii_lowercase();
    const RATE: &[&str] = &["rate limit", "rate-limit", "ratelimit", "too many requests", "request limit", "requests limit", "credits", "capacity", "throughput", "daily limit", "per second"];
    // a node behind the asked blocks: another node may have them, a smaller range would not help
    const LAGGING: &[&str] = &["beyond current head", "beyond head", "header not found", "unknown block", "block not found"];
    const RANGE: &[&str] = &[
        "range", "too many results", "more than", "results", "too large", "too wide", "response size", "response is too big", "too big",
        "max block", "block limit", "10000", "10,000",
    ];
    // a pruned node asked for an old block's state (geth hash / path scheme, erigon, reth)
    const STATE: &[&str] = &[
        "missing trie node", "historical state", "state not available", "state is not available", "state unavailable",
        "state histories", "pruned", "required state", "state at block", "archive",
    ];
    // a balance-reader batch above the node's eth_call gas cap or size limits
    const BATCH: &[&str] = &["out of gas", "gas required exceeds", "gas limit", "gas cap", "too large", "too big", "response size", "exceeds the limit"];
    let text = format!("{label}: {method} error {code}: {msg}");
    if RATE.iter().any(|p| m.contains(p)) {
        return Outcome::RateLimited(retry_after, text);
    }
    if matches!(method, "eth_getBalance" | "eth_call") && STATE.iter().any(|p| m.contains(p)) {
        return Outcome::StateUnavailable(text);
    }
    if method == "eth_call" && BATCH.iter().any(|p| m.contains(p)) {
        return Outcome::RangeTooLarge(text);
    }
    if LAGGING.iter().any(|p| m.contains(p)) {
        return Outcome::Failed(text);
    }
    if method == "eth_getLogs" && (code == -32005 || RANGE.iter().any(|p| m.contains(p))) {
        return Outcome::RangeTooLarge(text);
    }
    Outcome::Failed(text)
}

/// Token-bucket throttle: `cap` tokens, refilled one per `1/rps` seconds. `acquire` forgets a
/// permit (the background ticker adds it back) → steady rate with burst = cap.
struct Throttle {
    sem: Arc<Semaphore>,
}

impl Throttle {
    fn new(rps: f64) -> Self {
        let rps = rps.max(0.1);
        let cap = (rps.ceil() as usize).max(1);
        let sem = Arc::new(Semaphore::new(cap));
        let refill = Duration::from_secs_f64(1.0 / rps);
        let bg = Arc::downgrade(&sem);
        tokio::spawn(async move {
            let mut tick = tokio::time::interval(refill);
            loop {
                tick.tick().await;
                // the provider is gone: stop refilling
                let Some(s) = bg.upgrade() else { break };
                if s.available_permits() < cap {
                    s.add_permits(1);
                }
            }
        });
        Self { sem }
    }

    async fn acquire(&self) {
        if let Ok(permit) = self.sem.clone().acquire_owned().await {
            permit.forget();
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn labels_never_carry_the_key() {
        assert_eq!(url_label("https://x-y.bsc.quiknode.pro/0123456789abcdef/"), "https://x-y.bsc.quiknode.pro");
        assert_eq!(url_label("http://user:pw@10.0.5.1:8545/path?key=1"), "http://10.0.5.1:8545");
        assert_eq!(url_label("nope"), "<invalid url>");
    }

    #[test]
    fn rpc_errors_are_sorted() {
        let c = |m: &str, code: i64, msg: &str| match classify_rpc_error(m, code, msg, "l", None) {
            Outcome::RateLimited(..) => "rate",
            Outcome::RangeTooLarge(_) => "range",
            Outcome::StateUnavailable(_) => "state",
            Outcome::Failed(_) => "failed",
            Outcome::Ok(_) => "ok",
        };
        assert_eq!(c("eth_getLogs", -32007, "100/second request limit reached - reduce calls per second"), "rate");
        assert_eq!(c("eth_getBlockByNumber", -32005, "rate limit exceeded"), "rate");
        assert_eq!(c("eth_getLogs", -32005, "query returned more than 10000 results"), "range");
        assert_eq!(c("eth_getLogs", -32602, "eth_getLogs is limited to a 10,000 range"), "range");
        assert_eq!(c("eth_getLogs", -32000, "exceed maximum block range: 5000"), "range");
        assert_eq!(c("eth_getLogs", -32000, "Log response size exceeded."), "range");
        // bsc-dataseed answers this for any eth_getLogs, even one block (the caller then fails over)
        assert_eq!(c("eth_getLogs", -32005, "limit exceeded"), "range");
        // a node behind the range: not a range problem
        assert_eq!(c("eth_getLogs", -32602, "block range extends beyond current head block: requested 9, head 8"), "failed");
        // the same words on another method are not a range problem
        assert_eq!(c("eth_getBlockByNumber", -32000, "header not found"), "failed");
        assert_eq!(c("eth_getTransactionReceipt", -32602, "invalid argument 0: hex string has length 3"), "failed");
        // balances mode: a pruned node, a batch above the gas cap
        assert_eq!(c("eth_getBalance", -32000, "missing trie node 5f2a… (path )"), "state");
        assert_eq!(c("eth_getBalance", -32000, "historical state not available in path scheme yet"), "state");
        assert_eq!(c("eth_getBalance", -32000, "header not found"), "failed", "a lagging node: fail over");
        // publicnode, for any block but the latest few (2026-10-07)
        assert_eq!(c("eth_getBalance", -32602, "Archive requests require a personal token. Get one at: https://www.allnodes.com/publicnode"), "state");
        assert_eq!(c("eth_call", -32000, "out of gas"), "range");
        assert_eq!(c("eth_call", -32000, "gas required exceeds allowance (50000000)"), "range");
        assert_eq!(c("eth_getBlockByNumber", -32000, "out of gas"), "failed");
    }
}
