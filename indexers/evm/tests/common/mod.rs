//! A mock JSON-RPC node (axum on 127.0.0.1:0) serving a small hand-built chain, and the fakes the
//! follower writes to (a recording deposit sink, an in-memory cursor).

#![allow(dead_code)]

use std::collections::{BTreeMap, HashMap, HashSet};
use std::net::SocketAddr;
use std::sync::atomic::{AtomicBool, AtomicU64, Ordering};
use std::sync::{Arc, Mutex};
use std::time::Duration;

use axum::extract::State;
use axum::http::StatusCode;
use axum::response::{IntoResponse, Response};
use axum::routing::post;
use axum::{Json, Router};
use futures::future::BoxFuture;
use num_bigint::BigInt;
use serde_json::{json, Value};

use evm_indexer::balstore::{BalanceStore, MemBalanceStore};
use evm_indexer::config::Config;
use evm_indexer::deposit::Deposit;
use evm_indexer::emit::DepositSink;
use evm_indexer::evm;
use evm_indexer::matcher::Matcher;
use evm_indexer::provider::RpcProvider;
use evm_indexer::state::CursorStore;
use evm_indexer::stats::Stats;
use evm_indexer::{App, Tenant};

pub const USDT_ETH: &str = "0xdAC17F958D2ee523a2206206994597C13D831ec7";

/// Deterministic test addresses (EIP-55 spelled on output).
pub fn addr(n: u8) -> String {
    format!("0x{}", hex::encode([n; 20]))
}

pub fn block_hash(n: u64) -> String {
    evm::h256_hex(&evm::keccak256(format!("block {n}").as_bytes()))
}

pub fn tx_hash(tag: &str) -> String {
    evm::h256_hex(&evm::keccak256(tag.as_bytes()))
}

pub fn q(n: u64) -> String {
    format!("0x{n:x}")
}

fn topic(a: &str) -> String {
    format!("0x000000000000000000000000{}", a.trim_start_matches("0x").to_lowercase())
}

/// The chain the mock serves. Each block's `logsBloom` is built from its logs when it is served.
#[derive(Default)]
pub struct MockChain {
    pub chain_id: u64,
    pub blocks: BTreeMap<u64, Value>,
    pub logs: Vec<Value>,
    pub receipts: HashMap<String, Value>,
    /// Blocks whose bloom also claims a USDT Transfer they do not hold (a bloom false positive).
    pub bloom_false_positive: HashSet<u64>,
    /// Native coin moved without a transaction of its own (an internal transfer from a contract):
    /// (block, lower-case address, wei).
    pub internal: Vec<(u64, String, i128)>,
}

/// Every native transaction pays 21 000 gas at 1 wei (the receipts say so).
pub const FEE: i128 = 21_000;

impl MockChain {
    pub fn new(chain_id: u64) -> Self {
        Self { chain_id, ..Default::default() }
    }

    /// The hash of block `n` as this chain has it (`block_hash(n)` unless it is a fork block).
    pub fn hash_of(&self, n: u64) -> String {
        self.blocks.get(&n).and_then(|b| b["hash"].as_str()).map_or_else(|| block_hash(n), str::to_string)
    }

    /// An empty block `n` linked to `n-1`.
    pub fn block(&mut self, n: u64) -> &mut Self {
        let hash = block_hash(n);
        self.block_with_hash(n, hash)
    }

    /// An empty block `n` of a fork (`tag` changes its hash) linked to this chain's `n-1`.
    pub fn fork_block(&mut self, n: u64, tag: &str) -> &mut Self {
        let hash = evm::h256_hex(&evm::keccak256(format!("block {n} {tag}").as_bytes()));
        self.block_with_hash(n, hash)
    }

    fn block_with_hash(&mut self, n: u64, hash: String) -> &mut Self {
        let parent = self.hash_of(n - 1);
        self.blocks.insert(
            n,
            json!({
                "number": q(n), "hash": hash, "parentHash": parent,
                "timestamp": q(1_700_000_000 + n * 12), "transactions": []
            }),
        );
        self
    }

    /// The bloom of block `n`: every log's address and topics (as a node builds it).
    fn bloom(&self, n: u64, hash: &str) -> String {
        let mut b = [0u8; 256];
        for l in self.logs.iter().filter(|l| l["blockHash"] == hash) {
            evm::bloom_add(&mut b, &evm::parse_addr(l["address"].as_str().unwrap()).unwrap());
            for t in l["topics"].as_array().unwrap() {
                evm::bloom_add(&mut b, &evm::parse_h256(t.as_str().unwrap()).unwrap());
            }
        }
        if self.bloom_false_positive.contains(&n) {
            evm::bloom_add(&mut b, &evm::parse_addr(USDT_ETH).unwrap());
            evm::bloom_add(&mut b, &evm::TRANSFER_TOPIC0_BYTES);
        }
        format!("0x{}", hex::encode(b))
    }

    /// Block `n` as a node serves it (the bloom filled in).
    fn served(&self, n: u64) -> Option<Value> {
        let mut b = self.blocks.get(&n)?.clone();
        let bloom = self.bloom(n, b["hash"].as_str().unwrap());
        b["logsBloom"] = json!(bloom);
        Some(b)
    }

    /// A native transaction in block `n` (the block must exist), with its receipt.
    #[allow(clippy::too_many_arguments)]
    pub fn native(&mut self, n: u64, tag: &str, tx_type: &str, from: &str, to: Option<&str>, value_hex: &str, ok: bool) -> &mut Self {
        let bh = self.hash_of(n);
        let b = self.blocks.get_mut(&n).expect("block first");
        let txs = b["transactions"].as_array_mut().unwrap();
        let idx = txs.len() as u64;
        let h = tx_hash(tag);
        txs.push(json!({
            "type": tx_type, "hash": h, "transactionIndex": q(idx), "from": from, "to": to, "value": value_hex,
            "blockNumber": q(n), "blockHash": bh, "gas": "0x5208", "input": "0x"
        }));
        self.receipts.insert(
            h.clone(),
            json!({"status": if ok { "0x1" } else { "0x0" }, "blockNumber": q(n), "blockHash": bh, "transactionHash": h,
                   "gasUsed": "0x5208", "effectiveGasPrice": "0x1"}),
        );
        self
    }

    /// `wei` reaches `to` in block `n` without a transaction to it (an internal transfer).
    pub fn internal(&mut self, n: u64, to: &str, wei: i128) -> &mut Self {
        self.internal.push((n, to.to_lowercase(), wei));
        self
    }

    /// The native balance of `a` after block `n`: successful transfers in, its own transactions'
    /// value (when successful) and fee out, internal transfers in.
    pub fn balance(&self, a: &str, n: u64) -> BigInt {
        let a = a.to_lowercase();
        let mut bal = BigInt::from(0);
        for (_, b) in self.blocks.range(..=n) {
            for tx in b["transactions"].as_array().unwrap() {
                let ok = self.receipts.get(tx["hash"].as_str().unwrap()).is_some_and(|r| r["status"] == "0x1");
                let value = BigInt::parse_bytes(tx["value"].as_str().unwrap().trim_start_matches("0x").as_bytes(), 16).unwrap();
                if ok && tx["to"].as_str().is_some_and(|t| t.to_lowercase() == a) {
                    bal += &value;
                }
                if tx["from"].as_str().unwrap().to_lowercase() == a {
                    bal -= FEE;
                    if ok {
                        bal -= &value;
                    }
                }
            }
        }
        for (b, to, wei) in &self.internal {
            if *b <= n && *to == a {
                bal += *wei;
            }
        }
        bal
    }

    /// A token Transfer log in block `n` (its transaction is a zero-value call to the contract).
    pub fn transfer(&mut self, n: u64, tag: &str, contract: &str, from: &str, to: &str, value_hex_word: &str) -> &mut Self {
        self.native(n, tag, "0x2", from, Some(contract), "0x0", true);
        let h = tx_hash(tag);
        let tx_index = self.blocks[&n]["transactions"].as_array().unwrap().len() as u64 - 1;
        let log_index = self.logs.iter().filter(|l| l["blockNumber"] == q(n)).count() as u64;
        self.logs.push(json!({
            "address": contract.to_lowercase(),
            "topics": [evm::TRANSFER_TOPIC0, topic(from), topic(to)],
            "data": format!("0x{:0>64}", value_hex_word.trim_start_matches("0x")),
            "blockNumber": q(n), "blockHash": self.hash_of(n), "transactionHash": h,
            "transactionIndex": q(tx_index), "logIndex": q(log_index), "removed": false
        }));
        self
    }
}

pub struct MockNode {
    pub chain: Mutex<MockChain>,
    pub finalized: AtomicU64,
    /// Answer every request with HTTP 500.
    pub fail: AtomicBool,
    /// Answer every request with HTTP 429 + Retry-After: 1.
    pub rate_limit: AtomicBool,
    /// Refuse eth_getLogs over more than this many blocks (0 = no limit).
    pub logs_limit: AtomicU64,
    /// Answer an eth_getLogs RANGE only with the logs up to this block, silently, as a node whose
    /// head is here does (0 = the whole range). The block-hash form is not affected.
    pub logs_head: AtomicU64,
    /// Refuse every block-hash eth_getLogs with "unknown block".
    pub hash_logs_unknown: AtomicBool,
    /// eth_getBalance / eth_call below this block: "missing trie node" (a pruned node).
    pub state_from: AtomicU64,
    /// eth_call over more addresses than this: "out of gas" (0 = no limit).
    pub call_max: AtomicU64,
    /// Ignore eth_call state overrides (answer "0x", as for an address without code).
    pub no_override: AtomicBool,
    /// Every method called, in order.
    pub calls: Mutex<Vec<String>>,
    /// The blocks asked for with full transactions, in order.
    pub full_blocks: Mutex<Vec<u64>>,
}

impl MockNode {
    pub fn calls_of(&self, method: &str) -> usize {
        self.calls.lock().unwrap().iter().filter(|m| *m == method).count()
    }
}

fn rpc_ok(id: &Value, result: Value) -> Response {
    Json(json!({"jsonrpc": "2.0", "id": id, "result": result})).into_response()
}

fn rpc_err(id: &Value, code: i64, msg: &str) -> Response {
    Json(json!({"jsonrpc": "2.0", "id": id, "error": {"code": code, "message": msg}})).into_response()
}

fn header_only(b: &Value) -> Value {
    let mut h = b.clone();
    let hashes: Vec<Value> = b["transactions"].as_array().unwrap().iter().map(|t| t["hash"].clone()).collect();
    h["transactions"] = Value::Array(hashes);
    h
}

async fn handle(State(node): State<Arc<MockNode>>, Json(req): Json<Value>) -> Response {
    let id = req["id"].clone();
    let method = req["method"].as_str().unwrap_or("").to_string();
    let by_hash = method == "eth_getLogs" && req["params"][0].get("blockHash").is_some();
    // the block-hash form is counted apart: "eth_getLogs" counts the range reads
    node.calls.lock().unwrap().push(if by_hash { "eth_getLogs(blockHash)".to_string() } else { method.clone() });
    if node.fail.load(Ordering::Relaxed) {
        return (StatusCode::INTERNAL_SERVER_ERROR, "boom").into_response();
    }
    if node.rate_limit.load(Ordering::Relaxed) {
        return (StatusCode::TOO_MANY_REQUESTS, [("retry-after", "1")], "slow down").into_response();
    }
    let params = &req["params"];
    let chain = node.chain.lock().unwrap();
    match method.as_str() {
        "eth_chainId" => rpc_ok(&id, json!(q(chain.chain_id))),
        "eth_getBlockByNumber" => {
            let full = params[1].as_bool().unwrap_or(false);
            let n = match params[0].as_str().unwrap_or("") {
                "finalized" | "safe" | "latest" => node.finalized.load(Ordering::Relaxed),
                s => evm::parse_quantity(s).unwrap_or(u64::MAX),
            };
            if full && chain.blocks.contains_key(&n) {
                node.full_blocks.lock().unwrap().push(n);
            }
            match chain.served(n) {
                Some(b) if full => rpc_ok(&id, b),
                Some(b) => rpc_ok(&id, header_only(&b)),
                None => rpc_ok(&id, Value::Null),
            }
        }
        "eth_getLogs" if by_hash => {
            let f = &params[0];
            let want = f["blockHash"].as_str().unwrap().to_lowercase();
            if node.hash_logs_unknown.load(Ordering::Relaxed) || !chain.blocks.values().any(|b| b["hash"] == want.as_str()) {
                return rpc_err(&id, -32000, "unknown block");
            }
            let addrs: Vec<String> = f["address"].as_array().unwrap().iter().map(|a| a.as_str().unwrap().to_lowercase()).collect();
            let out: Vec<Value> = chain
                .logs
                .iter()
                .filter(|l| l["blockHash"] == want.as_str() && addrs.contains(&l["address"].as_str().unwrap().to_lowercase()))
                .cloned()
                .collect();
            rpc_ok(&id, Value::Array(out))
        }
        "eth_getLogs" => {
            let f = &params[0];
            let from = evm::parse_quantity(f["fromBlock"].as_str().unwrap()).unwrap();
            let mut to = evm::parse_quantity(f["toBlock"].as_str().unwrap()).unwrap();
            let limit = node.logs_limit.load(Ordering::Relaxed);
            if limit > 0 && to - from + 1 > limit {
                return rpc_err(&id, -32005, "query returned more than 10000 results");
            }
            let lag = node.logs_head.load(Ordering::Relaxed);
            if lag > 0 {
                to = to.min(lag);
            }
            let addrs: Vec<String> = f["address"].as_array().unwrap().iter().map(|a| a.as_str().unwrap().to_lowercase()).collect();
            let t0 = f["topics"][0].as_str().unwrap().to_lowercase();
            let out: Vec<Value> = chain
                .logs
                .iter()
                .filter(|l| {
                    let n = evm::parse_quantity(l["blockNumber"].as_str().unwrap()).unwrap();
                    (from..=to).contains(&n)
                        && addrs.contains(&l["address"].as_str().unwrap().to_lowercase())
                        && l["topics"][0].as_str().unwrap().to_lowercase() == t0
                })
                .cloned()
                .collect();
            rpc_ok(&id, Value::Array(out))
        }
        "eth_getTransactionReceipt" => {
            let h = params[0].as_str().unwrap_or("").to_lowercase();
            rpc_ok(&id, chain.receipts.get(&h).cloned().unwrap_or(Value::Null))
        }
        "eth_getBalance" | "eth_call" => {
            let at = &params[1]; // both take the block second
            let n = match at.as_str().unwrap_or("") {
                "finalized" | "safe" | "latest" => node.finalized.load(Ordering::Relaxed),
                s => evm::parse_quantity(s).unwrap_or(u64::MAX),
            };
            if !chain.blocks.contains_key(&n) {
                return rpc_err(&id, -32000, "header not found");
            }
            if n < node.state_from.load(Ordering::Relaxed) {
                return rpc_err(&id, -32000, &format!("missing trie node {} (path )", block_hash(n)));
            }
            let hex_of = |v: BigInt| format!("{:064x}", v.max(BigInt::from(0)));
            if method == "eth_getBalance" {
                let v = chain.balance(params[0].as_str().unwrap(), n);
                return rpc_ok(&id, json!(format!("0x{:x}", v.max(BigInt::from(0)))));
            }
            let reader = evm_indexer::reader::READER_ADDR;
            let installed = params[2][reader]["code"] == evm_indexer::reader::READER_CODE;
            if params[0]["to"] != reader || !installed || node.no_override.load(Ordering::Relaxed) {
                return rpc_ok(&id, json!("0x"));
            }
            let data = params[0]["data"].as_str().unwrap().trim_start_matches("0x").to_string();
            assert_eq!(data.len() % 40, 0, "packed 20-byte addresses");
            let addrs: Vec<String> = (0..data.len() / 40).map(|i| format!("0x{}", &data[i * 40..i * 40 + 40])).collect();
            let max = node.call_max.load(Ordering::Relaxed);
            if max > 0 && addrs.len() as u64 > max {
                return rpc_err(&id, -32000, "out of gas");
            }
            let mut out = format!("0x{n:064x}");
            for a in &addrs {
                out.push_str(&hex_of(chain.balance(a, n)));
            }
            rpc_ok(&id, json!(out))
        }
        _ => rpc_err(&id, -32601, "method not found"),
    }
}

/// Serve `chain`; returns the node handle and its URL (with a fake key in the path, as QuickNode).
pub async fn serve(chain: MockChain, finalized: u64) -> (Arc<MockNode>, String) {
    let node = Arc::new(MockNode {
        chain: Mutex::new(chain),
        finalized: AtomicU64::new(finalized),
        fail: AtomicBool::new(false),
        rate_limit: AtomicBool::new(false),
        logs_limit: AtomicU64::new(0),
        logs_head: AtomicU64::new(0),
        hash_logs_unknown: AtomicBool::new(false),
        state_from: AtomicU64::new(0),
        call_max: AtomicU64::new(0),
        no_override: AtomicBool::new(false),
        calls: Mutex::new(Vec::new()),
        full_blocks: Mutex::new(Vec::new()),
    });
    let app = Router::new().route("/:key/", post(handle)).with_state(node.clone());
    let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
    let addr = listener.local_addr().unwrap();
    tokio::spawn(async move { axum::serve(listener, app).await.unwrap() });
    (node, format!("http://{addr}/SECRETKEY123/"))
}

/// Records what the follower emits; `fail_next` makes the next N emits fail.
#[derive(Default)]
pub struct FakeSink {
    pub got: Mutex<Vec<(String, String, Deposit)>>,
    pub fail_next: AtomicU64,
}

impl FakeSink {
    pub fn deposits(&self) -> Vec<Deposit> {
        self.got.lock().unwrap().iter().map(|(_, _, d)| d.clone()).collect()
    }
}

impl DepositSink for FakeSink {
    fn emit<'a>(&'a self, stream: &'a str, tenant: &'a str, d: &'a Deposit) -> BoxFuture<'a, anyhow::Result<()>> {
        Box::pin(async move {
            if self.fail_next.load(Ordering::Relaxed) > 0 {
                self.fail_next.fetch_sub(1, Ordering::Relaxed);
                anyhow::bail!("redis down (fake)");
            }
            self.got.lock().unwrap().push((stream.to_string(), tenant.to_string(), d.clone()));
            Ok(())
        })
    }
}

/// An in-memory cursor that remembers every save.
#[derive(Default)]
pub struct FakeCursor {
    pub value: Mutex<Option<u64>>,
    pub saves: Mutex<Vec<u64>>,
}

impl CursorStore for FakeCursor {
    fn load(&self) -> BoxFuture<'_, anyhow::Result<Option<u64>>> {
        Box::pin(async move { Ok(*self.value.lock().unwrap()) })
    }
    fn save(&self, block: u64) -> BoxFuture<'_, anyhow::Result<()>> {
        Box::pin(async move {
            *self.value.lock().unwrap() = Some(block);
            self.saves.lock().unwrap().push(block);
            Ok(())
        })
    }
}

pub fn config(pairs: &[(&str, &str)]) -> Config {
    let m: HashMap<String, String> = pairs.iter().map(|(k, v)| (k.to_string(), v.to_string())).collect();
    Config::from(&move |k: &str| m.get(k).cloned()).expect("config")
}

pub struct Harness {
    pub app: Arc<App>,
    pub sink: Arc<FakeSink>,
    pub cursor: Arc<FakeCursor>,
}

/// An App on the mock node with one tenant `t` (lazy, unreachable DB unless `db_url` is given;
/// `extra` may list more, every one gets a Tenant), `watched` by tenant 0. `loaded` = whether the tenant's addresses count as loaded.
pub fn harness(url: &str, extra: &[(&str, &str)], watched: &[String], loaded: bool) -> Harness {
    harness_with_store(url, extra, watched, loaded, Arc::new(MemBalanceStore::default()))
}

/// `harness` keeping the balances-mode baselines in `store` (a restart shares it).
pub fn harness_with_store(url: &str, extra: &[(&str, &str)], watched: &[String], loaded: bool, store: Arc<dyn BalanceStore>) -> Harness {
    let mut pairs: Vec<(&str, &str)> = vec![
        ("EVM_CHAIN", "ethereum"),
        ("EVM_RPC_URLS", url),
        ("TENANT_IDS", "0"),
        ("TENANT_0_NAME", "t"),
        ("TENANT_0_DATABASE_URL", "postgresql://u:p@127.0.0.1:1/db"),
    ];
    pairs.extend_from_slice(extra);
    let cfg = config(&pairs);
    let stats = Arc::new(Stats::default());
    let provider = RpcProvider::from_parts(&cfg.rpc_urls, cfg.chain_id, None, Duration::from_millis(50), Duration::from_secs(5), stats).unwrap();
    let matcher = Matcher::new();
    matcher.load_deposits(watched.iter().map(|a| evm::parse_addr(a).unwrap()), 0);
    let tenants = cfg.tenants.iter().enumerate().map(|(i, tc)| Arc::new(Tenant::new(i, tc, loaded).unwrap())).collect();
    let sink = Arc::new(FakeSink::default());
    let cursor = Arc::new(FakeCursor::default());
    let app = Arc::new(App::new(cfg, provider, sink.clone(), cursor.clone(), matcher, tenants).with_balance_store(store));
    Harness { app, sink, cursor }
}

/// Pretend the follower resolved its cursor at `boot` (what `follower::run` does first).
pub fn booted(app: &App, boot: u64) {
    app.boot_resume.store(boot, Ordering::Relaxed);
    app.boot_cursor.store(boot, Ordering::Relaxed);
    app.last_block.store(boot, Ordering::Relaxed);
    app.follower_phase.store(evm_indexer::PHASE_FOLLOWING, Ordering::Relaxed);
}

/// Serve the indexer's HTTP API; returns its base URL.
pub async fn serve_api(app: Arc<App>) -> String {
    let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
    let addr = listener.local_addr().unwrap();
    let r = evm_indexer::router(app);
    tokio::spawn(async move { axum::serve(listener, r.into_make_service_with_connect_info::<SocketAddr>()).await.unwrap() });
    format!("http://{addr}")
}

/// What the indexer logged while a `capture_logs` guard lives (plain text, one line per event).
#[derive(Clone, Default)]
pub struct Logs(Arc<Mutex<Vec<u8>>>);

impl Logs {
    pub fn text(&self) -> String {
        String::from_utf8_lossy(&self.0.lock().unwrap()).into_owned()
    }
    /// The lines at `level` ("ERROR", "WARN", "INFO") that contain `needle`.
    pub fn lines(&self, level: &str, needle: &str) -> Vec<String> {
        self.text().lines().filter(|l| l.contains(level) && l.contains(needle)).map(str::to_string).collect()
    }
}

impl std::io::Write for Logs {
    fn write(&mut self, b: &[u8]) -> std::io::Result<usize> {
        self.0.lock().unwrap().extend_from_slice(b);
        Ok(b.len())
    }
    fn flush(&mut self) -> std::io::Result<()> {
        Ok(())
    }
}

/// Record every event at info and above on this thread (a `#[tokio::test]` runs its spawned
/// tasks on it too) until the guard is dropped.
///
/// With a single dispatcher registered, tracing caches a callsite's interest from the default of
/// the thread that hits it first: a test on another thread (no subscriber) would silence it here
/// for good. A second, never-dropped dispatcher makes every callsite's interest "sometimes",
/// decided per event by the thread's own default.
pub fn capture_logs() -> (tracing::dispatcher::DefaultGuard, Logs) {
    static KEEP: std::sync::OnceLock<tracing::Dispatch> = std::sync::OnceLock::new();
    KEEP.get_or_init(|| tracing::Dispatch::new(tracing::subscriber::NoSubscriber::default()));
    let logs = Logs::default();
    let w = logs.clone();
    let sub = tracing_subscriber::fmt().with_ansi(false).with_max_level(tracing::Level::INFO).with_writer(move || w.clone()).finish();
    let guard = tracing::dispatcher::set_default(&tracing::Dispatch::new(sub));
    tracing::callsite::rebuild_interest_cache();
    (guard, logs)
}

/// Wait (up to 10 s) until `cond` holds.
pub async fn eventually(what: &str, mut cond: impl FnMut() -> bool) {
    for _ in 0..200 {
        if cond() {
            return;
        }
        tokio::time::sleep(Duration::from_millis(50)).await;
    }
    panic!("timed out waiting for {what}");
}
