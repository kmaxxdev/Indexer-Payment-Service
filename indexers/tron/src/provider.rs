//! HTTP chain source for java-tron / TronGrid. Endpoint-agnostic: point it at your
//! own full/lite node or TronGrid via TRON_HTTP_ENDPOINTS. Round-robins endpoints,
//! throttles to a configured QPS (TronGrid free ≈ 15), and retries with backoff.
//!
//! Only two calls per block are needed, both sent to the same endpoint and checked against each
//! other (`get_block_with_infos`):
//!  - `/wallet/getblockbynum`               → native TRX transfers (in the block body)
//!  - `/wallet/gettransactioninfobyblocknum`→ receipts + logs (TRC-20 Transfer events)

use std::sync::atomic::{AtomicUsize, Ordering};
use std::sync::Arc;
use std::time::Duration;

use anyhow::anyhow;
use tokio::sync::Semaphore;

use crate::config::Config;
use crate::model::{Block, BlockHead, RawTransfer, TxInfo, TxLog};
use crate::tron;

/// Which caller a request serves. The live follower and the backfills share one QPS budget, but a
/// backfill also passes its own throttle first (`BACKFILL_QPS_SHARE` of the budget), so however many
/// backfill requests are queued the follower always keeps the rest of the budget to itself.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum Lane {
    Live,
    Backfill,
}

/// The share of `TRON_MAX_QPS` backfills may use. The follower needs ~0.7 req/s at the chain's pace
/// (2 calls per 3 s block), so half of even a small budget leaves it ample room to catch up.
pub const BACKFILL_QPS_SHARE: f64 = 0.5;

pub struct HttpProvider {
    client: reqwest::Client,
    endpoints: Vec<String>,
    api_key: Option<String>,
    node_token: Option<String>,
    next: AtomicUsize,
    throttle: Throttle,
    backfill_throttle: Throttle,
    max_retries: usize,
}

/// Why one attempt failed, and what that means for the next one.
enum AttemptErr {
    /// Retrying cannot help (a deterministic client error).
    Fatal(anyhow::Error),
    /// Retry after the short backoff.
    Retry(anyhow::Error),
    /// Rate limited: retry after this longer wait.
    RateLimited(anyhow::Error, Duration),
}

impl HttpProvider {
    pub fn new(cfg: &Config) -> anyhow::Result<Self> {
        Self::with_endpoints(
            cfg.http_endpoints.clone(),
            cfg.api_key.clone(),
            cfg.node_token.clone(),
            cfg.max_qps,
        )
    }

    /// A provider for these endpoints at `max_qps` (shared by both lanes).
    pub fn with_endpoints(
        endpoints: Vec<String>,
        api_key: Option<String>,
        node_token: Option<String>,
        max_qps: f64,
    ) -> anyhow::Result<Self> {
        anyhow::ensure!(!endpoints.is_empty(), "at least one TRON endpoint is required");
        let client = reqwest::Client::builder()
            .timeout(Duration::from_secs(20))
            .connect_timeout(Duration::from_secs(5))
            .build()?;
        Ok(Self {
            client,
            endpoints,
            api_key,
            node_token,
            next: AtomicUsize::new(0),
            throttle: Throttle::new(max_qps),
            backfill_throttle: Throttle::new(max_qps * BACKFILL_QPS_SHARE),
            max_retries: 4,
        })
    }

    fn next_endpoint(&self) -> String {
        let i = self.next.fetch_add(1, Ordering::Relaxed) % self.endpoints.len();
        self.endpoints[i].clone()
    }

    async fn acquire(&self, lane: Lane) {
        if lane == Lane::Backfill {
            self.backfill_throttle.acquire().await;
        }
        self.throttle.acquire().await;
    }

    /// One request to one endpoint.
    async fn post_once(
        &self,
        lane: Lane,
        endpoint: &str,
        path: &str,
        body: &serde_json::Value,
        attempt: usize,
    ) -> Result<serde_json::Value, AttemptErr> {
        self.acquire(lane).await;
        let url = format!("{endpoint}{path}");
        let is_trongrid = endpoint.contains("trongrid");
        let mut req = self.client.post(&url).json(body);
        // Scope each secret to its own provider so a rotated endpoint never
        // receives the other's credential (our node token must not reach TronGrid).
        if is_trongrid {
            if let Some(k) = &self.api_key {
                req = req.header("TRON-PRO-API-KEY", k);
            }
        } else if let Some(t) = &self.node_token {
            req = req.header("X-Node-Token", t);
        }

        let resp = req.send().await.map_err(|e| AttemptErr::Retry(anyhow!("{url}: {e}")))?;
        let status = resp.status();
        if status.is_success() {
            let v: serde_json::Value = resp
                .json()
                .await
                .map_err(|e| AttemptErr::Retry(anyhow!("{url}: decode json body: {e}")))?;
            // TRON returns HTTP 200 with {"Error": ...} for in-band errors.
            return match v.get("Error").and_then(|e| e.as_str()) {
                Some(err) => Err(AttemptErr::Retry(anyhow!("{url}: node error: {err}"))),
                None => Ok(v),
            };
        }
        match classify_status(status.as_u16(), is_trongrid) {
            Disposition::Fatal => Err(AttemptErr::Fatal(anyhow!("{url} -> HTTP {status}"))),
            Disposition::RateLimited => {
                let retry_after = resp
                    .headers()
                    .get("retry-after")
                    .and_then(|v| v.to_str().ok())
                    .and_then(|s| s.trim().parse::<u64>().ok());
                Err(AttemptErr::RateLimited(
                    anyhow!("{url} -> HTTP {status} (rate limited)"),
                    rate_limit_backoff(attempt, retry_after),
                ))
            }
            Disposition::Retry => Err(AttemptErr::Retry(anyhow!("{url} -> HTTP {status}"))),
        }
    }

    /// Run `once(endpoint, attempt)` against the next endpoint, up to `max_retries` times, with the
    /// short backoff between attempts (the longer one after a rate limit). A fatal error ends it.
    async fn with_retries<T, F, Fut>(&self, what: &str, mut once: F) -> anyhow::Result<T>
    where
        F: FnMut(String, usize) -> Fut,
        Fut: std::future::Future<Output = Result<T, AttemptErr>>,
    {
        let mut last_err: Option<anyhow::Error> = None;
        for attempt in 0..self.max_retries {
            let endpoint = self.next_endpoint();
            let wait = match once(endpoint, attempt).await {
                Ok(v) => return Ok(v),
                Err(AttemptErr::Fatal(e)) => return Err(e),
                Err(AttemptErr::Retry(e)) => {
                    last_err = Some(e);
                    Duration::from_millis(200 * (attempt as u64 + 1))
                }
                Err(AttemptErr::RateLimited(e, w)) => {
                    tracing::warn!(retry_in_ms = w.as_millis() as u64, "{e}");
                    last_err = Some(e);
                    w
                }
            };
            // Back off between attempts, but not after the last one.
            if attempt + 1 < self.max_retries {
                tokio::time::sleep(wait).await;
            }
        }
        Err(last_err.unwrap_or_else(|| anyhow!("{what} failed")))
    }

    async fn post(&self, lane: Lane, path: &str, body: serde_json::Value) -> anyhow::Result<serde_json::Value> {
        let body = &body;
        self.with_retries(path, |endpoint, attempt| async move {
            self.post_once(lane, &endpoint, path, body, attempt).await
        })
        .await
    }

    /// Current chain head (the latest produced block).
    pub async fn get_now_block(&self) -> anyhow::Result<BlockHead> {
        let v = self.post(Lane::Live, "/wallet/getnowblock", serde_json::json!({})).await?;
        let number = v
            .pointer("/block_header/raw_data/number")
            .and_then(|x| x.as_u64())
            .ok_or_else(|| anyhow!("getnowblock: missing block number"))?;
        let timestamp_ms = v
            .pointer("/block_header/raw_data/timestamp")
            .and_then(|x| x.as_i64())
            .unwrap_or(0);
        Ok(BlockHead { number, timestamp_ms })
    }

    /// Native TRX transfers in a block (diagnostics and the live tests; the follower and the
    /// backfills read a block through `get_block_with_infos`).
    pub async fn get_block_by_num(&self, num: u64) -> anyhow::Result<Block> {
        let v = self.post(Lane::Live, "/wallet/getblockbynum", serde_json::json!({ "num": num })).await?;
        decode_block(num, &v)
    }

    /// Receipts + logs for every tx in a block (diagnostics and the live tests).
    pub async fn get_transaction_info_by_block_num(&self, num: u64) -> anyhow::Result<Vec<TxInfo>> {
        let v = self
            .post(Lane::Live, "/wallet/gettransactioninfobyblocknum", serde_json::json!({ "num": num }))
            .await?;
        decode_tx_infos(num, &v)
    }

    /// A block's body AND its receipts, both read from the SAME endpoint and checked against each
    /// other (`check_block_infos`). A lagging node answers `[]` for receipts of a block it does not
    /// have yet; taken from a different node than the body, that `[]` would pass as "no TRC-20
    /// transfers" and the block's token deposits would be skipped for good. Any failure or
    /// mismatch retries the pair on the next endpoint.
    pub async fn get_block_with_infos(&self, lane: Lane, num: u64) -> anyhow::Result<(Block, Vec<TxInfo>)> {
        let body = serde_json::json!({ "num": num });
        let body = &body;
        self.with_retries("block + receipts", |endpoint, attempt| async move {
            let (b, i) = tokio::join!(
                self.post_once(lane, &endpoint, "/wallet/getblockbynum", body, attempt),
                self.post_once(lane, &endpoint, "/wallet/gettransactioninfobyblocknum", body, attempt),
            );
            let block = decode_block(num, &b?).map_err(AttemptErr::Retry)?;
            let infos = decode_tx_infos(num, &i?).map_err(AttemptErr::Retry)?;
            check_block_infos(num, &block, &infos)
                .map_err(|e| AttemptErr::Retry(anyhow!("{endpoint}: {e}")))?;
            Ok((block, infos))
        })
        .await
    }
}

/// The receipts must belong to this block and cover every one of its transactions: java-tron
/// returns one receipt per transaction of a block it has processed, so fewer receipts (above all
/// `[]` for a block with transactions) means the answering node has not processed it yet.
pub fn check_block_infos(num: u64, block: &Block, infos: &[TxInfo]) -> anyhow::Result<()> {
    if infos.len() != block.tx_count {
        return Err(anyhow!(
            "block {num}: {} receipts for {} transactions (node lagging?)",
            infos.len(),
            block.tx_count
        ));
    }
    if let Some(i) = infos.iter().find(|i| i.block_number != num) {
        return Err(anyhow!("block {num}: receipt {} is for block {}", i.txid, i.block_number));
    }
    Ok(())
}

/// What to do with a non-2xx answer.
#[derive(Debug, PartialEq, Eq)]
enum Disposition {
    /// Transient (5xx, anything unexpected): retry after the short backoff.
    Retry,
    /// Too many requests: retry after a longer backoff.
    RateLimited,
    /// A deterministic client error: retrying cannot help.
    Fatal,
}

/// 429 is a rate limit everywhere. TronGrid also answers a keyless (or over-quota) caller with
/// 403 while it is suspended ("exceeds the frequency limit … suspended for 30s"), so a 403 FROM
/// TRONGRID is a rate limit too, not a permanent refusal. A 403 from our own node is a wrong
/// `X-Node-Token`, which no retry fixes.
fn classify_status(status: u16, is_trongrid: bool) -> Disposition {
    match status {
        429 => Disposition::RateLimited,
        403 if is_trongrid => Disposition::RateLimited,
        400..=499 => Disposition::Fatal,
        _ => Disposition::Retry,
    }
}

/// Wait after a rate limit: `Retry-After` when the server sends one (capped at 30 s), else
/// 1 s, 2 s, 4 s… capped at 16 s.
fn rate_limit_backoff(attempt: usize, retry_after_secs: Option<u64>) -> Duration {
    match retry_after_secs {
        Some(s) => Duration::from_secs(s.clamp(1, 30)),
        None => Duration::from_secs((1u64 << attempt.min(4)).min(16)),
    }
}

fn decode_block(num: u64, v: &serde_json::Value) -> anyhow::Result<Block> {
    // A real block always carries its header number. An empty `{}` (block not yet
    // available, or pruned on a lite node) MUST be an error — never a "valid empty
    // block", or the follower would advance the cursor and lose that block's deposits.
    let number = v
        .pointer("/block_header/raw_data/number")
        .and_then(|x| x.as_u64())
        .ok_or_else(|| anyhow!("block {num}: response missing block header (unavailable/pruned?)"))?;
    if number != num {
        return Err(anyhow!("block {num}: endpoint returned block {number}"));
    }
    let timestamp_ms = v
        .pointer("/block_header/raw_data/timestamp")
        .and_then(|x| x.as_i64())
        .unwrap_or(0);

    let mut transfers = Vec::new();
    let tx_count = v.get("transactions").and_then(|x| x.as_array()).map_or(0, |a| a.len());
    if let Some(txs) = v.get("transactions").and_then(|x| x.as_array()) {
        for tx in txs {
            // A transfer with no txID can't form a valid idempotency key — skip it.
            let Some(txid) = tx.get("txID").and_then(|x| x.as_str()).filter(|s| !s.is_empty()) else {
                continue;
            };
            let txid = txid.to_string();
            let success =
                tx.pointer("/ret/0/contractRet").and_then(|x| x.as_str()) == Some("SUCCESS");
            let Some(contracts) = tx.pointer("/raw_data/contract").and_then(|x| x.as_array()) else {
                continue;
            };
            for c in contracts {
                if c.get("type").and_then(|x| x.as_str()) != Some("TransferContract") {
                    continue; // native TRX only; TRC-10/TriggerSmartContract handled elsewhere
                }
                let Some(val) = c.pointer("/parameter/value") else { continue };
                let from = val.get("owner_address").and_then(|x| x.as_str()).and_then(tron::hex_to_h20);
                let to = val.get("to_address").and_then(|x| x.as_str()).and_then(tron::hex_to_h20);
                let amount = val.get("amount").and_then(|x| x.as_i64());
                if let (Some(from), Some(to), Some(amount_sun)) = (from, to, amount) {
                    transfers.push(RawTransfer { txid: txid.clone(), from, to, amount_sun, success });
                }
            }
        }
    }

    Ok(Block { number, timestamp_ms, tx_count, transfers })
}

fn decode_tx_infos(num: u64, v: &serde_json::Value) -> anyhow::Result<Vec<TxInfo>> {
    // An empty array is a valid empty block; a non-array body is a node error.
    let arr = v
        .as_array()
        .ok_or_else(|| anyhow!("block {num}: tx-info response is not a JSON array (node error?)"))?;
    let mut out = Vec::with_capacity(arr.len());
    for info in arr {
        let txid = info.get("id").and_then(|x| x.as_str()).unwrap_or_default().to_string();
        let block_number = info.get("blockNumber").and_then(|x| x.as_u64()).unwrap_or(0);
        let block_ts_ms = info.get("blockTimeStamp").and_then(|x| x.as_i64()).unwrap_or(0);
        // Only SUCCESS receipts may credit (logs from reverted txs must be ignored).
        let success = info
            .pointer("/receipt/result")
            .and_then(|x| x.as_str())
            .map(|r| r == "SUCCESS")
            .unwrap_or(false);

        let mut logs = Vec::new();
        if let Some(log_arr) = info.get("log").and_then(|x| x.as_array()) {
            for l in log_arr {
                let Some(contract) = l.get("address").and_then(|x| x.as_str()).and_then(tron::hex_to_h20)
                else {
                    continue;
                };
                let topics = l
                    .get("topics")
                    .and_then(|x| x.as_array())
                    .map(|t| t.iter().filter_map(|s| s.as_str().map(str::to_string)).collect())
                    .unwrap_or_default();
                let data = l.get("data").and_then(|x| x.as_str()).unwrap_or_default().to_string();
                logs.push(TxLog { contract, topics, data });
            }
        }
        out.push(TxInfo { txid, block_number, block_ts_ms, success, logs });
    }
    Ok(out)
}

/// Token-bucket throttle: `cap` tokens, refilled one per `1/qps` seconds. `acquire`
/// forgets a permit (the background ticker adds it back) → steady QPS with burst=cap.
struct Throttle {
    sem: Arc<Semaphore>,
}

impl Throttle {
    fn new(qps: f64) -> Self {
        let qps = qps.max(1.0);
        let cap = qps.ceil() as usize;
        let sem = Arc::new(Semaphore::new(cap));
        let refill = Duration::from_secs_f64(1.0 / qps);
        let bg = sem.clone();
        tokio::spawn(async move {
            let mut tick = tokio::time::interval(refill);
            loop {
                tick.tick().await;
                if bg.available_permits() < cap {
                    bg.add_permits(1);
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

    use std::sync::Mutex;

    use axum::extract::State;
    use axum::http::Uri;
    use axum::routing::post;
    use axum::{Json, Router};
    use serde_json::{json, Value};

    /// How a fake endpoint answers for the block it is asked about.
    #[derive(Clone, Copy)]
    enum Node {
        /// Has the block: body with one transaction, and its receipt.
        Synced,
        /// Has not reached the block: `{}` for the body, `[]` for the receipts (java-tron's answers).
        Lagging,
        /// A load balancer whose receipt backend lags: the body, but `[]` for the receipts.
        SplitBrain,
    }

    struct Fake {
        nodes: Vec<(&'static str, Node)>,
        hits: Mutex<Vec<(String, String)>>,
    }

    fn block_json(n: u64) -> Value {
        json!({
            "block_header": {"raw_data": {"number": n, "timestamp": 1_700_000_000_000i64}},
            "transactions": [{
                "txID": "aa",
                "ret": [{"contractRet": "SUCCESS"}],
                "raw_data": {"contract": [{"type": "TriggerSmartContract", "parameter": {"value": {}}}]}
            }]
        })
    }

    fn infos_json(n: u64) -> Value {
        json!([{"id": "aa", "blockNumber": n, "blockTimeStamp": 1_700_000_000_000i64,
                "receipt": {"result": "SUCCESS"}, "log": []}])
    }

    async fn answer(State(f): State<Arc<Fake>>, uri: Uri, Json(body): Json<Value>) -> Json<Value> {
        let path = uri.path().to_string();
        let (node, call) = path.trim_start_matches('/').split_once('/').unwrap();
        f.hits.lock().unwrap().push((node.to_string(), call.to_string()));
        let n = body["num"].as_u64().unwrap();
        let kind = f.nodes.iter().find(|(name, _)| *name == node).unwrap().1;
        let is_body = call.ends_with("getblockbynum");
        Json(match (kind, is_body) {
            (Node::Synced, true) | (Node::SplitBrain, true) => block_json(n),
            (Node::Synced, false) => infos_json(n),
            (Node::Lagging, true) => json!({}),
            (Node::Lagging, false) | (Node::SplitBrain, false) => json!([]),
        })
    }

    async fn serve(nodes: Vec<(&'static str, Node)>) -> (Arc<Fake>, HttpProvider) {
        let fake = Arc::new(Fake { nodes, hits: Mutex::new(Vec::new()) });
        let app = Router::new().route("/*rest", post(answer)).with_state(fake.clone());
        let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
        let addr = listener.local_addr().unwrap();
        tokio::spawn(async move { axum::serve(listener, app).await.unwrap() });
        let endpoints = fake.nodes.iter().map(|(name, _)| format!("http://{addr}/{name}")).collect();
        let p = HttpProvider::with_endpoints(endpoints, None, None, 1000.0).unwrap();
        (fake, p)
    }

    #[tokio::test]
    async fn a_block_and_its_receipts_come_from_one_endpoint() {
        // round-robin starts at the lagging node: the pair is retried on the synced one, never mixed
        let (fake, p) = serve(vec![("lagging", Node::Lagging), ("synced", Node::Synced)]).await;
        let (block, infos) = p.get_block_with_infos(Lane::Live, 77).await.unwrap();
        assert_eq!((block.number, block.tx_count, infos.len()), (77, 1, 1));
        let hits = fake.hits.lock().unwrap().clone();
        assert_eq!(hits.len(), 4, "{hits:?}");
        for node in ["lagging", "synced"] {
            let calls: Vec<&str> = hits.iter().filter(|(n, _)| n == node).map(|(_, c)| c.as_str()).collect();
            assert!(calls.contains(&"wallet/getblockbynum") && calls.contains(&"wallet/gettransactioninfobyblocknum"), "{hits:?}");
        }
    }

    #[tokio::test]
    async fn empty_receipts_for_a_block_with_transactions_are_never_accepted() {
        let (_fake, p) = serve(vec![("split", Node::SplitBrain), ("synced", Node::Synced)]).await;
        let (_, infos) = p.get_block_with_infos(Lane::Backfill, 78).await.unwrap();
        assert_eq!(infos.len(), 1);

        let (_fake, p) = serve(vec![("split", Node::SplitBrain)]).await;
        let e = p.get_block_with_infos(Lane::Live, 79).await.unwrap_err().to_string();
        assert!(e.contains("0 receipts for 1 transactions"), "{e}");
    }

    #[test]
    fn receipts_must_match_the_block() {
        let b = decode_block(5, &block_json(5)).unwrap();
        let ok = decode_tx_infos(5, &infos_json(5)).unwrap();
        assert!(check_block_infos(5, &b, &ok).is_ok());
        assert!(check_block_infos(5, &b, &[]).is_err());
        let other = decode_tx_infos(5, &infos_json(6)).unwrap();
        assert!(check_block_infos(5, &b, &other).unwrap_err().to_string().contains("is for block 6"));
        // an empty block: no transactions, no receipts
        let empty = decode_block(9, &json!({"block_header": {"raw_data": {"number": 9}}})).unwrap();
        assert_eq!(empty.tx_count, 0);
        assert!(check_block_infos(9, &empty, &[]).is_ok());
    }

    #[test]
    fn trongrid_403_is_a_rate_limit_not_a_permanent_error() {
        assert_eq!(classify_status(403, true), Disposition::RateLimited);
        assert_eq!(classify_status(429, true), Disposition::RateLimited);
        assert_eq!(classify_status(429, false), Disposition::RateLimited);
        // our own node answering 403 = wrong X-Node-Token: retrying cannot help
        assert_eq!(classify_status(403, false), Disposition::Fatal);
        assert_eq!(classify_status(400, true), Disposition::Fatal);
        assert_eq!(classify_status(404, true), Disposition::Fatal);
        assert_eq!(classify_status(500, true), Disposition::Retry);
        assert_eq!(classify_status(503, false), Disposition::Retry);
    }

    #[test]
    fn rate_limit_backoff_grows_and_honours_retry_after() {
        let got: Vec<u64> = (0..6).map(|a| rate_limit_backoff(a, None).as_secs()).collect();
        assert_eq!(got, vec![1, 2, 4, 8, 16, 16]);
        assert_eq!(rate_limit_backoff(0, Some(12)), Duration::from_secs(12));
        assert_eq!(rate_limit_backoff(0, Some(600)), Duration::from_secs(30));
        assert_eq!(rate_limit_backoff(0, Some(0)), Duration::from_secs(1));
    }
}
