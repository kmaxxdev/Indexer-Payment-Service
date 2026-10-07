//! HTTP chain source for java-tron / TronGrid. Endpoint-agnostic: point it at your
//! own full/lite node or TronGrid via TRON_HTTP_ENDPOINTS. Round-robins endpoints,
//! throttles to a configured QPS (TronGrid free ≈ 15), and retries with backoff.
//!
//! Only two calls per block are needed:
//!  - `/wallet/getblockbynum`               → native TRX transfers (in the block body)
//!  - `/wallet/gettransactioninfobyblocknum`→ receipts + logs (TRC-20 Transfer events)

use std::sync::atomic::{AtomicUsize, Ordering};
use std::sync::Arc;
use std::time::Duration;

use anyhow::{anyhow, Context};
use tokio::sync::Semaphore;

use crate::config::Config;
use crate::model::{Block, BlockHead, RawTransfer, TxInfo, TxLog};
use crate::tron;

pub struct HttpProvider {
    client: reqwest::Client,
    endpoints: Vec<String>,
    api_key: Option<String>,
    node_token: Option<String>,
    next: AtomicUsize,
    throttle: Throttle,
    max_retries: usize,
}

impl HttpProvider {
    pub fn new(cfg: &Config) -> anyhow::Result<Self> {
        let client = reqwest::Client::builder()
            .timeout(Duration::from_secs(20))
            .connect_timeout(Duration::from_secs(5))
            .build()?;
        Ok(Self {
            client,
            endpoints: cfg.http_endpoints.clone(),
            api_key: cfg.api_key.clone(),
            node_token: cfg.node_token.clone(),
            next: AtomicUsize::new(0),
            throttle: Throttle::new(cfg.max_qps),
            max_retries: 4,
        })
    }

    fn next_endpoint(&self) -> &str {
        let i = self.next.fetch_add(1, Ordering::Relaxed) % self.endpoints.len();
        &self.endpoints[i]
    }

    async fn post(&self, path: &str, body: serde_json::Value) -> anyhow::Result<serde_json::Value> {
        let mut last_err: Option<anyhow::Error> = None;
        for attempt in 0..self.max_retries {
            self.throttle.acquire().await;
            let endpoint = self.next_endpoint().to_string();
            let url = format!("{endpoint}{path}");
            let is_trongrid = endpoint.contains("trongrid");
            let mut req = self.client.post(&url).json(&body);
            // Scope each secret to its own provider so a rotated endpoint never
            // receives the other's credential (our node token must not reach TronGrid).
            if is_trongrid {
                if let Some(k) = &self.api_key {
                    req = req.header("TRON-PRO-API-KEY", k);
                }
            } else if let Some(t) = &self.node_token {
                req = req.header("X-Node-Token", t);
            }

            // How long to wait before the next attempt; a rate limit waits longer.
            let mut rate_limit_wait: Option<Duration> = None;
            match req.send().await {
                Ok(resp) => {
                    let status = resp.status();
                    if status.is_success() {
                        let v: serde_json::Value = resp.json().await.context("decode json body")?;
                        // TRON returns HTTP 200 with {"Error": ...} for in-band errors.
                        match v.get("Error").and_then(|e| e.as_str()) {
                            Some(err) => last_err = Some(anyhow!("{url}: node error: {err}")),
                            None => return Ok(v),
                        }
                    } else {
                        match classify_status(status.as_u16(), is_trongrid) {
                            // Deterministic client errors won't succeed on retry.
                            Disposition::Fatal => return Err(anyhow!("{url} -> HTTP {status}")),
                            Disposition::RateLimited => {
                                let retry_after = resp
                                    .headers()
                                    .get("retry-after")
                                    .and_then(|v| v.to_str().ok())
                                    .and_then(|s| s.trim().parse::<u64>().ok());
                                rate_limit_wait = Some(rate_limit_backoff(attempt, retry_after));
                                last_err = Some(anyhow!("{url} -> HTTP {status} (rate limited)"));
                            }
                            Disposition::Retry => last_err = Some(anyhow!("{url} -> HTTP {status}")),
                        }
                    }
                }
                Err(e) => last_err = Some(anyhow!("{url}: {e}")),
            }

            // Back off between attempts, but not after the last one.
            if attempt + 1 < self.max_retries {
                let wait = match rate_limit_wait {
                    Some(w) => {
                        tracing::warn!(url = %url, retry_in_ms = w.as_millis() as u64, "rate limited");
                        w
                    }
                    None => Duration::from_millis(200 * (attempt as u64 + 1)),
                };
                tokio::time::sleep(wait).await;
            }
        }
        Err(last_err.unwrap_or_else(|| anyhow!("request to {path} failed")))
    }

    /// Current chain head (the latest produced block).
    pub async fn get_now_block(&self) -> anyhow::Result<BlockHead> {
        let v = self.post("/wallet/getnowblock", serde_json::json!({})).await?;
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

    /// Native TRX transfers in a block.
    pub async fn get_block_by_num(&self, num: u64) -> anyhow::Result<Block> {
        let v = self.post("/wallet/getblockbynum", serde_json::json!({ "num": num })).await?;
        decode_block(num, &v)
    }

    /// Receipts + logs for every tx in a block (for TRC-20 Transfer events).
    pub async fn get_transaction_info_by_block_num(&self, num: u64) -> anyhow::Result<Vec<TxInfo>> {
        let v = self
            .post("/wallet/gettransactioninfobyblocknum", serde_json::json!({ "num": num }))
            .await?;
        decode_tx_infos(num, &v)
    }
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

    Ok(Block { number, timestamp_ms, transfers })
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
