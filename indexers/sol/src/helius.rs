//! Helius integration: enhanced-webhook management for the shards of `shards.rs` (each webhook's
//! `accountAddresses` is its shard's FULL list — Helius `PUT` replaces the list) and the webhook
//! payload reader.
//!
//! The webhook is a notification only. Of each payload entry we read the signature and nothing
//! else; the deposit itself is decoded from `getTransaction` at finalized commitment
//! (`rpc::parse_raw`), exactly as the backfill does. So the webhook subscribes to every transaction
//! type: `TRANSFER` alone would miss program-routed payments that still move SOL / USDC / USDT into a
//! watched account, and the re-fetch decides what is a deposit.
//!
//! Shard `n` is recognised on `GET /v0/webhooks` by its `webhookURL`: `HELIUS_WEBHOOK_URL` itself
//! for shard 0 (the pre-sharding single webhook), `HELIUS_WEBHOOK_URL/<n>` for the others.

use std::collections::HashSet;
use std::time::Duration;

use anyhow::{anyhow, Context};
use serde::Deserialize;
use serde_json::{json, Value};

use crate::rpc::is_signature;
use crate::shards::{PutOutcome, Remote, MAX_WEBHOOK_ADDRESSES};

pub const API: &str = "https://api.helius.xyz";
pub const TRANSACTION_TYPES: &[&str] = &["ANY"];

pub struct Helius {
    pub http: reqwest::Client,
    /// `API` in production; a local mock in tests.
    pub api_base: String,
    pub api_key: String,
    /// Shard 0's URL; the base of the others.
    pub webhook_url: String,
    pub auth_header: String,
}

/// One webhook as `GET /v0/webhooks` lists it (only the fields we read).
#[derive(Deserialize, Default)]
#[serde(default)]
struct Listed {
    #[serde(rename = "webhookID")]
    id: Option<String>,
    #[serde(rename = "webhookURL")]
    url: Option<String>,
    #[serde(rename = "transactionTypes")]
    types: Vec<String>,
    #[serde(rename = "webhookType")]
    kind: Option<String>,
    #[serde(rename = "authHeader")]
    auth: Option<String>,
    #[serde(rename = "accountAddresses")]
    addresses: Vec<String>,
}

/// reqwest errors print the request URL, which carries `?api-key=`.
fn scrub(e: reqwest::Error) -> anyhow::Error {
    anyhow!(e.without_url())
}

/// Shard `n`'s webhook URL: `base` for 0, `base/<n>` otherwise (a query string stays at the end).
pub fn shard_url(base: &str, n: usize) -> String {
    if n == 0 {
        return base.to_string();
    }
    let (path, query) = match base.split_once('?') {
        Some((p, q)) => (p, Some(q)),
        None => (base, None),
    };
    let mut u = format!("{}/{n}", path.trim_end_matches('/'));
    if let Some(q) = query {
        u.push('?');
        u.push_str(q);
    }
    u
}

/// The shard a listed `webhookURL` belongs to, if it is one of ours.
pub fn shard_of(base: &str, url: &str) -> Option<usize> {
    if url == base {
        return Some(0);
    }
    let path = url.split('?').next()?;
    let n: usize = path.rsplit('/').next()?.parse().ok()?;
    // the round trip rejects `/0`, `/01`, other hosts and other query strings
    (n > 0 && shard_url(base, n) == url).then_some(n)
}

impl Helius {
    /// Provider sync and the receiver need all three: without the API key there is nothing to
    /// manage, and without the secret the receiver would accept anyone's payloads.
    pub fn enabled(&self) -> bool {
        !self.api_key.is_empty() && !self.webhook_url.is_empty() && !self.auth_header.is_empty()
    }

    fn url(&self, path: &str) -> String {
        format!("{}{path}?api-key={}", self.api_base.trim_end_matches('/'), self.api_key)
    }

    fn webhook_body(&self, shard: usize, addresses: &[String]) -> anyhow::Result<Value> {
        if addresses.len() > MAX_WEBHOOK_ADDRESSES {
            return Err(anyhow!("{} addresses for one webhook, over the Helius cap {MAX_WEBHOOK_ADDRESSES}", addresses.len()));
        }
        Ok(json!({
            "webhookURL": shard_url(&self.webhook_url, shard),
            "transactionTypes": TRANSACTION_TYPES,
            "accountAddresses": addresses,
            "webhookType": "enhanced",
            "authHeader": self.auth_header,
        }))
    }
}

impl crate::shards::Provider for Helius {
    /// `GET /v0/webhooks` (not billed): our shards, recognised by URL.
    async fn list(&self) -> anyhow::Result<Vec<Remote>> {
        let list: Vec<Listed> = self
            .http
            .get(self.url("/v0/webhooks"))
            .send()
            .await
            .map_err(scrub)?
            .error_for_status()
            .map_err(scrub)
            .context("GET /v0/webhooks")?
            .json()
            .await
            .map_err(scrub)?;
        let mut out = Vec::new();
        for h in list {
            let Some(shard) = h.url.as_deref().and_then(|u| shard_of(&self.webhook_url, u)) else { continue };
            let current = is_current(&h.types, h.kind.as_deref(), h.auth.as_deref(), &self.auth_header);
            let id = h.id.ok_or_else(|| anyhow!("webhook without webhookID"))?;
            out.push(Remote { id, shard, addresses: h.addresses, current });
        }
        Ok(out)
    }

    /// `POST /v0/webhooks` (100 credits).
    async fn create(&self, shard: usize, addresses: &[String]) -> anyhow::Result<String> {
        let created: Value = self
            .http
            .post(self.url("/v0/webhooks"))
            .json(&self.webhook_body(shard, addresses)?)
            .send()
            .await
            .map_err(scrub)?
            .error_for_status()
            .map_err(scrub)
            .context("POST /v0/webhooks")?
            .json()
            .await
            .map_err(scrub)?;
        let id = created.get("webhookID").and_then(Value::as_str).ok_or_else(|| anyhow!("create webhook: no webhookID in {created}"))?;
        Ok(id.to_string())
    }

    /// Replace the webhook's address list (Helius PUT semantics, 100 credits), 5 attempts with
    /// backoff. A 404 is not retried: the webhook is gone and the caller recreates it.
    async fn put(&self, id: &str, shard: usize, addresses: &[String]) -> anyhow::Result<PutOutcome> {
        let body = self.webhook_body(shard, addresses)?;
        let mut delay = Duration::from_secs(1);
        let mut last: Option<anyhow::Error> = None;
        for attempt in 1..=5 {
            match self.http.put(self.url(&format!("/v0/webhooks/{id}"))).json(&body).send().await {
                Ok(r) if r.status().is_success() => return Ok(PutOutcome::Updated),
                Ok(r) if r.status().as_u16() == 404 => return Ok(PutOutcome::Gone),
                Ok(r) => {
                    let st = r.status();
                    let txt = r.text().await.unwrap_or_default();
                    last = Some(anyhow!("PUT webhook: {st} {txt}"));
                }
                Err(e) => last = Some(scrub(e)),
            }
            if attempt < 5 {
                tracing::warn!(attempt, shard, "helius PUT failed: {} — retrying in {delay:?}", last.as_ref().unwrap());
                tokio::time::sleep(delay).await;
                delay = (delay * 2).min(Duration::from_secs(30));
            }
        }
        Err(last.unwrap())
    }
}

/// The provider-side webhook already has our settings: every transaction type, enhanced, our
/// auth header (when Helius reports it).
fn is_current(types: &[String], kind: Option<&str>, auth: Option<&str>, auth_header: &str) -> bool {
    let types_ok = types.len() == 1 && types[0].eq_ignore_ascii_case("ANY");
    let kind_ok = kind == Some("enhanced");
    let auth_ok = auth.is_none_or(|a| a == auth_header);
    types_ok && kind_ok && auth_ok
}

/// Signatures named by a Helius webhook payload (an array of enhanced transactions, or one),
/// de-duplicated, plus the number of entries without a plausible signature. Nothing else in the
/// payload is read: its amounts, accounts and error flags are not trusted.
pub fn webhook_signatures(payload: &Value) -> (Vec<String>, usize) {
    let items: Vec<&Value> = match payload {
        Value::Array(a) => a.iter().collect(),
        other => vec![other],
    };
    let mut seen = HashSet::new();
    let (mut out, mut rejected) = (Vec::new(), 0);
    for it in items {
        match it.get("signature").and_then(Value::as_str) {
            Some(s) if is_signature(s) => {
                if seen.insert(s) {
                    out.push(s.to_string());
                }
            }
            _ => rejected += 1,
        }
    }
    (out, rejected)
}

#[cfg(test)]
mod tests {
    use super::*;
    use std::sync::{Arc, Mutex};

    const FIXTURE: &str = include_str!("../tests/fixtures/helius_enhanced.json");

    #[test]
    fn payload_yields_signatures_only() {
        let payload: Value = serde_json::from_str(FIXTURE).unwrap();
        let (sigs, rejected) = webhook_signatures(&payload);
        // five entries: one signature repeated, one garbage; the failed transaction is still named
        // (the finalized re-fetch decides it moved nothing)
        assert_eq!(
            sigs,
            vec![
                "5fixtureSig111111111111111111111111111111111111111111111111111111111111111111111111111".to_string(),
                "5fixtureSig111111111111111111111111111111111111111111111111111111111111111111111111112".to_string(),
                "5fixtureSig111111111111111111111111111111111111111111111111111111111111111111111111113".to_string(),
            ]
        );
        assert_eq!(rejected, 1);
        // a single object (not an array) is accepted too
        assert_eq!(webhook_signatures(&payload[0]).0.len(), 1);
        assert_eq!(webhook_signatures(&json!({"no": "signature"})), (vec![], 1));
    }

    #[test]
    fn current_settings() {
        let any = vec!["ANY".to_string()];
        assert!(is_current(&any, Some("enhanced"), Some("s"), "s"));
        assert!(is_current(&["any".to_string()], Some("enhanced"), None, "s"));
        assert!(!is_current(&["TRANSFER".to_string()], Some("enhanced"), Some("s"), "s"));
        assert!(!is_current(&any, Some("raw"), Some("s"), "s"));
        assert!(!is_current(&any, Some("enhanced"), Some("old"), "s"));
    }

    #[test]
    fn shard_urls_round_trip() {
        let base = "https://hooks.test/sol/helius";
        assert_eq!(shard_url(base, 0), base);
        assert_eq!(shard_url(base, 7), "https://hooks.test/sol/helius/7");
        assert_eq!(shard_url("https://h/x/?a=1", 2), "https://h/x/2?a=1");
        for n in [0, 1, 7, 44, 120] {
            assert_eq!(shard_of(base, &shard_url(base, n)), Some(n));
            assert_eq!(shard_of("https://h/x?a=1", &shard_url("https://h/x?a=1", n)), Some(n));
        }
        for other in ["https://elsewhere/hook", "https://hooks.test/sol/helius/0", "https://hooks.test/sol/helius/01", "https://hooks.test/sol/helius/x", "https://hooks.test/sol/helius/1/2", "https://hooks.test/sol/helius2"] {
            assert_eq!(shard_of(base, other), None, "{other}");
        }
    }

    /// A local stand-in for the Helius API: shard 0 exists but is still on `TRANSFER` (stale),
    /// shard 3 is ours too, a foreign webhook is ignored; a PUT to a deleted webhook answers 404.
    #[tokio::test]
    async fn lists_shards_puts_and_creates_over_http() {
        use crate::shards::Provider;
        use axum::extract::{Path, State};
        use axum::routing::{get, put};

        #[derive(Clone, Default)]
        struct Mock {
            bodies: Arc<Mutex<Vec<(String, Value)>>>,
        }
        let mock = Mock::default();
        let app = axum::Router::new()
            .route(
                "/v0/webhooks",
                get(|| async {
                    axum::Json(json!([
                        {"webhookID": "other", "webhookURL": "https://elsewhere/hook", "accountAddresses": ["Z"]},
                        {"webhookID": "wh-1", "webhookURL": "https://hooks.test/sol/helius", "transactionTypes": ["TRANSFER"], "webhookType": "enhanced", "accountAddresses": ["A"]},
                        {"webhookID": "wh-3", "webhookURL": "https://hooks.test/sol/helius/3", "transactionTypes": ["ANY"], "webhookType": "enhanced", "authHeader": "secret", "accountAddresses": ["C", "D"]}
                    ]))
                })
                .post(|State(m): State<Mock>, axum::Json(b): axum::Json<Value>| async move {
                    m.bodies.lock().unwrap().push(("POST".into(), b));
                    axum::Json(json!({"webhookID": "wh-new"}))
                }),
            )
            .route(
                "/v0/webhooks/:id",
                put(|State(m): State<Mock>, Path(id): Path<String>, axum::Json(b): axum::Json<Value>| async move {
                    m.bodies.lock().unwrap().push((format!("PUT {id}"), b));
                    if id == "gone" {
                        axum::http::StatusCode::NOT_FOUND
                    } else {
                        axum::http::StatusCode::OK
                    }
                }),
            )
            .with_state(mock.clone());
        let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
        let addr = listener.local_addr().unwrap();
        tokio::spawn(async move { axum::serve(listener, app).await.unwrap() });

        let h = Helius {
            http: reqwest::Client::new(),
            api_base: format!("http://{addr}"),
            api_key: "k".into(),
            webhook_url: "https://hooks.test/sol/helius".into(),
            auth_header: "secret".into(),
        };
        let listed = h.list().await.unwrap();
        assert_eq!(
            listed,
            vec![
                Remote { id: "wh-1".into(), shard: 0, addresses: vec!["A".into()], current: false },
                Remote { id: "wh-3".into(), shard: 3, addresses: vec!["C".into(), "D".into()], current: true },
            ]
        );
        let ab = vec!["A".to_string(), "B".to_string()];
        assert_eq!(h.put("wh-1", 0, &ab).await.unwrap(), PutOutcome::Updated);
        assert_eq!(h.put("gone", 5, &ab).await.unwrap(), PutOutcome::Gone);
        assert_eq!(h.create(5, &ab).await.unwrap(), "wh-new");
        let too_many = vec!["A".to_string(); MAX_WEBHOOK_ADDRESSES + 1];
        assert!(h.create(6, &too_many).await.is_err());

        let bodies = mock.bodies.lock().unwrap();
        let calls: Vec<&str> = bodies.iter().map(|(c, _)| c.as_str()).collect();
        assert_eq!(calls, vec!["PUT wh-1", "PUT gone", "POST"]);
        let urls: Vec<&str> = bodies.iter().map(|(_, b)| b["webhookURL"].as_str().unwrap()).collect();
        assert_eq!(urls, vec!["https://hooks.test/sol/helius", "https://hooks.test/sol/helius/5", "https://hooks.test/sol/helius/5"]);
        for (_, b) in bodies.iter() {
            assert_eq!(b["transactionTypes"], json!(["ANY"]));
            assert_eq!(b["webhookType"], "enhanced");
            assert_eq!(b["authHeader"], "secret");
            assert_eq!(b["accountAddresses"], json!(["A", "B"]));
        }
    }
}
