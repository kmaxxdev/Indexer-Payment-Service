//! tonapi (Tonkeeper) integration: address normalization, realtime-webhook management
//! (`rt.tonapi.io`: find/create the webhook, batched account-tx subscriptions, status and
//! back-online, the provider's own subscription list), the paged `/v2/accounts/{id}/events` reader
//! and parser shared by the receiver and the backfill, the bulk raw-account read
//! (`last_transaction_lt` of 100 accounts per request) the backfill pre-checks with, and the USDT
//! master's `get_wallet_address` get-method (the canonical jetton wallet of a deposit address).
//!
//! Every call takes a token from the shared [`Limiter`] first.

use std::collections::HashMap;
use std::sync::Arc;
use std::time::Duration;

use anyhow::{anyhow, Context};
use base64::Engine;
use serde_json::{json, Value};

use crate::limiter::{self, Class, Limiter};
use crate::store::Deposit;

pub const RT_API: &str = "https://rt.tonapi.io";
pub const CONFIRMATIONS: u32 = 1;
/// `GET /v2/accounts/{id}/events` page size (the API maximum).
pub const EVENTS_PAGE: u32 = 100;
/// `POST /v2/blockchain/accounts/_bulk` accounts per request (tonapi answers 400 above 100,
/// checked 2026-09-29).
pub const BULK_ACCOUNTS: usize = 100;
/// `GET rt/webhooks/{id}/account-tx/subscriptions` page size (the API maximum).
pub const SUBSCRIPTIONS_PAGE: usize = 1000;
/// Tether USDT jetton master on TON (user-friendly form; decoded + logged at boot).
pub const USDT_MASTER_FRIENDLY: &str = "EQCxE6mUtQJKFnGfaROTKOt1lZbDiiX1kCixRv7Nw2Id_sDs";
pub const USDT_MASTER_RAW: &str = "0:b113a994b5024a16719f69139328eb759596c38a25f59028b146fecdc3621dfe";
/// Longest decimal amount accepted (`u64::MAX` has 20 digits; USDT and nanoton amounts fit).
const MAX_AMOUNT_DIGITS: usize = 20;
/// 429 backoffs per call before it fails.
const MAX_429: u32 = 3;
/// Transport / 5xx attempts per subscription batch.
const SUBSCRIBE_ATTEMPTS: u32 = 5;

// ── addresses ──────────────────────────────────────────────────────────────────────────

/// CRC-16/XMODEM (poly 0x1021, init 0) as used by TON user-friendly addresses.
fn crc16(data: &[u8]) -> u16 {
    let mut crc: u16 = 0;
    for &b in data {
        crc ^= (b as u16) << 8;
        for _ in 0..8 {
            crc = if crc & 0x8000 != 0 { (crc << 1) ^ 0x1021 } else { crc << 1 };
        }
    }
    crc
}

/// Normalize a TON address (raw `wc:hex` or user-friendly base64/base64url, EQ…/UQ…)
/// to raw lowercase `wc:<64 hex>`. Verifies the crc16 of friendly forms.
pub fn normalize(s: &str) -> Option<String> {
    let s = s.trim();
    if let Some((wc, hex)) = s.split_once(':') {
        let wc: i32 = wc.parse().ok()?;
        if hex.len() != 64 || !hex.bytes().all(|b| b.is_ascii_hexdigit()) {
            return None;
        }
        return Some(format!("{wc}:{}", hex.to_ascii_lowercase()));
    }
    if s.len() != 48 {
        return None;
    }
    let std_form: String = s.chars().map(|c| match c { '-' => '+', '_' => '/', c => c }).collect();
    let bytes = base64::engine::general_purpose::STANDARD.decode(std_form).ok()?;
    if bytes.len() != 36 {
        return None;
    }
    let tag = bytes[0] & 0x7f; // strip the testnet flag
    if tag != 0x11 && tag != 0x51 {
        return None;
    }
    if crc16(&bytes[..34]) != u16::from_be_bytes([bytes[34], bytes[35]]) {
        return None;
    }
    let wc = bytes[1] as i8 as i32;
    Some(format!("{wc}:{}", hex::encode(&bytes[2..34])))
}

/// Raw → user-friendly base64url (bounceable `EQ…` or non-bounceable `UQ…`), for logs.
pub fn to_friendly(raw: &str, bounceable: bool) -> Option<String> {
    let (wc, hex) = raw.split_once(':')?;
    let wc: i32 = wc.parse().ok()?;
    let hash = hex::decode(hex).ok()?;
    if hash.len() != 32 {
        return None;
    }
    let mut b = Vec::with_capacity(36);
    b.push(if bounceable { 0x11 } else { 0x51 });
    b.push(wc as i8 as u8);
    b.extend_from_slice(&hash);
    let c = crc16(&b);
    b.extend_from_slice(&c.to_be_bytes());
    Some(base64::engine::general_purpose::URL_SAFE.encode(b))
}

// ── provider client ────────────────────────────────────────────────────────────────────

pub struct TonApi {
    pub http: reqwest::Client,
    pub key: String,
    pub base: String,
    pub webhook_url: String,
    pub webhook_secret: String,
    /// The one request budget (see limiter.rs).
    pub limiter: Arc<Limiter>,
}

/// One page of account events, newest first. `next_from` = the `before_lt` of the next (older)
/// page; 0 = no older events.
#[derive(Debug, Default, Clone, PartialEq)]
pub struct EventsPage {
    pub events: Vec<Value>,
    pub next_from: u64,
}

/// Our webhook as `GET rt/webhooks` lists it.
#[derive(Debug, Clone, PartialEq)]
pub struct Webhook {
    pub id: String,
    /// online | offline | suspended (suspended = the tonconsole balance ran out).
    pub status: String,
    /// How many accounts tonapi has subscribed for it.
    pub subscribed_accounts: Option<u64>,
}

/// A subscription batch tonapi refused with a 4xx (retrying the same body cannot help).
#[derive(Debug)]
pub struct Rejected {
    pub status: u16,
    pub body: String,
}

impl TonApi {
    /// Provider sync needs the key, our public URL and a secret (the receiver refuses to run open).
    pub fn enabled(&self) -> bool {
        !self.key.is_empty() && !self.webhook_url.is_empty() && !self.webhook_secret.is_empty()
    }

    /// The endpoint registered with tonapi: our receiver URL + the secret as the last segment.
    pub fn endpoint(&self) -> String {
        format!("{}/{}", self.webhook_url.trim_end_matches('/'), self.webhook_secret)
    }

    fn req(&self, m: reqwest::Method, url: String) -> reqwest::RequestBuilder {
        let r = self.http.request(m, url);
        if self.key.is_empty() {
            r
        } else {
            r.bearer_auth(&self.key)
        }
    }

    /// One paced call. `Ok(Err((status, body)))` = a definitive 4xx answer; `Err` = transport,
    /// 5xx, or 429 after three backoffs (1→2→4 s or Retry-After, pausing every caller).
    async fn call(&self, class: Class, build: impl Fn() -> reqwest::RequestBuilder) -> anyhow::Result<Result<Value, (u16, String)>> {
        let mut attempt = 0u32;
        loop {
            self.limiter.acquire(class).await;
            let resp = build().send().await.context("tonapi request")?;
            let status = resp.status();
            if status.as_u16() == 429 && attempt < MAX_429 {
                let wait = resp.headers().get("retry-after").and_then(|h| h.to_str().ok()).and_then(|s| s.parse::<u64>().ok()).unwrap_or(1 << attempt).clamp(1, 10);
                attempt += 1;
                tracing::debug!(class = class.name(), "tonapi 429 — every caller waits {wait}s");
                self.limiter.throttled(Duration::from_secs(wait));
                continue;
            }
            let body = resp.text().await.context("tonapi body")?;
            if status.is_success() {
                let v = if body.trim().is_empty() { Value::Null } else { serde_json::from_str(&body).context("tonapi json")? };
                return Ok(Ok(v));
            }
            if status.is_client_error() && status.as_u16() != 429 {
                return Ok(Err((status.as_u16(), body)));
            }
            return Err(anyhow!("tonapi http {status}: {}", body.chars().take(200).collect::<String>()));
        }
    }

    /// Paced GET counted to the calling task's class.
    async fn get(&self, url: String) -> anyhow::Result<Result<Value, (u16, String)>> {
        self.call(limiter::current_class(), || self.req(reqwest::Method::GET, url.clone())).await
    }

    /// rt.tonapi.io management call (counted as `Subscribe`); a 4xx is an error here.
    async fn rt(&self, m: reqwest::Method, path: &str, body: Option<&Value>) -> anyhow::Result<Value> {
        let url = format!("{RT_API}{path}");
        let what = format!("{m} rt{path}");
        let r = self
            .call(Class::Subscribe, || {
                let r = self.req(m.clone(), url.clone());
                match body {
                    Some(b) => r.json(b),
                    None => r,
                }
            })
            .await
            .context(what.clone())?;
        r.map_err(|(st, body)| anyhow!("{what}: http {st} {}", body.chars().take(200).collect::<String>()))
    }

    /// Every webhook of this key, ours picked by endpoint.
    pub async fn find_webhook(&self) -> anyhow::Result<Option<Webhook>> {
        let list = self.rt(reqwest::Method::GET, "/webhooks", None).await?;
        Ok(parse_webhooks(&list, &self.endpoint()))
    }

    /// Find our webhook (endpoint match) or create it. `true` = created just now.
    pub async fn ensure_webhook(&self) -> anyhow::Result<(Webhook, bool)> {
        if let Some(w) = self.find_webhook().await? {
            return Ok((w, false));
        }
        let created = self.rt(reqwest::Method::POST, "/webhooks", Some(&json!({"endpoint": self.endpoint()}))).await?;
        let id = created.get("webhook_id").or_else(|| created.get("id")).map(id_string).ok_or_else(|| anyhow!("create webhook: no id in {created}"))?;
        Ok((Webhook { id, status: "online".into(), subscribed_accounts: Some(0) }, true))
    }

    /// Tell tonapi the receiver is up again (after tonapi marked the webhook offline).
    pub async fn back_online(&self, id: &str) -> anyhow::Result<()> {
        self.rt(reqwest::Method::POST, &format!("/webhooks/{id}/back-online"), None).await.map(|_| ())
    }

    /// Subscribe one batch of raw addresses to account-tx notifications. Transport errors, 5xx
    /// and 429 are retried (5 attempts, 1→30 s); `Ok(Err(_))` = tonapi refused the batch (4xx).
    pub async fn subscribe(&self, id: &str, accounts: &[String]) -> anyhow::Result<Result<(), Rejected>> {
        let body = json!({"accounts": accounts.iter().map(|a| json!({"account_id": a})).collect::<Vec<_>>()});
        let url = format!("{RT_API}/webhooks/{id}/account-tx/subscribe");
        let mut delay = Duration::from_secs(1);
        let mut attempt = 1;
        loop {
            match self.call(Class::Subscribe, || self.req(reqwest::Method::POST, url.clone()).json(&body)).await {
                Ok(Ok(_)) => return Ok(Ok(())),
                Ok(Err((status, body))) => return Ok(Err(Rejected { status, body: body.chars().take(300).collect() })),
                Err(e) if attempt >= SUBSCRIBE_ATTEMPTS => return Err(e.context(format!("subscribe {} accounts", accounts.len()))),
                Err(e) => tracing::warn!(attempt, accounts = accounts.len(), "tonapi subscribe failed: {e:#} — retrying in {delay:?}"),
            }
            tokio::time::sleep(delay).await;
            delay = (delay * 2).min(Duration::from_secs(30));
            attempt += 1;
        }
    }

    /// One page of the accounts tonapi has subscribed for the webhook.
    pub async fn subscriptions(&self, id: &str, offset: usize) -> anyhow::Result<Vec<String>> {
        let v = self.rt(reqwest::Method::GET, &format!("/webhooks/{id}/account-tx/subscriptions?offset={offset}&limit={SUBSCRIPTIONS_PAGE}"), None).await?;
        parse_subscriptions(&v)
    }

    /// `last_transaction_lt` of up to 100 raw addresses (`0` = no transaction ever). One request.
    pub async fn last_lts(&self, accounts: &[String]) -> anyhow::Result<HashMap<String, u64>> {
        anyhow::ensure!(accounts.len() <= BULK_ACCOUNTS, "at most {BULK_ACCOUNTS} accounts per bulk read");
        let url = format!("{}/v2/blockchain/accounts/_bulk", self.base.trim_end_matches('/'));
        let body = json!({"account_ids": accounts});
        match self.call(limiter::current_class(), || self.req(reqwest::Method::POST, url.clone()).json(&body)).await? {
            Ok(v) => parse_raw_accounts(&v).map_err(|e| anyhow!("bulk accounts: {e}")),
            Err((st, body)) => Err(anyhow!("POST blockchain/accounts/_bulk: http {st} {}", body.chars().take(200).collect::<String>())),
        }
    }

    /// `GET /v2/accounts/{raw}/events?limit=…[&before_lt=…]`: events strictly older than `before_lt`.
    pub async fn events(&self, account: &str, before_lt: Option<u64>, limit: u32) -> anyhow::Result<EventsPage> {
        let mut url = format!("{}/v2/accounts/{account}/events?limit={}", self.base.trim_end_matches('/'), limit.clamp(1, EVENTS_PAGE));
        if let Some(b) = before_lt {
            url.push_str(&format!("&before_lt={b}"));
        }
        match self.get(url).await? {
            Ok(v) => parse_events_page(&v).map_err(|e| anyhow!("events page: {e}")),
            Err((st, body)) => Err(anyhow!("GET accounts/{account}/events: http {st} {}", body.chars().take(200).collect::<String>())),
        }
    }

    /// The canonical USDT jetton wallet of `owner`, from the master contract itself
    /// (`get_wallet_address(owner)`). `Ok(None)` = the master gave no usable answer.
    pub async fn usdt_wallet_of(&self, owner: &str) -> anyhow::Result<Option<String>> {
        let url = format!("{}/v2/blockchain/accounts/{USDT_MASTER_RAW}/methods/get_wallet_address?args={owner}", self.base.trim_end_matches('/'));
        Ok(match self.get(url).await? {
            Ok(v) => parse_wallet_address(&v),
            Err((st, body)) => {
                tracing::warn!(owner, status = st, "get_wallet_address refused: {}", body.chars().take(200).collect::<String>());
                None
            }
        })
    }
}

/// `GET rt/webhooks` → the one whose endpoint is ours.
pub fn parse_webhooks(v: &Value, endpoint: &str) -> Option<Webhook> {
    v.get("webhooks")?.as_array()?.iter().find(|h| h.get("endpoint").and_then(Value::as_str) == Some(endpoint)).and_then(|h| {
        Some(Webhook {
            id: id_string(h.get("id")?),
            status: h.get("status").and_then(Value::as_str).unwrap_or("unknown").to_string(),
            subscribed_accounts: h.get("subscribed_accounts").and_then(Value::as_u64),
        })
    })
}

/// `{account_tx_subscriptions: [{account_id, …}]}` → raw addresses (unparseable ones dropped).
pub fn parse_subscriptions(v: &Value) -> anyhow::Result<Vec<String>> {
    let list = v.get("account_tx_subscriptions").and_then(Value::as_array).ok_or_else(|| anyhow!("no account_tx_subscriptions array"))?;
    Ok(list.iter().filter_map(|s| s.get("account_id").and_then(Value::as_str)).filter_map(normalize).collect())
}

/// `{accounts: [{address, status, last_transaction_lt}]}` → raw address → last lt
/// (`nonexist` / absent lt → 0).
pub fn parse_raw_accounts(v: &Value) -> Result<HashMap<String, u64>, String> {
    let list = v.get("accounts").and_then(Value::as_array).ok_or("no accounts array")?;
    let mut out = HashMap::with_capacity(list.len());
    for a in list {
        let Some(addr) = a.get("address").and_then(Value::as_str).and_then(normalize) else { continue };
        let lt = match a.get("last_transaction_lt") {
            Some(Value::Number(n)) => n.as_u64().ok_or("negative last_transaction_lt")?,
            Some(Value::String(s)) => s.parse().map_err(|_| format!("bad last_transaction_lt {s:?}"))?,
            None | Some(Value::Null) if a.get("status").and_then(Value::as_str) == Some("nonexist") => 0,
            other => return Err(format!("{addr}: no last_transaction_lt ({other:?})")),
        };
        out.insert(addr, lt);
    }
    Ok(out)
}

fn id_string(v: &Value) -> String {
    match v {
        Value::String(s) => s.clone(),
        other => other.to_string(),
    }
}

/// `{events: [...], next_from}`. A page without an `events` array is an error, never "no events".
pub fn parse_events_page(v: &Value) -> Result<EventsPage, String> {
    let events = v.get("events").and_then(Value::as_array).ok_or("no events array")?.clone();
    Ok(EventsPage { events, next_from: v.get("next_from").and_then(Value::as_u64).unwrap_or(0) })
}

/// The `get_wallet_address` get-method answer → the jetton wallet, raw.
pub fn parse_wallet_address(v: &Value) -> Option<String> {
    if v.get("success").and_then(Value::as_bool) != Some(true) || v.get("exit_code").and_then(Value::as_i64).unwrap_or(0) != 0 {
        return None;
    }
    v.pointer("/decoded/jetton_wallet_address").and_then(Value::as_str).and_then(normalize)
}

// ── events parsing ─────────────────────────────────────────────────────────────────────

fn addr_of(v: &Value) -> Option<String> {
    v.get("address").and_then(Value::as_str).and_then(normalize)
}

/// What the walk needs of an event before parsing it.
#[derive(Debug, Clone, Copy, PartialEq)]
pub struct EventMeta {
    pub lt: u64,
    pub in_progress: bool,
    /// 0 when absent.
    pub timestamp_ms: i64,
}

pub fn event_meta(ev: &Value) -> Option<EventMeta> {
    ev.get("event_id").and_then(Value::as_str)?;
    Some(EventMeta {
        lt: ev.get("lt").and_then(Value::as_u64)?,
        in_progress: ev.get("in_progress").and_then(Value::as_bool).unwrap_or(false),
        timestamp_ms: ev.get("timestamp").and_then(Value::as_i64).unwrap_or(0).saturating_mul(1000),
    })
}

/// A deposit found in an event. For USDT, `jetton_wallet` is the recipient's jetton wallet the
/// event names; the caller must check it is the owner's canonical USDT wallet before emitting.
#[derive(Debug, Clone, PartialEq)]
pub struct Candidate {
    pub deposit: Deposit,
    pub jetton_wallet: Option<String>,
}

fn amount_of(v: Option<&Value>) -> Option<String> {
    match v {
        Some(Value::Number(n)) => n.as_u64().map(|x| x.to_string()),
        Some(Value::String(s)) if !s.is_empty() && s.len() <= MAX_AMOUNT_DIGITS && s.bytes().all(|b| b.is_ascii_digit()) => {
            s.parse::<u64>().ok().map(|x| x.to_string())
        }
        _ => None,
    }
}

/// Parse one tonapi account event into deposit candidates for watched recipients. Events still
/// `in_progress` yield nothing (the walk holds its cursor below them). txid = event_id,
/// log_index = action index within the event, block = event lt. Jettons other than the USDT
/// master are ignored. `Err` = a transfer to a watched owner that cannot be read completely (an
/// amount or a recipient jetton wallet missing): retried, never treated as "no deposit".
pub fn parse_event(ev: &Value, watched: &dyn Fn(&str) -> bool) -> Result<Vec<Candidate>, String> {
    let mut out = Vec::new();
    if ev.get("in_progress").and_then(Value::as_bool).unwrap_or(false) {
        return Ok(out);
    }
    let event_id = ev.get("event_id").and_then(Value::as_str).ok_or("event without event_id")?;
    let lt = ev.get("lt").and_then(Value::as_u64).ok_or("event without lt")?;
    let ts_ms = ev.get("timestamp").and_then(Value::as_i64).unwrap_or(0) * 1000;
    let actions = ev.get("actions").and_then(Value::as_array).cloned().unwrap_or_default();
    for (i, a) in actions.iter().enumerate() {
        if a.get("status").and_then(Value::as_str) != Some("ok") {
            continue;
        }
        let (asset, contract, decimals, body) = match a.get("type").and_then(Value::as_str) {
            Some("TonTransfer") => ("TON", String::new(), 9, &a["TonTransfer"]),
            Some("JettonTransfer") => {
                let body = &a["JettonTransfer"];
                let Some(master) = addr_of(&body["jetton"]) else { continue };
                if master != USDT_MASTER_RAW {
                    continue; // any other jetton (incl. fake "USDT") is ignored
                }
                ("USDT", master, 6, body)
            }
            _ => continue,
        };
        let Some(to) = addr_of(&body["recipient"]) else { continue };
        if !watched(&to) {
            continue;
        }
        let amount = amount_of(body.get("amount")).ok_or_else(|| format!("{event_id} action {i}: unparseable amount {:?}", body.get("amount")))?;
        if amount == "0" {
            continue;
        }
        let jetton_wallet = if asset == "USDT" {
            let w = body.get("recipients_wallet").and_then(Value::as_str).and_then(normalize);
            Some(w.ok_or_else(|| format!("{event_id} action {i}: USDT transfer without a recipient jetton wallet"))?)
        } else {
            None
        };
        out.push(Candidate {
            deposit: Deposit {
                asset: asset.into(),
                contract,
                txid: event_id.to_string(),
                log_index: i as i64,
                block: lt,
                to,
                from: addr_of(&body["sender"]).unwrap_or_default(),
                amount_raw: amount,
                decimals,
                confirmations: CONFIRMATIONS,
                block_ts_ms: ts_ms,
            },
            jetton_wallet,
        });
    }
    Ok(out)
}

#[cfg(test)]
mod tests {
    use super::*;
    use std::collections::HashSet;

    const WATCHED_RAW: &str = "0:1111111111111111111111111111111111111111111111111111111111111111";

    fn watched(set: &HashSet<String>) -> impl Fn(&str) -> bool + '_ {
        move |a| set.contains(a)
    }

    #[test]
    fn normalizes_usdt_master_and_roundtrips() {
        assert_eq!(normalize(USDT_MASTER_FRIENDLY).unwrap(), USDT_MASTER_RAW);
        assert_eq!(normalize(USDT_MASTER_RAW).unwrap(), USDT_MASTER_RAW);
        assert_eq!(normalize(&USDT_MASTER_RAW.to_uppercase()).unwrap(), USDT_MASTER_RAW);
        // non-bounceable UQ… form of the same account normalizes to the same raw
        let uq = to_friendly(USDT_MASTER_RAW, false).unwrap();
        assert!(uq.starts_with("UQ"), "{uq}");
        assert_eq!(normalize(&uq).unwrap(), USDT_MASTER_RAW);
        assert_eq!(to_friendly(USDT_MASTER_RAW, true).unwrap(), USDT_MASTER_FRIENDLY);
        // base64 (non-url) alphabet accepted too
        assert_eq!(normalize(&USDT_MASTER_FRIENDLY.replace('_', "/").replace('-', "+")).unwrap(), USDT_MASTER_RAW);
        // corrupted crc / garbage rejected
        let mut bad = USDT_MASTER_FRIENDLY.to_string();
        bad.replace_range(5..6, "A");
        assert!(normalize(&bad).is_none());
        assert!(normalize("0:abc").is_none());
        assert!(normalize("hello").is_none());
        assert!(normalize("").is_none());
    }

    #[test]
    fn parses_events_fixture() {
        let v: Value = serde_json::from_str(include_str!("../tests/fixtures/tonapi_events.json")).unwrap();
        let page = parse_events_page(&v).unwrap();
        assert_eq!(page.next_from, 47000000000000);
        let events = &page.events;
        let set: HashSet<String> = [WATCHED_RAW.to_string()].into();
        let w = watched(&set);

        // ev0: TON in + USDT in + fake jetton + failed TON + TON out
        let d = parse_event(&events[0], &w).unwrap();
        assert_eq!(d.len(), 2);
        assert_eq!(d[0].deposit.asset, "TON");
        assert_eq!(d[0].deposit.amount_raw, "1500000000");
        assert_eq!(d[0].deposit.log_index, 0);
        assert_eq!(d[0].deposit.block, 47000000000001);
        assert_eq!(d[0].deposit.block_ts_ms, 1700000000000);
        assert_eq!(d[0].deposit.txid, "evt0hash");
        assert_eq!(d[0].deposit.from, "0:2222222222222222222222222222222222222222222222222222222222222222");
        assert_eq!(d[0].jetton_wallet, None);
        assert_eq!(d[1].deposit.asset, "USDT");
        assert_eq!(d[1].deposit.contract, USDT_MASTER_RAW);
        assert_eq!(d[1].deposit.amount_raw, "25000000");
        assert_eq!(d[1].deposit.decimals, 6);
        assert_eq!(d[1].deposit.log_index, 1);
        assert_eq!(d[1].deposit.confirmations, 1);
        assert_eq!(d[1].jetton_wallet.as_deref(), Some("0:bbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbb"));

        // ev1: in_progress → nothing
        assert!(parse_event(&events[1], &w).unwrap().is_empty());
        // ev2: recipient given in friendly form → still matched
        let d = parse_event(&events[2], &w).unwrap();
        assert_eq!(d.len(), 1);
        assert_eq!(d[0].deposit.to, WATCHED_RAW);
        // ev3: a USDT-master transfer through another jetton wallet: parsed, verification rejects it
        let d = parse_event(&events[3], &w).unwrap();
        assert_eq!(d[0].jetton_wallet.as_deref(), Some("0:dddddddddddddddddddddddddddddddddddddddddddddddddddddddddddddddd"));
        // metadata
        assert_eq!(event_meta(&events[1]), Some(EventMeta { lt: 47000000000002, in_progress: true, timestamp_ms: 1700000100000 }));
        assert_eq!(event_meta(&json!({"event_id": "x"})), None);
    }

    #[test]
    fn incomplete_transfers_to_watched_owners_are_errors() {
        let set: HashSet<String> = [WATCHED_RAW.to_string()].into();
        let w = watched(&set);
        let usdt = |amount: Value, wallet: Option<&str>| {
            let mut body = json!({
                "sender": {"address": "0:2222222222222222222222222222222222222222222222222222222222222222"},
                "recipient": {"address": WATCHED_RAW},
                "amount": amount,
                "jetton": {"address": USDT_MASTER_RAW}
            });
            if let Some(wallet) = wallet {
                body["recipients_wallet"] = json!(wallet);
            }
            json!({"event_id": "e", "lt": 5, "timestamp": 1, "actions": [{"type": "JettonTransfer", "status": "ok", "JettonTransfer": body}]})
        };
        let good = "0:bbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbb";
        assert_eq!(parse_event(&usdt(json!("1000000"), Some(good)), &w).unwrap().len(), 1);
        assert!(parse_event(&usdt(json!("1000000"), None), &w).is_err());
        assert!(parse_event(&usdt(json!("1000000"), Some("0:bbbb")), &w).is_err());
        for bad in [json!("1e6"), json!("-5"), json!("1.5"), json!("9".repeat(21)), json!("18446744073709551616"), json!(null)] {
            assert!(parse_event(&usdt(bad.clone(), Some(good)), &w).is_err(), "{bad}");
        }
        // the same transfer to someone else is simply not ours
        assert!(parse_event(&usdt(json!("1e6"), None), &|_| false).unwrap().is_empty());
    }

    #[test]
    fn bulk_raw_accounts_answer() {
        // real tonapi answer (2026-09-29, code/data trimmed): the USDT master and an unused address
        let v: Value = serde_json::from_str(include_str!("../tests/fixtures/tonapi_raw_accounts.json")).unwrap();
        let m = parse_raw_accounts(&v).unwrap();
        assert_eq!(m.get(USDT_MASTER_RAW), Some(&106674193000009));
        assert_eq!(m.get("0:7b95d8830c0224cbba6f63fb5eb14800eab92871aad577d3dc9383a26d907d5c"), Some(&0));
        assert_eq!(m.len(), 2);
        // a string lt, a nonexist without lt; an active account without lt is an error, not "0"
        let v = json!({"accounts": [
            {"address": WATCHED_RAW, "status": "uninit", "last_transaction_lt": "42"},
            {"address": USDT_MASTER_FRIENDLY, "status": "nonexist"}
        ]});
        let m = parse_raw_accounts(&v).unwrap();
        assert_eq!((m[WATCHED_RAW], m[USDT_MASTER_RAW]), (42, 0));
        assert!(parse_raw_accounts(&json!({"accounts": [{"address": WATCHED_RAW, "status": "active"}]})).is_err());
        assert!(parse_raw_accounts(&json!({"error": "x"})).is_err());
    }

    #[test]
    fn webhook_list_and_subscriptions_answers() {
        // shapes from rt.tonapi.io/swagger/doc.json (2026-09-29)
        let v = json!({"webhooks": [
            {"id": 5, "endpoint": "https://a/ton/tonapi/other", "status": "online", "subscribed_accounts": 3},
            {"id": 6, "endpoint": "https://a/ton/tonapi/s3cret", "status": "offline", "subscribed_accounts": 120000,
             "status_failed_attempts": 7, "token": "t"}
        ]});
        let w = parse_webhooks(&v, "https://a/ton/tonapi/s3cret").unwrap();
        assert_eq!(w, Webhook { id: "6".into(), status: "offline".into(), subscribed_accounts: Some(120000) });
        assert!(parse_webhooks(&v, "https://b").is_none());
        let s = json!({"account_tx_subscriptions": [
            {"account_id": WATCHED_RAW, "last_delivered_lt": 1},
            {"account_id": USDT_MASTER_FRIENDLY, "last_delivered_lt": 2, "failed_attempts": 4},
            {"account_id": "junk"}
        ]});
        assert_eq!(parse_subscriptions(&s).unwrap(), vec![WATCHED_RAW.to_string(), USDT_MASTER_RAW.to_string()]);
        assert!(parse_subscriptions(&json!({})).is_err());
    }

    #[test]
    fn get_wallet_address_answer() {
        // real tonapi answer (2026-09-22) for owner tether-treasury.ton
        let v: Value = serde_json::from_str(include_str!("../tests/fixtures/tonapi_get_wallet_address.json")).unwrap();
        assert_eq!(parse_wallet_address(&v).as_deref(), Some("0:2626cf30b702bdded845efc883efa45029ff59defdacc4ce7b8b0a5966d75002"));
        let mut failed = v.clone();
        failed["exit_code"] = json!(9);
        assert_eq!(parse_wallet_address(&failed), None);
        assert_eq!(parse_wallet_address(&json!({"success": false})), None);
        assert_eq!(parse_wallet_address(&json!({"success": true, "decoded": {}})), None);
    }
}
