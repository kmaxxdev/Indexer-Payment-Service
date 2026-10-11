//! The indexer's own state in Dragonfly + the output stream. Postgres stays read-only.
//!
//! Keys (`<net>` = "ton"):
//!   `<net>:seen:<txid>:<log_index>`  emitted marker, 7 d TTL, written AFTER the XADD
//!   <HUB_DEPOSITS_STREAM>             optional copy of every tenant entry (MAXLEN ~), same MULTI/EXEC
//!   `<net>:recent`                    ZSET addr → ms it was issued / shown / credited (the hot window)
//!   `<net>:provider:subscribed`       SET of addresses tonapi confirmed (subscribe answered 2xx)
//!   `<net>:provider:webhook_id`       the webhook the SET belongs to (another id ⇒ the SET is void)
//!   `<net>:provider:last_subscribe_at` ms of the last subscription flush (the 5-minute gate)
//!   `<net>:last_event_at`             ms of the last emitted deposit
//!   `<net>:bf:cursor:<addr>`          every event with lt ≤ this is processed (last completed walk)
//!   `<net>:bf:walk:<addr>`            HASH {top, before, hold} of the walk under way (see detect.rs)
//!   `<net>:bf:seen:<addr>`            what the pre-check saw before the last complete backfill walk
//!                                     (owner lt, jetton wallet lt, first walked, verified; 30 d) —
//!                                     see `registry::Seen`
//!   `<net>:bf:sweep`                  last watched address the round-robin sweep visited
//!   `<net>:bf:fail:<event_id>`        handling failures of one event, 7 d TTL
//!   `<net>:bf:skipped`                ZSET event_id → ms: events given up on (operator review)
//!   `<net>:bf:skipped:why`            HASH event_id → "<addr> <reason>"
//!   `<net>:jw:<owner>`                the owner's canonical USDT jetton wallet (30 d)
//!
//! The pre-2026-09-22 cursor `<net>:lt:<addr>` is no longer read: the first walk of every address
//! goes back through its whole history once (deposit keys are unchanged, payments dedupes).

use redis::aio::ConnectionManager;
use redis::AsyncCommands;

use crate::detect::Walk;
use crate::registry::Seen;

pub const SEEN_TTL_SECS: u64 = 604_800;
/// Members per SADD / ZADD / SMISMEMBER command.
const CHUNK: usize = 1000;
const JETTON_WALLET_TTL_SECS: u64 = 30 * 24 * 3600;
/// An expired record only costs two walks of that account.
const SEEN_RECORD_TTL_SECS: u64 = 30 * 24 * 3600;

/// One detected deposit, already normalized. Field order = stream field order.
#[derive(Clone, Debug, PartialEq)]
pub struct Deposit {
    pub asset: String,
    pub contract: String,
    pub txid: String,
    pub log_index: i64,
    pub block: u64,
    pub to: String,
    pub from: String,
    pub amount_raw: String,
    pub decimals: u32,
    pub confirmations: u32,
    pub block_ts_ms: i64,
}

pub fn now_ms() -> i64 {
    std::time::SystemTime::now()
        .duration_since(std::time::UNIX_EPOCH)
        .map(|d| d.as_millis() as i64)
        .unwrap_or(0)
}

fn seen_key(net: &str, txid: &str, log_index: i64) -> String {
    format!("{net}:seen:{txid}:{log_index}")
}

/// Was this deposit already emitted (within the marker TTL)?
pub async fn is_seen(redis: &ConnectionManager, net: &str, txid: &str, log_index: i64) -> anyhow::Result<bool> {
    let mut con = redis.clone();
    Ok(con.exists(seen_key(net, txid, log_index)).await?)
}

/// `SET <net>:seen:<txid>:<log_index> 1 EX 604800` — only after a successful XADD.
pub async fn mark_seen(redis: &ConnectionManager, net: &str, txid: &str, log_index: i64) -> anyhow::Result<()> {
    let mut con = redis.clone();
    let _: () = con.set_ex(seen_key(net, txid, log_index), 1, SEEN_TTL_SECS).await?;
    Ok(())
}

/// `HUB_DEPOSITS_STREAM` (+ `HUB_DEPOSITS_MAXLEN`): every deposit written to a tenant stream is
/// also XADDed, with the same fields, to `<stream> MAXLEN ~ <maxlen> *` in the same MULTI/EXEC.
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct HubCfg {
    pub stream: String,
    pub maxlen: u64,
}

pub const DEFAULT_HUB_MAXLEN: u64 = 1_000_000;

/// `HUB_DEPOSITS_STREAM` unset or empty → None (off). `HUB_DEPOSITS_MAXLEN` defaults to 1 000 000;
/// a value that is not a positive integer fails the config.
pub fn parse_hub(get: &dyn Fn(&str) -> Option<String>) -> anyhow::Result<Option<HubCfg>> {
    let val = |k: &str| get(k).map(|v| v.trim().to_string()).filter(|v| !v.is_empty());
    let Some(stream) = val("HUB_DEPOSITS_STREAM") else { return Ok(None) };
    let maxlen = match val("HUB_DEPOSITS_MAXLEN") {
        None => DEFAULT_HUB_MAXLEN,
        Some(v) => v
            .parse::<u64>()
            .ok()
            .filter(|n| *n > 0)
            .ok_or_else(|| anyhow::anyhow!("HUB_DEPOSITS_MAXLEN=`{v}` must be a positive integer"))?,
    };
    Ok(Some(HubCfg { stream, maxlen }))
}

/// The flat stream field set shared with tron-indexer, in order.
pub fn fields(tenant: &str, net: &str, d: &Deposit) -> Vec<(&'static str, String)> {
    vec![
        ("tenant", tenant.to_string()),
        ("network", net.to_string()),
        ("asset", d.asset.clone()),
        ("contract", d.contract.clone()),
        ("txid", d.txid.clone()),
        ("log_index", d.log_index.to_string()),
        ("block", d.block.to_string()),
        ("to", d.to.clone()),
        ("from", d.from.clone()),
        ("amount_raw", d.amount_raw.clone()),
        ("decimals", d.decimals.to_string()),
        ("confirmations", d.confirmations.to_string()),
        ("block_ts_ms", d.block_ts_ms.to_string()),
    ]
}

/// `XADD <stream> [MAXLEN ~ n] * k v …`
pub fn xadd(stream: &str, maxlen: Option<u64>, fields: &[(&'static str, String)]) -> redis::Cmd {
    let mut cmd = redis::cmd("XADD");
    cmd.arg(stream);
    if let Some(n) = maxlen {
        cmd.arg("MAXLEN").arg("~").arg(n);
    }
    cmd.arg("*");
    for (k, v) in fields {
        cmd.arg(*k).arg(v);
    }
    cmd
}

/// MULTI, the tenant XADD, the capped hub XADD, EXEC.
pub fn hub_pipeline(stream: &str, hub: &HubCfg, fields: &[(&'static str, String)]) -> redis::Pipeline {
    let mut p = redis::pipe();
    p.atomic().add_command(xadd(stream, None, fields)).add_command(xadd(&hub.stream, Some(hub.maxlen), fields));
    p
}

/// XADD the deposit to `stream` with the flat field set shared with tron-indexer; returns the
/// tenant stream's entry id. With `hub` (`HUB_DEPOSITS_STREAM`) the same entry also goes to the hub
/// stream, capped, in one MULTI/EXEC per tenant (a deposit owned by two tenants is copied twice,
/// once per tenant entry); any failure fails the emit like the tenant write alone, so the deposit
/// stays unmarked and is emitted again (the panel dedupes the hub copy).
pub async fn emit(redis: &ConnectionManager, stream: &str, tenant: &str, net: &str, d: &Deposit, hub: Option<&HubCfg>) -> anyhow::Result<String> {
    let mut con = redis.clone();
    let fields = fields(tenant, net, d);
    let id: String = match hub {
        None => xadd(stream, None, &fields).query_async(&mut con).await?,
        Some(h) => {
            let (id, _hub_id): (String, String) = hub_pipeline(stream, h, &fields).query_async(&mut con).await?;
            id
        }
    };
    Ok(id)
}

pub async fn touch_recent(redis: &ConnectionManager, net: &str, addr: &str) -> anyhow::Result<()> {
    touch_recent_many(redis, net, &[addr.to_string()]).await
}

/// ZADD the addresses to the hot window with the current time.
pub async fn touch_recent_many(redis: &ConnectionManager, net: &str, addrs: &[String]) -> anyhow::Result<()> {
    let mut con = redis.clone();
    let now = now_ms();
    for chunk in addrs.chunks(CHUNK) {
        let mut cmd = redis::cmd("ZADD");
        cmd.arg(format!("{net}:recent"));
        for a in chunk {
            cmd.arg(now).arg(a);
        }
        let _: () = cmd.query_async(&mut con).await?;
    }
    Ok(())
}

/// Drop entries older than `floor_ms` and return up to `max` of the rest, newest first, with
/// their last touch.
pub async fn recent_addresses(redis: &ConnectionManager, net: &str, floor_ms: i64, max: usize) -> anyhow::Result<Vec<(String, i64)>> {
    if max == 0 {
        return Ok(Vec::new());
    }
    let mut con = redis.clone();
    let key = format!("{net}:recent");
    let _: () = con.zrembyscore(&key, "-inf", format!("({floor_ms}")).await?;
    let v: Vec<(String, f64)> = redis::cmd("ZREVRANGEBYSCORE")
        .arg(&key)
        .arg("+inf")
        .arg(floor_ms)
        .arg("WITHSCORES")
        .arg("LIMIT")
        .arg(0)
        .arg(max)
        .query_async(&mut con)
        .await?;
    Ok(v.into_iter().map(|(a, ms)| (a, ms as i64)).collect())
}

pub async fn set_last_event_at(redis: &ConnectionManager, net: &str, ms: i64) -> anyhow::Result<()> {
    let mut con = redis.clone();
    let _: () = con.set(format!("{net}:last_event_at"), ms).await?;
    Ok(())
}

pub async fn get_last_event_at(redis: &ConnectionManager, net: &str) -> Option<i64> {
    let mut con = redis.clone();
    con.get::<_, Option<i64>>(format!("{net}:last_event_at")).await.ok().flatten()
}

pub async fn add_subscribed(redis: &ConnectionManager, net: &str, addrs: &[String]) -> anyhow::Result<()> {
    let mut con = redis.clone();
    for chunk in addrs.chunks(CHUNK) {
        let _: () = con.sadd(format!("{net}:provider:subscribed"), chunk).await?;
    }
    Ok(())
}

/// Which of `addrs` are in the confirmed-subscribed SET (same order).
pub async fn subscribed_mask(redis: &ConnectionManager, net: &str, addrs: &[String]) -> anyhow::Result<Vec<bool>> {
    let mut con = redis.clone();
    let mut out = Vec::with_capacity(addrs.len());
    for chunk in addrs.chunks(CHUNK) {
        let v: Vec<bool> = redis::cmd("SMISMEMBER").arg(format!("{net}:provider:subscribed")).arg(chunk).query_async(&mut con).await?;
        anyhow::ensure!(v.len() == chunk.len(), "SMISMEMBER answered {} of {}", v.len(), chunk.len());
        out.extend(v);
    }
    Ok(out)
}

pub async fn subscribed_count(redis: &ConnectionManager, net: &str) -> anyhow::Result<u64> {
    let mut con = redis.clone();
    Ok(con.scard(format!("{net}:provider:subscribed")).await?)
}

/// A rebuild of the SET from tonapi's own list is written aside (`…:rebuild`) page by page and
/// then renamed over the SET, so a failed rebuild leaves the old SET in place.
pub async fn rebuild_start(redis: &ConnectionManager, net: &str) -> anyhow::Result<()> {
    let mut con = redis.clone();
    let _: () = con.del(format!("{net}:provider:subscribed:rebuild")).await?;
    Ok(())
}

pub async fn rebuild_add(redis: &ConnectionManager, net: &str, addrs: &[String]) -> anyhow::Result<()> {
    let mut con = redis.clone();
    for chunk in addrs.chunks(CHUNK) {
        let _: () = con.sadd(format!("{net}:provider:subscribed:rebuild"), chunk).await?;
    }
    Ok(())
}

pub async fn rebuild_commit(redis: &ConnectionManager, net: &str, any: bool) -> anyhow::Result<()> {
    let mut con = redis.clone();
    let key = format!("{net}:provider:subscribed");
    if any {
        let _: () = con.rename(format!("{key}:rebuild"), &key).await?;
    } else {
        let _: () = con.del(&key).await?;
    }
    Ok(())
}

pub async fn clear_subscribed(redis: &ConnectionManager, net: &str) -> anyhow::Result<()> {
    let mut con = redis.clone();
    let _: () = con.del(format!("{net}:provider:subscribed")).await?;
    Ok(())
}

pub async fn get_webhook_id(redis: &ConnectionManager, net: &str) -> anyhow::Result<Option<String>> {
    let mut con = redis.clone();
    Ok(con.get(format!("{net}:provider:webhook_id")).await?)
}

pub async fn set_webhook_id(redis: &ConnectionManager, net: &str, id: &str) -> anyhow::Result<()> {
    let mut con = redis.clone();
    let _: () = con.set(format!("{net}:provider:webhook_id"), id).await?;
    Ok(())
}

pub async fn get_last_subscribe_at(redis: &ConnectionManager, net: &str) -> anyhow::Result<Option<i64>> {
    let mut con = redis.clone();
    Ok(con.get(format!("{net}:provider:last_subscribe_at")).await?)
}

pub async fn set_last_subscribe_at(redis: &ConnectionManager, net: &str, ms: i64) -> anyhow::Result<()> {
    let mut con = redis.clone();
    let _: () = con.set(format!("{net}:provider:last_subscribe_at"), ms).await?;
    Ok(())
}

/// What the backfill pre-check needs to know about one address from Dragonfly.
#[derive(Clone, Debug, Default, PartialEq)]
pub struct Marks {
    /// Every event with lt ≤ this is processed.
    pub cursor: Option<u64>,
    /// A walk stopped half-way.
    pub unfinished: bool,
    /// The stamp of the last complete backfill walk.
    pub seen: Option<Seen>,
    /// The cached canonical USDT jetton wallet (raw), when resolved.
    pub jw: Option<String>,
}

/// Per address: cursor, walk under way, seen record, cached jetton wallet — one pipelined round
/// trip for a chunk.
pub async fn walk_marks(redis: &ConnectionManager, net: &str, addrs: &[String]) -> anyhow::Result<Vec<Marks>> {
    if addrs.is_empty() {
        return Ok(Vec::new());
    }
    let mut con = redis.clone();
    let mut pipe = redis::pipe();
    for a in addrs {
        pipe.get(format!("{net}:bf:cursor:{a}"))
            .exists(format!("{net}:bf:walk:{a}"))
            .get(format!("{net}:bf:seen:{a}"))
            .get(format!("{net}:jw:{a}"));
    }
    let flat: Vec<redis::Value> = pipe.query_async(&mut con).await?;
    anyhow::ensure!(flat.len() == addrs.len() * 4, "pipeline answered {} of {}", flat.len(), addrs.len() * 4);
    flat.chunks(4)
        .map(|p| {
            let cursor: Option<u64> = redis::from_redis_value(&p[0])?;
            let unfinished: bool = redis::from_redis_value(&p[1])?;
            let seen: Option<String> = redis::from_redis_value(&p[2])?;
            let jw: Option<String> = redis::from_redis_value(&p[3])?;
            Ok(Marks { cursor, unfinished, seen: seen.as_deref().and_then(Seen::decode), jw: jw.as_deref().and_then(crate::tonapi::normalize) })
        })
        .collect()
}

pub async fn set_seen(redis: &ConnectionManager, net: &str, addr: &str, seen: &Seen) -> anyhow::Result<()> {
    let mut con = redis.clone();
    let _: () = con.set_ex(format!("{net}:bf:seen:{addr}"), seen.encode(), SEEN_RECORD_TTL_SECS).await?;
    Ok(())
}

pub async fn get_cursor(redis: &ConnectionManager, net: &str, addr: &str) -> anyhow::Result<Option<u64>> {
    let mut con = redis.clone();
    Ok(con.get(format!("{net}:bf:cursor:{addr}")).await?)
}

/// No TTL: an expired cursor would send the next walk back to the start of the account's history.
pub async fn set_cursor(redis: &ConnectionManager, net: &str, addr: &str, lt: u64) -> anyhow::Result<()> {
    let mut con = redis.clone();
    let _: () = con.set(format!("{net}:bf:cursor:{addr}"), lt).await?;
    Ok(())
}

pub async fn get_walk(redis: &ConnectionManager, net: &str, addr: &str) -> anyhow::Result<Option<Walk>> {
    let mut con = redis.clone();
    let (top, before, hold): (Option<u64>, Option<u64>, Option<u64>) =
        redis::cmd("HMGET").arg(format!("{net}:bf:walk:{addr}")).arg("top").arg("before").arg("hold").query_async(&mut con).await?;
    Ok(match (top, before) {
        (Some(top), Some(before)) => Some(Walk { top, before, hold }),
        _ => None,
    })
}

pub async fn set_walk(redis: &ConnectionManager, net: &str, addr: &str, w: &Walk) -> anyhow::Result<()> {
    let mut con = redis.clone();
    let key = format!("{net}:bf:walk:{addr}");
    let mut pipe = redis::pipe();
    pipe.atomic().del(&key).hset(&key, "top", w.top).hset(&key, "before", w.before);
    if let Some(h) = w.hold {
        pipe.hset(&key, "hold", h);
    }
    let _: () = pipe.query_async(&mut con).await?;
    Ok(())
}

pub async fn clear_walk(redis: &ConnectionManager, net: &str, addr: &str) -> anyhow::Result<()> {
    let mut con = redis.clone();
    let _: () = con.del(format!("{net}:bf:walk:{addr}")).await?;
    Ok(())
}

pub async fn get_sweep_pos(redis: &ConnectionManager, net: &str) -> anyhow::Result<Option<String>> {
    let mut con = redis.clone();
    Ok(con.get(format!("{net}:bf:sweep")).await?)
}

pub async fn set_sweep_pos(redis: &ConnectionManager, net: &str, addr: &str) -> anyhow::Result<()> {
    let mut con = redis.clone();
    let _: () = con.set(format!("{net}:bf:sweep"), addr).await?;
    Ok(())
}

/// One more handling failure of `event_id`; returns the count so far (kept 7 d).
pub async fn bump_failure(redis: &ConnectionManager, net: &str, event_id: &str) -> anyhow::Result<u32> {
    let mut con = redis.clone();
    let key = format!("{net}:bf:fail:{event_id}");
    let n: u32 = con.incr(&key, 1).await?;
    let _: () = con.expire(&key, SEEN_TTL_SECS as i64).await?;
    Ok(n)
}

pub async fn record_skipped(redis: &ConnectionManager, net: &str, addr: &str, event_id: &str, reason: &str) -> anyhow::Result<()> {
    let mut con = redis.clone();
    let _: () = con.zadd(format!("{net}:bf:skipped"), event_id, now_ms()).await?;
    let _: () = con.hset(format!("{net}:bf:skipped:why"), event_id, format!("{addr} {reason}")).await?;
    Ok(())
}

pub async fn skipped_count(redis: &ConnectionManager, net: &str) -> i64 {
    let mut con = redis.clone();
    con.zcard(format!("{net}:bf:skipped")).await.unwrap_or(0)
}

pub async fn get_usdt_wallet(redis: &ConnectionManager, net: &str, owner: &str) -> anyhow::Result<Option<String>> {
    let mut con = redis.clone();
    Ok(con.get(format!("{net}:jw:{owner}")).await?)
}

pub async fn set_usdt_wallet(redis: &ConnectionManager, net: &str, owner: &str, wallet: &str) -> anyhow::Result<()> {
    let mut con = redis.clone();
    let _: () = con.set_ex(format!("{net}:jw:{owner}"), wallet, JETTON_WALLET_TTL_SECS).await?;
    Ok(())
}

#[cfg(test)]
mod tests {
    use super::*;
    use std::collections::{BTreeMap, HashMap};

    fn args(cmd: &redis::Cmd) -> Vec<String> {
        cmd.args_iter()
            .map(|a| match a {
                redis::Arg::Simple(b) => String::from_utf8_lossy(b).into_owned(),
                redis::Arg::Cursor => "<cursor>".into(),
            })
            .collect()
    }

    fn deposit() -> Deposit {
        Deposit {
            asset: "USDT".into(),
            contract: "0:b113a994b5024a16719f69139328eb759596c38a25f59028b146fecdc3621dfe".into(),
            txid: "ab".repeat(32),
            log_index: 0,
            block: 55_000_000,
            to: format!("0:{}", "11".repeat(32)),
            from: format!("0:{}", "22".repeat(32)),
            amount_raw: "1000000".into(),
            decimals: 6,
            confirmations: 1,
            block_ts_ms: 1_760_000_000_000,
        }
    }

    #[test]
    fn hub_config() {
        let hub = |pairs: &[(&str, &str)]| {
            let m: HashMap<String, String> = pairs.iter().map(|(k, v)| (k.to_string(), v.to_string())).collect();
            parse_hub(&move |k| m.get(k).cloned())
        };
        assert_eq!(hub(&[]).unwrap(), None);
        assert_eq!(hub(&[("HUB_DEPOSITS_STREAM", ""), ("HUB_DEPOSITS_MAXLEN", "9")]).unwrap(), None);
        assert_eq!(hub(&[("HUB_DEPOSITS_STREAM", "hub:deposits")]).unwrap(), Some(HubCfg { stream: "hub:deposits".into(), maxlen: 1_000_000 }));
        assert_eq!(hub(&[("HUB_DEPOSITS_STREAM", "hub:deposits"), ("HUB_DEPOSITS_MAXLEN", "77")]).unwrap(), Some(HubCfg { stream: "hub:deposits".into(), maxlen: 77 }));
        for bad in ["0", "-1", "big"] {
            assert!(hub(&[("HUB_DEPOSITS_STREAM", "hub:deposits"), ("HUB_DEPOSITS_MAXLEN", bad)]).unwrap_err().to_string().contains("HUB_DEPOSITS_MAXLEN"));
        }
    }

    #[test]
    fn the_tenant_xadd_is_unchanged_and_the_hub_copy_is_capped() {
        let f = fields("zenith", "ton", &deposit());
        let a = args(&xadd("ton:deposits:zenith", None, &f));
        assert_eq!(&a[..5], ["XADD", "ton:deposits:zenith", "*", "tenant", "zenith"]);
        assert_eq!(a.len(), 3 + 26);
        let h = args(&xadd("hub:deposits", Some(1_000_000), &f));
        assert_eq!(&h[..6], ["XADD", "hub:deposits", "MAXLEN", "~", "1000000", "*"]);
        assert_eq!(h[6..], a[3..]);
        let hub = HubCfg { stream: "hub:deposits".into(), maxlen: 5 };
        let packed = String::from_utf8(hub_pipeline("ton:deposits:zenith", &hub, &f).get_packed_pipeline()).unwrap();
        let order: Vec<usize> = ["MULTI", "ton:deposits:zenith", "hub:deposits", "EXEC"].iter().map(|w| packed.find(w).unwrap()).collect();
        assert!(order.windows(2).all(|w| w[0] < w[1]), "{packed}");
    }

    /// Against a throwaway Dragonfly: `HUB_TEST_DRAGONFLY_URL=redis://127.0.0.1:<port> cargo test -- --ignored hub_copy`.
    /// A deposit owned by two tenants is copied once per tenant entry, as `App::emit` does.
    #[tokio::test]
    #[ignore = "needs a throwaway Dragonfly at HUB_TEST_DRAGONFLY_URL"]
    async fn hub_copy_is_written_with_every_tenant_entry_and_fails_with_it() {
        let url = std::env::var("HUB_TEST_DRAGONFLY_URL").expect("HUB_TEST_DRAGONFLY_URL");
        let redis = redis::Client::open(url).unwrap().get_connection_manager().await.expect("connect");
        let mut con = redis.clone();
        let run = format!("hubtest{}", std::process::id());
        let (sa, sb) = (format!("{run}:ton:deposits:a"), format!("{run}:ton:deposits:b"));
        let hub = HubCfg { stream: format!("{run}:hub:deposits"), maxlen: 1_000_000 };
        let entries = |key: String| {
            let mut con = redis.clone();
            async move {
                let v: redis::streams::StreamRangeReply = redis::cmd("XRANGE").arg(&key).arg("-").arg("+").query_async(&mut con).await.unwrap();
                v.ids.into_iter().map(|e| e.map.into_iter().map(|(k, v)| (k, redis::from_redis_value::<String>(&v).unwrap())).collect::<BTreeMap<_, _>>()).collect::<Vec<_>>()
            }
        };
        let d = deposit();
        // off: the old single XADD, no hub key
        emit(&redis, &sa, "a", "ton", &d, None).await.unwrap();
        let exists: bool = redis::cmd("EXISTS").arg(&hub.stream).query_async(&mut con).await.unwrap();
        assert!(!exists);
        // on, two owners: each tenant entry is copied (tenant a, then tenant b)
        let ids = crate::tenants::emit_to_owners(2, 0b11, |k| {
            let (s, t) = if k == 0 { (&sa, "a") } else { (&sb, "b") };
            let (redis, hub, d) = (redis.clone(), hub.clone(), d.clone());
            let s = s.clone();
            async move { emit(&redis, &s, t, "ton", &d, Some(&hub)).await }
        })
        .await
        .unwrap();
        assert_eq!(ids.len(), 2);
        let (ea, eb, eh) = (entries(sa.clone()).await, entries(sb.clone()).await, entries(hub.stream.clone()).await);
        assert_eq!((ea.len(), eb.len(), eh.len()), (2, 1, 2));
        assert_eq!((&eh[0], &eh[1]), (&ea[1], &eb[0]));
        assert_eq!((eh[0]["tenant"].as_str(), eh[1]["tenant"].as_str(), eh[1]["network"].as_str()), ("a", "b", "ton"));
        // a failing hub write fails the emit (the deposit stays unmarked and is published again)
        let broken = HubCfg { stream: format!("{run}:hub:broken"), maxlen: 10 };
        let _: () = redis::cmd("SET").arg(&broken.stream).arg("x").query_async(&mut con).await.unwrap();
        assert!(emit(&redis, &sa, "a", "ton", &d, Some(&broken)).await.is_err());
        let _: () = redis::cmd("DEL").arg(&sa).arg(&sb).arg(&hub.stream).arg(&broken.stream).query_async(&mut con).await.unwrap();
    }
}
