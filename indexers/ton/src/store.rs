//! The indexer's own state in Dragonfly + the output stream. Postgres stays read-only.
//!
//! Keys (`<net>` = "ton"):
//!   `<net>:seen:<txid>:<log_index>`  emitted marker, 7 d TTL, written AFTER the XADD
//!   `<net>:recent`                    ZSET addr → ms it was issued / shown / credited (the hot window)
//!   `<net>:provider:subscribed`       SET of addresses tonapi confirmed (subscribe answered 2xx)
//!   `<net>:provider:webhook_id`       the webhook the SET belongs to (another id ⇒ the SET is void)
//!   `<net>:provider:last_subscribe_at` ms of the last subscription flush (the 5-minute gate)
//!   `<net>:last_event_at`             ms of the last emitted deposit
//!   `<net>:bf:cursor:<addr>`          every event with lt ≤ this is processed (last completed walk)
//!   `<net>:bf:walk:<addr>`            HASH {top, before, hold} of the walk under way (see detect.rs)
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

pub const SEEN_TTL_SECS: u64 = 604_800;
/// Members per SADD / ZADD / SMISMEMBER command.
const CHUNK: usize = 1000;
const JETTON_WALLET_TTL_SECS: u64 = 30 * 24 * 3600;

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

/// XADD the deposit to `stream` with the flat field set shared with tron-indexer.
pub async fn emit(redis: &ConnectionManager, stream: &str, tenant: &str, net: &str, d: &Deposit) -> anyhow::Result<String> {
    let mut con = redis.clone();
    let mut cmd = redis::cmd("XADD");
    cmd.arg(stream).arg("*");
    for (k, v) in [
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
    ] {
        cmd.arg(k).arg(v);
    }
    let id: String = cmd.query_async(&mut con).await?;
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

/// Per address: (cursor, a walk stopped half-way) — one pipelined round trip for a chunk.
pub async fn walk_marks(redis: &ConnectionManager, net: &str, addrs: &[String]) -> anyhow::Result<Vec<(Option<u64>, bool)>> {
    if addrs.is_empty() {
        return Ok(Vec::new());
    }
    let mut con = redis.clone();
    let mut pipe = redis::pipe();
    for a in addrs {
        pipe.get(format!("{net}:bf:cursor:{a}")).exists(format!("{net}:bf:walk:{a}"));
    }
    let flat: Vec<redis::Value> = pipe.query_async(&mut con).await?;
    anyhow::ensure!(flat.len() == addrs.len() * 2, "pipeline answered {} of {}", flat.len(), addrs.len() * 2);
    flat.chunks(2)
        .map(|p| {
            let cursor: Option<u64> = redis::from_redis_value(&p[0])?;
            let walking: bool = redis::from_redis_value(&p[1])?;
            Ok((cursor, walking))
        })
        .collect()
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
