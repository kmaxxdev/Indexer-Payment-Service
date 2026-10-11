//! The indexer's own state in Dragonfly + every tenant's output stream. The tenants' Postgres
//! stays read-only.
//!
//! Everything keyed by address, signature or shard is GLOBAL (one walk, one cursor, one webhook
//! slot per address whatever the number of tenants watching it); only the streams and the
//! emitted markers are per tenant.
//!
//! Keys (`<net>` = "solana"):
//!   <tenant stream>                   XADD target of one tenant (`solana:deposits:<name>` by default)
//!   <HUB_DEPOSITS_STREAM>             optional copy of every tenant entry (MAXLEN ~), same MULTI/EXEC
//!   `<net>:seen:<txid>:<log_index>`  emitted marker of tenant id 0 (the pre-tenant key, kept so
//!                                     the single-tenant deployment re-emits nothing), 7 d TTL,
//!                                     written AFTER the XADD
//!   `<net>:seen:<tenant>:<txid>:<log_index>`  the same for every other tenant (by name)
//!   `<net>:recent`                    ZSET addr → last activity ms (scanned every backfill pass;
//!                                     entries older than INDEXER_BACKFILL_RECENT_HOURS are pruned)
//!   `<net>:provider:shard:<n>`        SET: addresses assigned to Helius webhook shard n (stable,
//!                                     never removed; see shards.rs)
//!   `<net>:provider:last_batch_at`    ms of the last webhook edit batch (the edit window survives restarts)
//!   `<net>:provider:subscribed`       pre-sharding SET, dropped once the shards are resolved
//!   `<net>:last_event_at`             ms of the last emitted deposit
//!   `<net>:bf:cursor:<target>`        newest signature of the last COMPLETED walk of <target>
//!   `<net>:bf:walk:<target>`          HASH {top, before} of the walk under way (see detect.rs)
//!   `<net>:bf:sweep`                  last watched address the round-robin sweep visited
//!   `<net>:bf:fail:<sig>`             decode failures of one signature, 7 d TTL
//!   `<net>:bf:skipped`                ZSET sig → ms: signatures given up on (operator review)
//!   `<net>:bf:skipped:why`            HASH sig → "<target> <reason>"

use redis::aio::ConnectionManager;
use redis::AsyncCommands;

use crate::config::HubCfg;
use crate::detect::Walk;

pub const SEEN_TTL_SECS: u64 = 604_800;
/// SADD / SMEMBERS chunk: one shard holds up to 100,000 addresses.
const CHUNK: usize = 10_000;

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

/// The emitted marker of one deposit for one tenant: `ns` = None for tenant id 0 (the pre-tenant
/// key), `Some(name)` for the others.
pub fn seen_key(net: &str, ns: Option<&str>, txid: &str, log_index: i64) -> String {
    match ns {
        None => format!("{net}:seen:{txid}:{log_index}"),
        Some(t) => format!("{net}:seen:{t}:{txid}:{log_index}"),
    }
}

/// Was this deposit already emitted to this tenant (within the marker TTL)?
pub async fn is_seen(redis: &ConnectionManager, net: &str, ns: Option<&str>, txid: &str, log_index: i64) -> anyhow::Result<bool> {
    let mut con = redis.clone();
    Ok(con.exists(seen_key(net, ns, txid, log_index)).await?)
}

/// `SET <marker> 1 EX 604800` — only after a successful XADD to the tenant's stream.
pub async fn mark_seen(redis: &ConnectionManager, net: &str, ns: Option<&str>, txid: &str, log_index: i64) -> anyhow::Result<()> {
    let mut con = redis.clone();
    let _: () = con.set_ex(seen_key(net, ns, txid, log_index), 1, SEEN_TTL_SECS).await?;
    Ok(())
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
/// stream, capped, in one MULTI/EXEC: any failure fails the emit like the tenant write alone, so the
/// deposit stays unmarked and is emitted again (the panel dedupes the hub copy).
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
    let mut con = redis.clone();
    let _: () = con.zadd(format!("{net}:recent"), addr, now_ms()).await?;
    Ok(())
}

/// Prune entries older than `window_ms` and return up to `max` newest candidates.
pub async fn recent_addresses(redis: &ConnectionManager, net: &str, window_ms: i64, max: usize) -> anyhow::Result<Vec<String>> {
    if max == 0 {
        return Ok(Vec::new());
    }
    let mut con = redis.clone();
    let key = format!("{net}:recent");
    let floor = now_ms() - window_ms;
    let _: () = con.zrembyscore(&key, "-inf", floor).await?;
    let v: Vec<String> = con.zrevrange(&key, 0, max as isize - 1).await?;
    Ok(v)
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

/// Members of webhook shard `n`, read with SSCAN in chunks (a shard holds up to 100k).
pub async fn shard_members(redis: &ConnectionManager, net: &str, n: usize) -> anyhow::Result<Vec<String>> {
    let mut con = redis.clone();
    let key = format!("{net}:provider:shard:{n}");
    let mut out = Vec::new();
    let mut cursor: u64 = 0;
    loop {
        let (next, page): (u64, Vec<String>) = redis::cmd("SSCAN").arg(&key).arg(cursor).arg("COUNT").arg(CHUNK).query_async(&mut con).await?;
        out.extend(page);
        if next == 0 {
            break;
        }
        cursor = next;
    }
    out.sort_unstable();
    out.dedup();
    Ok(out)
}

pub async fn shard_assign(redis: &ConnectionManager, net: &str, n: usize, addrs: &[String]) -> anyhow::Result<()> {
    let mut con = redis.clone();
    for chunk in addrs.chunks(CHUNK) {
        let _: () = con.sadd(format!("{net}:provider:shard:{n}"), chunk).await?;
    }
    Ok(())
}

pub async fn get_last_batch_at(redis: &ConnectionManager, net: &str) -> anyhow::Result<Option<i64>> {
    let mut con = redis.clone();
    Ok(con.get(format!("{net}:provider:last_batch_at")).await?)
}

pub async fn set_last_batch_at(redis: &ConnectionManager, net: &str, ms: i64) -> anyhow::Result<()> {
    let mut con = redis.clone();
    let _: () = con.set(format!("{net}:provider:last_batch_at"), ms).await?;
    Ok(())
}

/// The pre-sharding record of what the single webhook held; the shards replace it.
pub async fn drop_legacy_subscribed(redis: &ConnectionManager, net: &str) -> anyhow::Result<()> {
    let mut con = redis.clone();
    let _: () = con.del(format!("{net}:provider:subscribed")).await?;
    Ok(())
}

pub async fn get_cursor(redis: &ConnectionManager, net: &str, target: &str) -> anyhow::Result<Option<String>> {
    let mut con = redis.clone();
    Ok(con.get(format!("{net}:bf:cursor:{target}")).await?)
}

/// No TTL: an expired cursor would send the next walk back to the start of the account's history.
pub async fn set_cursor(redis: &ConnectionManager, net: &str, target: &str, sig: &str) -> anyhow::Result<()> {
    let mut con = redis.clone();
    let _: () = con.set(format!("{net}:bf:cursor:{target}"), sig).await?;
    Ok(())
}

pub async fn get_walk(redis: &ConnectionManager, net: &str, target: &str) -> anyhow::Result<Option<Walk>> {
    let mut con = redis.clone();
    let (top, before): (Option<String>, Option<String>) = redis::cmd("HMGET").arg(format!("{net}:bf:walk:{target}")).arg("top").arg("before").query_async(&mut con).await?;
    Ok(match (top, before) {
        (Some(top), Some(before)) => Some(Walk { top, before }),
        _ => None,
    })
}

pub async fn set_walk(redis: &ConnectionManager, net: &str, target: &str, w: &Walk) -> anyhow::Result<()> {
    let mut con = redis.clone();
    let _: () = con.hset_multiple(format!("{net}:bf:walk:{target}"), &[("top", w.top.as_str()), ("before", w.before.as_str())]).await?;
    Ok(())
}

pub async fn clear_walk(redis: &ConnectionManager, net: &str, target: &str) -> anyhow::Result<()> {
    let mut con = redis.clone();
    let _: () = con.del(format!("{net}:bf:walk:{target}")).await?;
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

/// One more decode failure of `sig`; returns the count so far (kept 7 d).
pub async fn bump_failure(redis: &ConnectionManager, net: &str, sig: &str) -> anyhow::Result<u32> {
    let mut con = redis.clone();
    let key = format!("{net}:bf:fail:{sig}");
    let n: u32 = con.incr(&key, 1).await?;
    let _: () = con.expire(&key, SEEN_TTL_SECS as i64).await?;
    Ok(n)
}

pub async fn record_skipped(redis: &ConnectionManager, net: &str, target: &str, sig: &str, reason: &str) -> anyhow::Result<()> {
    let mut con = redis.clone();
    let _: () = con.zadd(format!("{net}:bf:skipped"), sig, now_ms()).await?;
    let _: () = con.hset(format!("{net}:bf:skipped:why"), sig, format!("{target} {reason}")).await?;
    Ok(())
}

pub async fn skipped_count(redis: &ConnectionManager, net: &str) -> i64 {
    let mut con = redis.clone();
    con.zcard(format!("{net}:bf:skipped")).await.unwrap_or(0)
}

#[cfg(test)]
mod tests {
    use super::*;

    fn args(cmd: &redis::Cmd) -> Vec<String> {
        cmd.args_iter()
            .map(|a| match a {
                redis::Arg::Simple(b) => String::from_utf8_lossy(b).into_owned(),
                redis::Arg::Cursor => "<cursor>".into(),
            })
            .collect()
    }

    #[test]
    fn the_tenant_xadd_is_unchanged_and_the_hub_copy_is_capped() {
        let d = Deposit {
            asset: "USDC".into(),
            contract: "EPjFWdd5AufqSSqeM2qN1xzybapC8G4wEGGkZwyTDt1v".into(),
            txid: "sig".into(),
            log_index: 4000,
            block: 7,
            to: "to".into(),
            from: "from".into(),
            amount_raw: "1".into(),
            decimals: 6,
            confirmations: 32,
            block_ts_ms: 9,
        };
        let f = fields("zenith", "solana", &d);
        let tail = ["tenant", "zenith", "network", "solana", "asset", "USDC", "contract", "EPjFWdd5AufqSSqeM2qN1xzybapC8G4wEGGkZwyTDt1v", "txid", "sig", "log_index", "4000", "block", "7", "to", "to", "from", "from", "amount_raw", "1", "decimals", "6", "confirmations", "32", "block_ts_ms", "9"];
        let mut plain = vec!["XADD", "solana:deposits:zenith", "*"];
        plain.extend(tail);
        assert_eq!(args(&xadd("solana:deposits:zenith", None, &f)), plain);
        let mut capped = vec!["XADD", "hub:deposits", "MAXLEN", "~", "1000000", "*"];
        capped.extend(tail);
        assert_eq!(args(&xadd("hub:deposits", Some(1_000_000), &f)), capped);
        let hub = HubCfg { stream: "hub:deposits".into(), maxlen: 5 };
        let packed = String::from_utf8(hub_pipeline("solana:deposits:zenith", &hub, &f).get_packed_pipeline()).unwrap();
        let order: Vec<usize> = ["MULTI", "solana:deposits:zenith", "hub:deposits", "EXEC"].iter().map(|w| packed.find(w).unwrap()).collect();
        assert!(order.windows(2).all(|w| w[0] < w[1]), "{packed}");
    }

    /// Against a throwaway Dragonfly: `HUB_TEST_DRAGONFLY_URL=redis://127.0.0.1:<port> cargo test -- --ignored hub_copy`.
    #[tokio::test]
    #[ignore = "needs a throwaway Dragonfly at HUB_TEST_DRAGONFLY_URL"]
    async fn hub_copy_is_written_with_the_tenant_entry_and_fails_with_it() {
        let url = std::env::var("HUB_TEST_DRAGONFLY_URL").expect("HUB_TEST_DRAGONFLY_URL");
        let redis = redis::Client::open(url).unwrap().get_connection_manager().await.expect("connect");
        let mut con = redis.clone();
        let run = format!("hubtest{}", std::process::id());
        let tenant_stream = format!("{run}:solana:deposits:zenith");
        let d = Deposit {
            asset: "USDT".into(),
            contract: "Es9vMFrzaCERmJfrF4H2FYD4KCoNkY11McCe8BenwNYB".into(),
            txid: "5sig".into(),
            log_index: 4001,
            block: 300_000_000,
            to: "owner".into(),
            from: "payer".into(),
            amount_raw: "2500000".into(),
            decimals: 6,
            confirmations: 32,
            block_ts_ms: 1_760_000_000_000,
        };
        let entries = |key: String| {
            let mut con = redis.clone();
            async move {
                let v: redis::streams::StreamRangeReply = redis::cmd("XRANGE").arg(&key).arg("-").arg("+").query_async(&mut con).await.unwrap();
                v.ids.into_iter().map(|e| (e.id, e.map.into_iter().map(|(k, v)| (k, redis::from_redis_value::<String>(&v).unwrap())).collect::<std::collections::BTreeMap<_, _>>())).collect::<Vec<_>>()
            }
        };
        // off: exactly the old single XADD
        let id = emit(&redis, &tenant_stream, "zenith", "solana", &d, None).await.unwrap();
        let t = entries(tenant_stream.clone()).await;
        assert_eq!((t.len(), t[0].0.as_str()), (1, id.as_str()));
        // on: the same fields in both streams; the tenant entry's id is returned
        let hub = HubCfg { stream: format!("{run}:hub:deposits"), maxlen: 1_000_000 };
        let id = emit(&redis, &tenant_stream, "zenith", "solana", &d, Some(&hub)).await.unwrap();
        let t = entries(tenant_stream.clone()).await;
        let h = entries(hub.stream.clone()).await;
        assert_eq!((t.len(), h.len(), t[1].0.as_str()), (2, 1, id.as_str()));
        assert_eq!(t[1].1, h[0].1);
        assert_eq!((h[0].1["tenant"].as_str(), h[0].1["network"].as_str()), ("zenith", "solana"));
        // a failing hub write fails the emit (the deposit stays unmarked and is emitted again)
        let broken = HubCfg { stream: format!("{run}:hub:broken"), maxlen: 10 };
        let _: () = redis::cmd("SET").arg(&broken.stream).arg("x").query_async(&mut con).await.unwrap();
        assert!(emit(&redis, &tenant_stream, "zenith", "solana", &d, Some(&broken)).await.is_err());
        let _: () = redis::cmd("DEL").arg(&tenant_stream).arg(&hub.stream).arg(&broken.stream).query_async(&mut con).await.unwrap();
    }

    #[test]
    fn tenant_0_keeps_the_pre_tenant_marker_the_others_are_namespaced() {
        assert_eq!(seen_key("solana", None, "sig", 4000), "solana:seen:sig:4000");
        assert_eq!(seen_key("solana", Some("other"), "sig", 4000), "solana:seen:other:sig:4000");
    }
}
