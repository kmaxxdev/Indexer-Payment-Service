//! Deposit delivery to a durable Redis stream, one stream per tenant (`<chain>:deposits:<name>`),
//! on the indexer's OWN Dragonfly. Each project's payments service consumes its own stream
//! (consumer group).
//!
//! The indexer is **at-least-once**: a crash between emitting a range's deposits and saving the
//! cursor re-emits them on restart, and a back-fill may emit what the follower also emitted. Each
//! consumer is the exactly-once authority — it dedupes on the (network, txid, log_index, to) key
//! carried in every message. The field list is the tron-indexer's, unchanged.
//!
//! With HUB_DEPOSITS_STREAM set, every message is also written to that stream (the panel's
//! recorder), with the same fields, in the same MULTI/EXEC: a failure of either fails the emit and
//! the caller's retry writes both again (the panel dedupes the hub copy).

use futures::future::BoxFuture;
use redis::aio::ConnectionManager;

use crate::deposit::Deposit;

/// Where deposits go. Redis in production; tests record them.
pub trait DepositSink: Send + Sync {
    fn emit<'a>(&'a self, stream: &'a str, tenant: &'a str, d: &'a Deposit) -> BoxFuture<'a, anyhow::Result<()>>;
}

pub struct RedisSink {
    redis: ConnectionManager,
    /// HUB_DEPOSITS_STREAM and its MAXLEN (approximate trim).
    hub: Option<(String, u64)>,
}

impl RedisSink {
    pub fn new(redis: ConnectionManager) -> Self {
        Self { redis, hub: None }
    }

    /// Also write every deposit to `stream`, trimmed to about `maxlen` entries.
    pub fn with_hub(mut self, stream: Option<String>, maxlen: u64) -> Self {
        self.hub = stream.map(|s| (s, maxlen));
        self
    }
}

impl DepositSink for RedisSink {
    /// XADD the deposit to `stream`, tagged with `tenant` (and to the hub stream, atomically).
    fn emit<'a>(&'a self, stream: &'a str, tenant: &'a str, d: &'a Deposit) -> BoxFuture<'a, anyhow::Result<()>> {
        Box::pin(async move {
            let mut con = self.redis.clone();
            let f = fields(tenant, d);
            let Some((hub, maxlen)) = &self.hub else {
                let mut cmd = redis::cmd("XADD");
                cmd.arg(stream).arg("*");
                for (k, v) in &f {
                    cmd.arg(*k).arg(v);
                }
                let _: String = cmd.query_async(&mut con).await?;
                return Ok(());
            };
            let mut pipe = redis::pipe();
            pipe.atomic();
            let cmd = pipe.cmd("XADD").arg(stream).arg("*");
            for (k, v) in &f {
                cmd.arg(*k).arg(v);
            }
            let cmd = pipe.cmd("XADD").arg(hub).arg("MAXLEN").arg("~").arg(*maxlen).arg("*");
            for (k, v) in &f {
                cmd.arg(*k).arg(v);
            }
            let _: (String, String) = pipe.query_async(&mut con).await?;
            Ok(())
        })
    }
}

/// The stream message, field by field (the tron-indexer's list and order).
pub fn fields(tenant: &str, d: &Deposit) -> Vec<(&'static str, String)> {
    vec![
        ("tenant", tenant.to_string()),
        ("network", d.network.clone()),
        ("asset", d.asset.clone()),
        ("contract", d.contract.clone().unwrap_or_default()),
        ("txid", d.txid.clone()),
        ("log_index", d.log_index.to_string()),
        ("block", d.block_num.to_string()),
        ("to", d.to_addr.clone()),
        ("from", d.from_addr.clone().unwrap_or_default()),
        ("amount_raw", d.amount_raw.clone()),
        ("decimals", d.decimals.to_string()),
        ("confirmations", d.confirmations.to_string()),
        ("block_ts_ms", d.block_ts_ms.to_string()),
    ]
}
