//! Deposit delivery to a durable Redis stream, one stream per tenant (`<chain>:deposits:<name>`),
//! on the indexer's OWN Dragonfly. Each project's payments service consumes its own stream
//! (consumer group).
//!
//! The indexer is **at-least-once**: a crash between emitting a range's deposits and saving the
//! cursor re-emits them on restart, and a back-fill may emit what the follower also emitted. Each
//! consumer is the exactly-once authority — it dedupes on the (network, txid, log_index, to) key
//! carried in every message. The field list is the tron-indexer's, unchanged.

use futures::future::BoxFuture;
use redis::aio::ConnectionManager;

use crate::deposit::Deposit;

/// Where deposits go. Redis in production; tests record them.
pub trait DepositSink: Send + Sync {
    fn emit<'a>(&'a self, stream: &'a str, tenant: &'a str, d: &'a Deposit) -> BoxFuture<'a, anyhow::Result<()>>;
}

pub struct RedisSink {
    redis: ConnectionManager,
}

impl RedisSink {
    pub fn new(redis: ConnectionManager) -> Self {
        Self { redis }
    }
}

impl DepositSink for RedisSink {
    /// XADD the deposit to `stream`, tagged with `tenant`.
    fn emit<'a>(&'a self, stream: &'a str, tenant: &'a str, d: &'a Deposit) -> BoxFuture<'a, anyhow::Result<()>> {
        Box::pin(async move {
            let mut con = self.redis.clone();
            let mut cmd = redis::cmd("XADD");
            cmd.arg(stream).arg("*");
            for (k, v) in fields(tenant, d) {
                cmd.arg(k).arg(v);
            }
            let _: String = cmd.query_async(&mut con).await?;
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
