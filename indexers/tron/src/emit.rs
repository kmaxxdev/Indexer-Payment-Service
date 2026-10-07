//! Deposit delivery to a durable Redis stream, one stream per tenant
//! (`tron:deposits:<name>`), on the indexer's OWN Dragonfly. Each project's payments
//! service consumes its own stream (consumer-group).
//!
//! The indexer is **at-least-once**: a crash between emitting a block's deposits and
//! saving the cursor re-emits those deposits on restart. Each consumer (the project's
//! balance engine) is the exactly-once authority — it dedupes on the
//! (network, txid, log_index, to) idempotency key carried in every message. The `tenant`
//! field is added for routing/observability; ownership is still re-verified by the
//! consumer against its own address table.

use redis::aio::ConnectionManager;

use crate::deposit::Deposit;

/// XADD the deposit to `stream`, tagged with `tenant`.
pub async fn emit(
    redis: &ConnectionManager,
    stream: &str,
    tenant: &str,
    d: &Deposit,
) -> anyhow::Result<()> {
    let mut con = redis.clone();
    let mut cmd = redis::cmd("XADD");
    cmd.arg(stream).arg("*");
    for (k, v) in fields(tenant, d) {
        cmd.arg(k).arg(v);
    }
    let _: String = cmd.query_async(&mut con).await?;
    Ok(())
}

fn fields(tenant: &str, d: &Deposit) -> Vec<(&'static str, String)> {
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
