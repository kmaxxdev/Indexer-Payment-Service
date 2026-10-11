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

//!
//! With `HUB_DEPOSITS_STREAM` set, the same entry is also XADDed to the hub stream (capped with
//! `MAXLEN ~ HUB_DEPOSITS_MAXLEN`) in one MULTI/EXEC with the tenant write; any failure fails the
//! emit exactly like the tenant write alone, so the existing retry covers both (the panel dedupes
//! the hub copy on chain + tenant + txid + log_index + to).

use redis::aio::ConnectionManager;

use crate::config::HubCfg;
use crate::deposit::Deposit;

/// XADD the deposit to `stream`, tagged with `tenant` (and to the hub stream when `hub` is set).
pub async fn emit(
    redis: &ConnectionManager,
    stream: &str,
    tenant: &str,
    d: &Deposit,
    hub: Option<&HubCfg>,
) -> anyhow::Result<()> {
    let mut con = redis.clone();
    let fields = fields(tenant, d);
    match hub {
        None => {
            let _: String = xadd(stream, None, &fields).query_async(&mut con).await?;
        }
        Some(h) => {
            let _: (String, String) = hub_pipeline(stream, h, &fields).query_async(&mut con).await?;
        }
    }
    Ok(())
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

    fn fields() -> Vec<(&'static str, String)> {
        vec![("tenant", "zenith".into()), ("network", "tron".into()), ("txid", "ab".into())]
    }

    #[test]
    fn the_tenant_xadd_is_unchanged_and_the_hub_copy_is_capped() {
        let f = fields();
        assert_eq!(args(&xadd("tron:deposits:zenith", None, &f)), ["XADD", "tron:deposits:zenith", "*", "tenant", "zenith", "network", "tron", "txid", "ab"]);
        assert_eq!(
            args(&xadd("hub:deposits", Some(1_000_000), &f)),
            ["XADD", "hub:deposits", "MAXLEN", "~", "1000000", "*", "tenant", "zenith", "network", "tron", "txid", "ab"]
        );
        let hub = HubCfg { stream: "hub:deposits".into(), maxlen: 5 };
        let packed = String::from_utf8(hub_pipeline("tron:deposits:zenith", &hub, &f).get_packed_pipeline()).unwrap();
        let order: Vec<usize> = ["MULTI", "tron:deposits:zenith", "hub:deposits", "EXEC"].iter().map(|w| packed.find(w).unwrap()).collect();
        assert!(order.windows(2).all(|w| w[0] < w[1]), "{packed}");
    }
}
