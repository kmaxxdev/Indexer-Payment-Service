//! The hub deposit copy against a real (throwaway) Dragonfly. Ignored by default. Run:
//! `docker run --rm -d -p 127.0.0.1:16379:6379 docker.dragonflydb.io/dragonflydb/dragonfly:v1.34.2`
//! then `HUB_TEST_DRAGONFLY_URL=redis://127.0.0.1:16379 cargo test --test hub_dragonfly -- --ignored`.
//! Every key it writes is prefixed with a random run id and deleted at the end.

use std::collections::HashMap;

use redis::aio::ConnectionManager;
use tron_indexer::config::HubCfg;
use tron_indexer::deposit::Deposit;
use tron_indexer::emit;

async fn connect() -> ConnectionManager {
    let url = std::env::var("HUB_TEST_DRAGONFLY_URL").expect("HUB_TEST_DRAGONFLY_URL");
    redis::Client::open(url).unwrap().get_connection_manager().await.expect("connect")
}

fn deposit() -> Deposit {
    Deposit {
        network: "tron".into(),
        asset: "USDT".into(),
        contract: Some("TR7NHqjeKQxGTCi8q8ZY4pL8otSzgjLj6t".into()),
        txid: "ab".repeat(32),
        log_index: 3,
        block_num: 70_000_000,
        to_addr: "TXYZopYRdj2D9XRtbG411XZZ3kM5VkAeBf".into(),
        from_addr: Some("TJRabPrwbZy45sbavfcjinPJC18kjpRTv8".into()),
        amount_raw: "1500000".into(),
        decimals: 6,
        confirmations: 20,
        block_ts_ms: 1_760_000_000_000,
    }
}

async fn entries(con: &mut ConnectionManager, key: &str) -> Vec<HashMap<String, String>> {
    let v: redis::streams::StreamRangeReply = redis::cmd("XRANGE").arg(key).arg("-").arg("+").query_async(con).await.unwrap();
    v.ids
        .into_iter()
        .map(|e| e.map.into_iter().map(|(k, v)| (k, redis::from_redis_value::<String>(&v).unwrap())).collect())
        .collect()
}

#[tokio::test]
#[ignore = "needs a throwaway Dragonfly at HUB_TEST_DRAGONFLY_URL"]
async fn hub_copy_is_written_with_the_tenant_entry_and_fails_with_it() {
    let redis = connect().await;
    let mut con = redis.clone();
    let run = format!("hubtest{}", std::process::id());
    let tenant_stream = format!("{run}:tron:deposits:zenith");
    let hub_key = format!("{run}:hub:deposits");
    let d = deposit();

    // off: one XADD to the tenant stream, nothing else
    emit::emit(&redis, &tenant_stream, "zenith", &d, None).await.unwrap();
    assert_eq!(entries(&mut con, &tenant_stream).await.len(), 1);
    let exists: bool = redis::cmd("EXISTS").arg(&hub_key).query_async(&mut con).await.unwrap();
    assert!(!exists);

    // on: the same fields in both streams
    let hub = HubCfg { stream: hub_key.clone(), maxlen: 1_000_000 };
    emit::emit(&redis, &tenant_stream, "zenith", &d, Some(&hub)).await.unwrap();
    let t = entries(&mut con, &tenant_stream).await;
    let h = entries(&mut con, &hub_key).await;
    assert_eq!((t.len(), h.len()), (2, 1));
    assert_eq!(t[1], h[0]);
    assert_eq!((h[0]["tenant"].as_str(), h[0]["network"].as_str(), h[0]["log_index"].as_str()), ("zenith", "tron", "3"));

    // the hub key is capped (MAXLEN ~: approximate, so only an upper bound well above n is checked)
    let small = HubCfg { stream: format!("{run}:hub:small"), maxlen: 10 };
    for _ in 0..300 {
        emit::emit(&redis, &tenant_stream, "zenith", &d, Some(&small)).await.unwrap();
    }
    let n: usize = redis::cmd("XLEN").arg(&small.stream).query_async(&mut con).await.unwrap();
    assert!(n < 300, "hub stream not trimmed: {n}");

    // a failing hub write fails the emit (the follower retries the block)
    let broken = HubCfg { stream: format!("{run}:hub:broken"), maxlen: 10 };
    let _: () = redis::cmd("SET").arg(&broken.stream).arg("not a stream").query_async(&mut con).await.unwrap();
    assert!(emit::emit(&redis, &tenant_stream, "zenith", &d, Some(&broken)).await.is_err());

    let _: () = redis::cmd("DEL").arg(&tenant_stream).arg(&hub_key).arg(&small.stream).arg(&broken.stream).query_async(&mut con).await.unwrap();
}
