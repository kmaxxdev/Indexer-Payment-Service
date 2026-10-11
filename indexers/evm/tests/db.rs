//! Tests against the local dev Postgres / Dragonfly: the throwaway database
//! `appzenith_evm_ix_test` (already migrated) and Redis db 13, touching only rows and keys they
//! create. When either service is not reachable the test says so and passes (CI without them).
//! `EVM_TEST_REDIS_URL` points the Redis tests at another server (a throwaway Dragonfly).

mod common;

use std::sync::atomic::Ordering;
use std::time::Duration;

use common::*;
use evm_indexer::balstore::{BalanceStore, Delta, RedisBalanceStore, Snapshot, Stored};
use evm_indexer::deposit::Deposit;
use evm_indexer::emit::{DepositSink, RedisSink};
use evm_indexer::follower::{self, FollowerState};
use evm_indexer::state::{CursorStore, RedisCursor};
use evm_indexer::{evm, store};
use sqlx::postgres::PgPoolOptions;
use sqlx::PgPool;

const PG: &str = "postgresql://appzenith:appzenith@127.0.0.1:21010/appzenith_evm_ix_test";
const REDIS: &str = "redis://127.0.0.1:21011/13";

async fn pg() -> Option<PgPool> {
    match PgPoolOptions::new().max_connections(2).acquire_timeout(Duration::from_secs(3)).connect(PG).await {
        Ok(p) => Some(p),
        Err(e) => {
            eprintln!("SKIPPED: test database not reachable ({e})");
            None
        }
    }
}

async fn redis() -> Option<redis::aio::ConnectionManager> {
    let url = std::env::var("EVM_TEST_REDIS_URL").unwrap_or_else(|_| REDIS.to_string());
    let client = redis::Client::open(url).ok()?;
    match tokio::time::timeout(Duration::from_secs(3), client.get_connection_manager()).await {
        Ok(Ok(c)) => Some(c),
        Ok(Err(e)) => {
            eprintln!("SKIPPED: redis not reachable ({e})");
            None
        }
        Err(_) => {
            eprintln!("SKIPPED: redis not reachable (timeout)");
            None
        }
    }
}

fn unique() -> String {
    format!("{}{}", std::process::id(), std::time::SystemTime::now().duration_since(std::time::UNIX_EPOCH).unwrap().as_nanos())
}

#[tokio::test]
async fn stream_watched_parses_any_case_and_counts_the_rest() {
    let Some(pool) = pg().await else { return };
    let sql = "SELECT address FROM (VALUES ('0x5aAeb6053F3E94C9b9A09f33669435E7Ef1BeAed'), ('0xfb6916095ca1df60bb79ce92ce3ea74c37c5d359'), \
               ('0XDBF03B407C01E7CD3CBEA99509D93F8DDDC8C6FB'), ('TR7NHqjeKQxGTCi8q8ZY4pL8otSzgjLj6t'), (NULL)) v(address)";
    let mut got = Vec::new();
    let (seen, invalid) = store::stream_watched(&pool, sql, |b| got.extend(b)).await.unwrap();
    assert_eq!((seen, invalid), (5, 2), "a TRON address and a NULL are not EVM addresses");
    assert_eq!(got.len(), 3);
    assert_eq!(evm::to_checksum(&got[2]), "0xdbF03B407c01E7cD3CBea99509d93f8DDDC8C6FB");
}

#[tokio::test]
async fn the_default_query_reads_active_rows_of_its_own_network() {
    let Some(pool) = pg().await else { return };
    let tag = unique();
    let user = format!("evmix-{tag}");
    // negative: never a real Telegram id; nanos keep reruns apart
    let tg: i64 = -((std::time::SystemTime::now().duration_since(std::time::UNIX_EPOCH).unwrap().as_nanos() % 1_000_000_000_000_000) as i64);
    sqlx::query(r#"INSERT INTO users (id, tg_id, updated_at, ref_code) VALUES ($1, $2, now(), $3)"#)
        .bind(&user)
        .bind(tg)
        .bind(&user)
        .execute(&pool)
        .await
        .unwrap();
    let rows = [
        ("ethereum", 1, "0x5aAeb6053F3E94C9b9A09f33669435E7Ef1BeAed", "ACTIVE"),
        ("ethereum", 2, "0xfb6916095ca1df60bb79ce92ce3ea74c37c5d359", "ACTIVE"),
        ("ethereum", 3, "0xdbF03B407c01E7cD3CBea99509d93f8DDDC8C6FB", "RETIRED"),
        ("bsc", 4, "0xD1220A0cf47c7B9Be7A2E6BA89F429762e7b9aDb", "ACTIVE"),
    ];
    for (i, (net, idx, addr, status)) in rows.iter().enumerate() {
        sqlx::query(
            r#"INSERT INTO deposit_address (id, "userId", network, addr_index, address, path, enc_privkey, status)
               VALUES ($1, $2, $3, $4, $5, 'm/44''/60''/0''/0/0', 'x', $6)"#,
        )
        .bind(format!("{user}-{i}"))
        .bind(&user)
        .bind(net)
        .bind(1_000_000 + (tg.unsigned_abs() % 1_000_000) as i32 * 10 + idx)
        .bind(addr)
        .bind(status)
        .execute(&pool)
        .await
        .unwrap();
    }

    let cfg = config(&[("EVM_CHAIN", "ethereum"), ("TENANT_IDS", "0"), ("TENANT_0_NAME", "t"), ("TENANT_0_DATABASE_URL", PG)]);
    let sql = format!("{} AND \"userId\" = '{user}'", cfg.tenants[0].sql);
    let mut got = Vec::new();
    let res = store::stream_watched(&pool, &sql, |b| got.extend(b)).await;

    // clean up before asserting
    sqlx::query(r#"DELETE FROM deposit_address WHERE "userId" = $1"#).bind(&user).execute(&pool).await.unwrap();
    sqlx::query("DELETE FROM users WHERE id = $1").bind(&user).execute(&pool).await.unwrap();

    assert_eq!(res.unwrap(), (2, 0));
    let got: Vec<String> = got.iter().map(evm::to_checksum).collect();
    assert!(got.contains(&"0x5aAeb6053F3E94C9b9A09f33669435E7Ef1BeAed".to_string()));
    assert!(got.contains(&"0xfB6916095ca1df60bB79Ce92cE3Ea74c37c5d359".to_string()), "a lower-case row is the same account");
}

#[tokio::test]
async fn a_tenant_first_load_back_fills_everything_since_boot() {
    let Some(_pool) = pg().await else { return };
    let (_node, url) = serve_chain_for_load().await;
    let sql = format!("SELECT address FROM (VALUES ('{}'), ('{}')) v(address)", addr(0x11), addr(0x22).to_uppercase().replace("0X", "0x"));
    let h = harness(&url, &[("EVM_RECENT_BLOCKS", "10"), ("TENANT_0_DATABASE_URL", PG), ("TENANT_0_SQL", &sql)], &[], false);
    // the harness's TENANT_0_DATABASE_URL comes first; the later pair wins in the map
    booted(&h.app, 99);
    let mut st = FollowerState::new(99);
    follower::step(&h.app, &mut st).await.unwrap();
    assert!(h.sink.deposits().is_empty(), "nothing watched yet");
    assert_eq!(*h.cursor.value.lock().unwrap(), Some(99), "held at the boot cursor while the tenant is not loaded");

    let (rows, new) = evm_indexer::reload_tenant(&h.app, 0).await;
    assert_eq!((rows, new), (2, 2));
    assert!(h.app.tenants[0].loaded.load(Ordering::Relaxed));
    eventually("the back-fill", || h.sink.deposits().len() == 2).await;
    let got = h.sink.deposits();
    assert_eq!((got[0].asset.as_str(), got[0].block_num), ("ETH", 100));
    assert_eq!((got[1].asset.as_str(), got[1].block_num), ("USDT", 101));
}

#[tokio::test]
async fn a_reload_that_fails_midway_back_fills_what_it_added() {
    let Some(_pool) = pg().await else { return };
    // 0x00…05 received 100 USDT in block 101, read before it was watched (only the window has it)
    let target = format!("0x{:040x}", 5);
    let mut c = MockChain::new(1);
    c.block(99).block(100).block(101);
    c.transfer(101, "z", USDT_ETH, &addr(0x55), &target, "64");
    let (_node, url) = serve(c, 101).await;
    // one full batch (10 000 rows) reaches the matcher, then the query fails (division by zero)
    let sql = "SELECT CASE WHEN i <= 10000 THEN '0x' || lpad(to_hex(i), 40, '0') ELSE (1 / (i - i))::text END FROM generate_series(1, 10001) i";
    let h = harness(&url, &[("TENANT_0_DATABASE_URL", PG), ("TENANT_0_SQL", sql)], &[], true);
    booted(&h.app, 99);
    let mut st = FollowerState::new(99);
    follower::step(&h.app, &mut st).await.unwrap();
    assert!(h.sink.deposits().is_empty(), "nothing watched yet");

    let (rows, new) = evm_indexer::reload_tenant(&h.app, 0).await;
    assert_eq!((rows, new), (0, 10_000), "the query failed after its first batch");
    // those addresses are in the matcher now, so no later reload sees them as new: back-filled here
    eventually("the back-fill of what the failed reload added", || h.sink.deposits().len() == 1).await;
    let d = &h.sink.deposits()[0];
    assert_eq!((d.block_num, d.asset.as_str(), d.amount_raw.as_str()), (101, "USDT", "100"));
    assert_eq!(d.to_addr, evm::to_checksum(&evm::parse_addr(&target).unwrap()));
}

async fn serve_chain_for_load() -> (std::sync::Arc<MockNode>, String) {
    let s = addr(0x55);
    let mut c = MockChain::new(1);
    c.block(99).block(100).block(101).block(102);
    c.native(100, "a", "0x2", &s, Some(&addr(0x11)), "0x10", true);
    c.native(101, "b", "0x2", &s, Some(&addr(0x11)), "0x20", false);
    c.transfer(101, "c", USDT_ETH, &s, &addr(0x22), "30");
    serve(c, 102).await
}

#[tokio::test]
async fn redis_cursor_and_stream_round_trip() {
    let Some(con) = redis().await else { return };
    let tag = unique();
    let key = format!("evm:test-{tag}:cursor");
    let stream = format!("ethereum:deposits:test-{tag}");

    let cur = RedisCursor::new(con.clone(), key.clone());
    assert_eq!(cur.load().await.unwrap(), None);
    cur.save(19_000_000).await.unwrap();
    assert_eq!(cur.load().await.unwrap(), Some(19_000_000));

    let d = Deposit {
        network: "ethereum".into(),
        asset: "ETH".into(),
        contract: None,
        txid: format!("0x{}", "ab".repeat(32)),
        log_index: -1,
        block_num: 19_000_000,
        to_addr: "0x5aAeb6053F3E94C9b9A09f33669435E7Ef1BeAed".into(),
        from_addr: Some("0xfB6916095ca1df60bB79Ce92cE3Ea74c37c5d359".into()),
        amount_raw: "340282366920938463463374607431768211457".into(),
        decimals: 18,
        confirmations: 0,
        block_ts_ms: 1_700_000_000_000,
    };
    RedisSink::new(con.clone()).emit(&stream, "test", &d).await.unwrap();
    let mut c = con.clone();
    let entries: Vec<(String, Vec<(String, String)>)> = redis::cmd("XRANGE").arg(&stream).arg("-").arg("+").query_async(&mut c).await.unwrap();
    let _: () = redis::cmd("DEL").arg(&key).arg(&stream).query_async(&mut c).await.unwrap();

    assert_eq!(entries.len(), 1);
    let f: std::collections::HashMap<String, String> = entries[0].1.iter().cloned().collect();
    assert_eq!(f["contract"], "");
    assert_eq!(f["log_index"], "-1");
    assert_eq!(f["amount_raw"], "340282366920938463463374607431768211457");
    assert_eq!(f["tenant"], "test");
    assert_eq!(f["decimals"], "18");
}

#[tokio::test]
async fn the_hub_stream_gets_the_same_entry_in_the_same_transaction() {
    let Some(con) = redis().await else { return };
    let tag = unique();
    let stream = format!("polygon:deposits:test-{tag}");
    let hub = format!("hub:deposits:test-{tag}");
    let d = Deposit {
        network: "polygon".into(),
        asset: "USDT".into(),
        contract: Some("0xc2132D05D31c914a87C6611C10748AEb04B58e8F".into()),
        txid: format!("0x{}", "cd".repeat(32)),
        log_index: 7,
        block_num: 70_000_000,
        to_addr: "0x5aAeb6053F3E94C9b9A09f33669435E7Ef1BeAed".into(),
        from_addr: Some("0xfB6916095ca1df60bB79Ce92cE3Ea74c37c5d359".into()),
        amount_raw: "1000000".into(),
        decimals: 6,
        confirmations: 0,
        block_ts_ms: 1_700_000_000_000,
    };
    let sink = RedisSink::new(con.clone()).with_hub(Some(hub.clone()), 3);
    for _ in 0..12 {
        sink.emit(&stream, "zenith", &d).await.unwrap();
    }
    let mut c = con.clone();
    type Entries = Vec<(String, Vec<(String, String)>)>;
    let own: Entries = redis::cmd("XRANGE").arg(&stream).arg("-").arg("+").query_async(&mut c).await.unwrap();
    let copy: Entries = redis::cmd("XRANGE").arg(&hub).arg("-").arg("+").query_async(&mut c).await.unwrap();

    // a hub key that is not a stream fails the emit (the caller retries both)
    let _: () = redis::cmd("DEL").arg(&hub).query_async(&mut c).await.unwrap();
    let _: () = redis::cmd("SET").arg(&hub).arg("x").query_async(&mut c).await.unwrap();
    let failed = sink.emit(&stream, "zenith", &d).await;
    let _: () = redis::cmd("DEL").arg(&stream).arg(&hub).query_async(&mut c).await.unwrap();

    assert_eq!(own.len(), 12, "the tenant stream is never trimmed");
    assert!(!copy.is_empty() && copy.len() <= 12, "MAXLEN ~ trims the hub copy, at most to the exact count");
    let fields = |e: &(String, Vec<(String, String)>)| e.1.clone();
    assert_eq!(fields(own.last().unwrap()), fields(copy.last().unwrap()), "the same fields, in the same order");
    let f: std::collections::HashMap<String, String> = fields(copy.last().unwrap()).into_iter().collect();
    assert_eq!((f["tenant"].as_str(), f["network"].as_str(), f["log_index"].as_str()), ("zenith", "polygon", "7"));
    assert!(failed.is_err(), "a failed hub write fails the emit");
}

#[tokio::test]
async fn redis_balance_store_round_trip() {
    let Some(con) = redis().await else { return };
    let tag = unique();
    let keys = (format!("evm:test-{tag}:bal:block"), format!("evm:test-{tag}:bal"));
    let store = RedisBalanceStore::new(con.clone(), keys.clone());
    assert_eq!(store.load().await.unwrap(), None, "nothing saved yet");

    let mut big = [0u8; 32];
    big[0] = 0x01; // above 2^248
    let mut one_eth = [0u8; 32];
    one_eth[24..].copy_from_slice(&1_000_000_000_000_000_000u64.to_be_bytes());
    // 12 000 entries: more than one HSET chunk inside the transaction
    let many: Vec<Stored> = (0..12_000u32)
        .map(|i| {
            let mut a = [0u8; 20];
            a[16..].copy_from_slice(&i.to_be_bytes());
            Stored { addr: a, bal: one_eth, at: None }
        })
        .collect();
    let mut upsert = many.clone();
    upsert.push(Stored { addr: [0xaa; 20], bal: big, at: None });
    upsert.push(Stored { addr: [0xbb; 20], bal: [0; 32], at: Some(41_000_000) });
    store.save(&Delta { round: 41_000_100, upsert, delete: vec![] }).await.unwrap();
    // the next round: one swept to zero (dropped), the held one delivered
    store.save(&Delta { round: 41_000_160, upsert: vec![Stored { addr: [0xbb; 20], bal: one_eth, at: None }], delete: vec![many[0].addr] }).await.unwrap();

    let snap = store.load().await.unwrap().unwrap();
    let mut c = con.clone();
    let _: () = redis::cmd("DEL").arg(&keys.0).arg(&keys.1).query_async(&mut c).await.unwrap();

    assert_eq!(snap.round, 41_000_160);
    assert_eq!(snap.entries.len(), 12_000 + 2 - 1);
    let find = |a: [u8; 20]| snap.entries.iter().find(|e| e.addr == a).cloned();
    assert_eq!(find([0xaa; 20]), Some(Stored { addr: [0xaa; 20], bal: big, at: None }));
    assert_eq!(find([0xbb; 20]), Some(Stored { addr: [0xbb; 20], bal: one_eth, at: None }));
    assert_eq!(find(many[0].addr), None);
    assert_eq!(find(many[11_999].addr), Some(many[11_999].clone()));
    let _ = Snapshot::default();
}
