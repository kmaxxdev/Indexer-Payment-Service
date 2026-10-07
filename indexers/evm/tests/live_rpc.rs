//! Live read-only decode checks against public nodes: the finalized head, a full block with its
//! native candidates, one USDT Transfer log (and its block header), one receipt, the bloom codec
//! against a real `logsBloom`, and the block-hash form of `eth_getLogs`; on BSC also the balance
//! reader of balances mode (one `eth_call` for ~100 real addresses, checked against
//! `eth_getBalance`, a full 10 000-address batch, and how far back the node keeps state).
//! Ignored by default (needs the network). Run:
//! `cargo test --test live_rpc -- --ignored --nocapture --test-threads=1`

mod common;

use std::sync::Arc;
use std::time::Duration;

use common::config;
use evm_indexer::config::Finality;
use evm_indexer::follower::logs_split;
use evm_indexer::model::decode_transfer;
use evm_indexer::provider::RpcProvider;
use evm_indexer::stats::{Method, Stats};
use evm_indexer::evm;
use serde_json::{json, Value};

/// One raw JSON-RPC call to the LAST endpoint of `urls` (the one that serves eth_getLogs).
async fn raw(urls: &str, method: &str, params: Value) -> Value {
    let url = urls.rsplit(',').next().unwrap();
    let v: Value = reqwest::Client::new()
        .post(url)
        .json(&json!({"jsonrpc": "2.0", "id": 1, "method": method, "params": params}))
        .send()
        .await
        .expect("request")
        .json()
        .await
        .expect("json");
    v["result"].clone()
}

async fn check(chain: &str, url: &str) {
    let cfg = config(&[("EVM_CHAIN", chain), ("EVM_RPC_URLS", url)]);
    let stats = Arc::new(Stats::default());
    let p = RpcProvider::from_parts(&cfg.rpc_urls, cfg.chain_id, Some(5.0), Duration::from_millis(500), Duration::from_secs(30), stats.clone()).unwrap();
    p.verify_chain().await.expect("eth_chainId");

    let head = p.head(Finality::Finalized).await.expect("finalized head");
    println!("[{chain}] finalized head {} ts_ms {} hash {}", head.number, head.timestamp_ms, evm::h256_hex(&head.hash));
    let now_ms = std::time::SystemTime::now().duration_since(std::time::UNIX_EPOCH).unwrap().as_millis() as i64;
    assert!(now_ms - head.timestamp_ms < 60 * 60_000, "the finalized head is recent");

    let b = p.block(head.number).await.expect("full block");
    assert_eq!(b.header.hash, head.hash);
    println!("[{chain}] block {}: {} txs, {} native candidates (to != null, value > 0)", b.header.number, b.tx_count, b.candidates.len());
    if let Some(c) = b.candidates.first() {
        println!(
            "[{chain}]   e.g. {} {} -> {} value {} wei",
            evm::h256_hex(&c.hash),
            evm::to_checksum(&c.from),
            evm::to_checksum(&c.to),
            evm::u256_to_dec(&c.value)
        );
        let r = p.receipt(&c.hash).await.expect("receipt");
        assert_eq!(r.block_number, head.number);
        assert_eq!(r.block_hash, head.hash);
        println!("[{chain}]   receipt status success={}", r.success);
    }

    // One USDT Transfer: walk back in small ranges (public nodes limit eth_getLogs).
    let usdt = &cfg.tokens[0];
    let contracts = [usdt.contract];
    let mut to = head.number;
    let mut found = None;
    for _ in 0..20 {
        let from = to - 4;
        let answers = logs_split(from, to, |a, z| p.transfer_logs(a, z, &contracts)).await.expect("eth_getLogs");
        if let Some(l) = answers.into_iter().flat_map(|a| a.logs).find(|l| decode_transfer(l, &cfg.tokens).ok().flatten().is_some_and(|t| !evm::u256_is_zero(&t.value))) {
            found = Some(l);
            break;
        }
        to = from - 1;
    }
    let log = found.expect("no USDT Transfer in the last 100 blocks");
    let t = decode_transfer(&log, &cfg.tokens).unwrap().unwrap();
    println!(
        "[{chain}] USDT Transfer block {} tx {} log {}: {} -> {} amount_raw {} ({} decimals, contract {})",
        log.block_number,
        evm::h256_hex(&log.tx_hash),
        log.log_index,
        evm::to_checksum(&t.from),
        evm::to_checksum(&t.to),
        evm::u256_to_dec(&t.value),
        usdt.decimals,
        usdt.contract_checksum
    );
    let hd = p.header(log.block_number).await.expect("header");
    assert_eq!(hd.hash, log.block_hash, "the log's block hash is the block's");

    // The bloom codec against the real header: every log of the block folded in is its logsBloom,
    // and it holds the USDT Transfer (the completeness proof of eth_getLogs rests on this).
    let all = raw(url, "eth_getLogs", json!([{"blockHash": evm::h256_hex(&hd.hash)}])).await;
    let mut bloom = [0u8; 256];
    for l in all.as_array().expect("logs") {
        evm::bloom_add(&mut bloom, &evm::parse_addr(l["address"].as_str().unwrap()).unwrap());
        for t in l["topics"].as_array().unwrap() {
            evm::bloom_add(&mut bloom, &evm::parse_h256(t.as_str().unwrap()).unwrap());
        }
    }
    assert!(bloom == hd.logs_bloom, "the bloom built from the block's {} logs is the header's logsBloom", all.as_array().unwrap().len());
    assert!(evm_indexer::model::bloom_may_hold_transfer(&hd.logs_bloom, &contracts));
    let set = hd.logs_bloom.iter().map(|b| b.count_ones()).sum::<u32>();
    println!("[{chain}] block {}: {} logs, logsBloom matches ({set} of 2048 bits set)", hd.number, all.as_array().unwrap().len());
    // the block-hash form answers exactly the range form's USDT logs of that block
    let by_hash = p.block_transfer_logs(hd.number, hd.hash, &contracts).await.expect("eth_getLogs by block hash");
    let by_range = logs_split(hd.number, hd.number, |a, z| p.transfer_logs(a, z, &contracts)).await.expect("eth_getLogs");
    let key = |l: &evm_indexer::model::Log| (l.tx_hash, l.log_index);
    assert_eq!(by_hash.iter().map(key).collect::<Vec<_>>(), by_range.into_iter().flat_map(|a| a.logs).map(|l| key(&l)).collect::<Vec<_>>());
    // a block the node does not know is an error, never an empty answer
    assert!(p.block_transfer_logs(hd.number, [0x42; 32], &contracts).await.is_err(), "an unknown block hash must be refused");

    for e in p.status() {
        println!("[{chain}] endpoint {} chain_ok={:?} consecutive_failures={}", e.endpoint, e.chain_ok, e.consecutive_failures);
    }
    let s = stats.take();
    println!(
        "[{chain}] calls: chainId {} getBlockByNumber {} getLogs {} receipts {} (≈{} QuickNode credits)",
        s.calls_of(Method::ChainId),
        s.calls_of(Method::GetBlockByNumber),
        s.calls_of(Method::GetLogs),
        s.calls_of(Method::GetReceipt),
        s.credits()
    );
}

#[tokio::test]
#[ignore = "hits ethereum-rpc.publicnode.com; run with --ignored"]
async fn live_ethereum() {
    check("ethereum", "https://ethereum-rpc.publicnode.com").await;
}

/// bsc-dataseed serves blocks and receipts but refuses every eth_getLogs ("limit exceeded", even
/// for one block), so the logs fail over to the second endpoint: this also exercises the failover.
#[tokio::test]
#[ignore = "hits bsc-dataseed.bnbchain.org and bsc-rpc.publicnode.com; run with --ignored"]
async fn live_bsc() {
    check("bsc", "https://bsc-dataseed.bnbchain.org,https://bsc-rpc.publicnode.com").await;
}

/// Balances mode against a real BSC node: the reader's answer for ~100 addresses active in the
/// finalized block equals eth_getBalance for each sampled one, a 10 000-address batch fits the
/// node's eth_call limits, and the state of older blocks is (or is not) still there.
/// `LIVE_BSC_RPC=<url>` runs it against another endpoint (e.g. the QuickNode one, to see how far
/// back it keeps state); the URL is never printed.
#[tokio::test]
#[ignore = "hits bsc-rpc.publicnode.com (or LIVE_BSC_RPC); run with --ignored"]
async fn live_bsc_balances() {
    let url = std::env::var("LIVE_BSC_RPC").unwrap_or_else(|_| "https://bsc-rpc.publicnode.com".to_string());
    let stats = Arc::new(Stats::default());
    let p = RpcProvider::from_parts(std::slice::from_ref(&url), 56, Some(5.0), Duration::from_millis(500), Duration::from_secs(60), stats.clone()).unwrap();
    p.verify_chain().await.expect("eth_chainId 56");
    let head = p.head(Finality::Finalized).await.expect("finalized head").number;

    // ~100 real addresses: the senders and recipients of the finalized block (and the ones before)
    let mut addrs: Vec<[u8; 20]> = Vec::new();
    let mut n = head;
    while addrs.len() < 100 && n + 5 > head {
        let b = p.block_txs(n).await.expect("block with transactions");
        for t in &b.txs {
            for a in [Some(t.from), t.to].into_iter().flatten() {
                if addrs.len() < 100 && !addrs.contains(&a) {
                    addrs.push(a);
                }
            }
        }
        n -= 1;
    }
    let t0 = std::time::Instant::now();
    let bals = p.balances_at(head, &addrs).await.expect("balance reader eth_call (state override)");
    let ms = t0.elapsed().as_millis();
    let nonzero = bals.iter().filter(|b| !evm::u256_is_zero(b)).count();
    println!("[bsc] reader: {} addresses at block {head} in one eth_call ({ms} ms), {nonzero} with a balance", addrs.len());
    assert_eq!(bals.len(), addrs.len());
    assert!(nonzero > 0, "active addresses hold BNB");
    for i in (0..addrs.len()).step_by(addrs.len().div_ceil(6)) {
        let one = p.balance_at(&addrs[i], head).await.expect("eth_getBalance");
        assert_eq!(one, bals[i], "the reader and eth_getBalance agree for {}", evm::to_checksum(&addrs[i]));
        println!("[bsc]   {} = {} wei (eth_getBalance agrees)", evm::to_checksum(&addrs[i]), evm::u256_to_dec(&one));
    }

    // a full default batch: 10 000 addresses (the 100 real ones and derived, empty ones)
    let mut big = addrs.clone();
    let mut k = 0u32;
    while big.len() < 10_000 {
        let h = evm::keccak256(&k.to_be_bytes());
        let mut a = [0u8; 20];
        a.copy_from_slice(&h[12..]);
        big.push(a);
        k += 1;
    }
    let t0 = std::time::Instant::now();
    match p.balances_at(head, &big).await {
        Ok(v) => {
            assert_eq!(&v[..addrs.len()], &bals[..], "the same balances inside a big batch");
            println!("[bsc] reader: 10 000 addresses in one eth_call ({} ms): served", t0.elapsed().as_millis());
        }
        Err(e) => println!("[bsc] reader: 10 000 addresses in one eth_call refused by this node ({} ms): {e:#} — the indexer halves such a batch", t0.elapsed().as_millis()),
    }

    // how far back this node keeps state (bisection and the look-back of a new address need it)
    for back in [100u64, 1_000, 8_000, 90_000] {
        match p.balance_at(&addrs[0], head - back).await {
            Ok(_) => println!("[bsc] state at head − {back}: available"),
            Err(e) if e.downcast_ref::<evm_indexer::provider::StateUnavailable>().is_some() => println!("[bsc] state at head − {back}: NOT available ({e})"),
            Err(e) => println!("[bsc] state at head − {back}: error {e:#}"),
        }
    }
    let s = stats.take();
    println!(
        "[bsc] calls: eth_call {} eth_getBalance {} getBlockByNumber {} (≈{} QuickNode credits)",
        s.calls_of(Method::Call),
        s.calls_of(Method::GetBalance),
        s.calls_of(Method::GetBlockByNumber),
        s.credits()
    );
}
