//! End-to-end against TronGrid mainnet + local Dragonfly. Takes a real USDT
//! recipient from a finalized block, watches it in the matcher, and asserts the
//! detect → emit-to-stream path. Postgres is not touched (the indexer is read-only
//! there). Ignored by default. Run: `cargo test --test live_e2e -- --ignored --nocapture`

use tron_indexer::config::Config;
use tron_indexer::deposit::{self, Deposit};
use tron_indexer::matcher::Matcher;
use tron_indexer::provider::HttpProvider;
use tron_indexer::{emit, tron};

#[tokio::test]
#[ignore = "hits TronGrid mainnet + local Dragonfly; run with --ignored"]
async fn detects_and_emits_a_real_usdt_deposit() {
    let cfg = Config::from_env().expect("config");
    let provider = HttpProvider::new(&cfg).expect("provider");
    let redis = redis::Client::open(cfg.dragonfly_url.clone())
        .unwrap()
        .get_connection_manager()
        .await
        .expect("connect redis");

    let head = provider.get_now_block().await.expect("head").number;
    let n = head - cfg.confirmations - 2; // a finalized block
    let block = provider.get_block_by_num(n).await.expect("block");
    let infos = provider.get_transaction_info_by_block_num(n).await.expect("infos");
    let usdt = &cfg.tokens[0];

    // The first non-zero USDT Transfer recipient in this block.
    let mut found = None;
    'outer: for info in &infos {
        if !info.success {
            continue;
        }
        for (i, log) in info.logs.iter().enumerate() {
            if log.contract == usdt.contract_h20
                && log.topics.len() >= 3
                && log.topics[0].eq_ignore_ascii_case(tron::TRANSFER_TOPIC0)
            {
                let value = deposit::parse_u256_hex(&log.data);
                if value.to_str_radix(10) == "0" {
                    continue;
                }
                if let Some(to) = tron::topic_to_h20(&log.topics[2]) {
                    found = Some((info.txid.clone(), i as i32, to, value));
                    break 'outer;
                }
            }
        }
    }
    let (txid, log_index, to_h20, value) = found.expect("no USDT transfer in the sampled block — rerun");
    let to_b58 = tron::h20_to_base58(&to_h20);
    println!("block {n}: USDT tx {txid} log {log_index} -> {to_b58} raw={}", value.to_str_radix(10));

    // The matcher matches the watched recipient (owned by tenant 0).
    let matcher = Matcher::new(cfg.tokens.clone());
    matcher.load_deposits(std::iter::once(to_h20), 0);
    assert_eq!(matcher.owners(&to_h20), 0b1);
    assert!(matcher.token_by_contract(&usdt.contract_h20).is_some());

    // Build + emit the deposit (same path the follower uses) and confirm the stream grew.
    let confs = (head - n) as i32;
    let d = Deposit::trc20(
        cfg.network.clone(), usdt, txid.clone(), log_index, None, to_h20, value, n as i64, confs, block.timestamp_ms,
    );
    let mut con = redis.clone();
    let stream = "tron:deposits:test";
    let before: usize = redis::cmd("XLEN").arg(stream).query_async(&mut con).await.unwrap_or(0);
    emit::emit(&redis, stream, "test", &d, None).await.expect("emit");
    let after: usize = redis::cmd("XLEN").arg(stream).query_async(&mut con).await.unwrap_or(0);
    assert_eq!(after, before + 1, "exactly one new stream message");
    println!("OK: detected + emitted to {stream} (xlen {before} -> {after})");
}
