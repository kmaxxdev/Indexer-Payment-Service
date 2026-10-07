//! Live decode check against TronGrid mainnet. Ignored by default (needs network).
//! Run: `cargo test --test live_provider -- --ignored --nocapture`

use tron_indexer::config::Config;
use tron_indexer::provider::HttpProvider;
use tron_indexer::tron;

#[tokio::test]
#[ignore = "hits TronGrid mainnet; run with --ignored"]
async fn decodes_head_block_and_usdt_logs() {
    let cfg = Config::from_env().expect("config");
    let provider = HttpProvider::new(&cfg).expect("provider");

    let head = provider.get_now_block().await.expect("get_now_block");
    println!("head block = {}", head.number);
    assert!(head.number > 60_000_000, "head block looks wrong: {}", head.number);

    // A block a little behind head (finalized) to decode.
    let n = head.number - 50;
    let block = provider.get_block_by_num(n).await.expect("get_block_by_num");
    assert_eq!(block.number, n, "decoded block number mismatch");
    println!("block {} native TRX transfers = {}", block.number, block.transfers.len());
    if let Some(t) = block.transfers.first() {
        println!(
            "  e.g. {} -> {} : {} sun (success={})",
            tron::h20_to_base58(&t.from),
            tron::h20_to_base58(&t.to),
            t.amount_sun,
            t.success
        );
    }

    let infos = provider
        .get_transaction_info_by_block_num(n)
        .await
        .expect("get_transaction_info_by_block_num");
    let usdt = &cfg.tokens[0];
    let mut usdt_logs = 0;
    for info in &infos {
        if !info.success {
            continue;
        }
        for log in &info.logs {
            let is_transfer = log
                .topics
                .first()
                .map(|t| t.eq_ignore_ascii_case(tron::TRANSFER_TOPIC0))
                .unwrap_or(false);
            if log.contract == usdt.contract_h20 && is_transfer && log.topics.len() >= 3 {
                usdt_logs += 1;
            }
        }
    }
    println!("block {} receipts = {}, USDT Transfer logs = {}", n, infos.len(), usdt_logs);
}
