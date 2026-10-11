//! The follower against a mock JSON-RPC node: one step end to end into a fake emitter, the
//! window back-fill of a `/watch` push (a reverted receipt included), emit retries without
//! re-reading, range splitting, a short `eth_getLogs` answer completed by block hash, the reorg
//! rewind (and a transfer it brings back under another log index), the boot rewind, in-process
//! restarts, the tenant-load hold, failover and the chain-id refusal, the registry API and its
//! project tokens, a tenant without a service-wallet query.

mod common;

use std::sync::atomic::Ordering;
use std::sync::Arc;
use std::time::Duration;

use common::*;
use evm_indexer::follower::{self, FollowerState, Scope, READ_RETRY_MAX};
use evm_indexer::provider::RpcProvider;
use evm_indexer::stats::Stats;
use evm_indexer::matcher::Group;
use evm_indexer::{emit, evm};

fn w(n: u8) -> String {
    addr(n)
}

/// Blocks 99..=103 (see each line), finalized at 103. Watched from the start: W1 (0x11…), W2
/// (0x22…); W3 and W4 only later.
fn chain() -> MockChain {
    let (s, other) = (w(0x55), w(0x66));
    let mut c = MockChain::new(1);
    c.block(99).block(100).block(101).block(102).block(103);
    // 100: 1 ETH to W1 (legacy tx), 5 wei to an unwatched address, a value-0 call to W1
    c.native(100, "a", "0x0", &s, Some(&w(0x11)), "0xde0b6b3a7640000", true)
        .native(100, "b", "0x2", &s, Some(&other), "0x5", true)
        .native(100, "c", "0x2", &s, Some(&w(0x11)), "0x0", true);
    // 101: a REVERTED type-2 transfer to W1; USDT 2^64+5 to W2
    c.native(101, "d", "0x2", &s, Some(&w(0x11)), "0x2", false)
        .transfer(101, "e", USDT_ETH, &s, &w(0x22), "10000000000000005");
    // 102: a zero-value USDT Transfer to W2 (poisoning spam), USDT to an unwatched address,
    //      2^128+1 wei to W3 (not watched yet)
    c.transfer(102, "f", USDT_ETH, &s, &w(0x22), "0")
        .transfer(102, "g", USDT_ETH, &s, &other, "7")
        .native(102, "h", "0x2", &s, Some(&w(0x33)), "0x100000000000000000000000000000001", true);
    // 103: 1 USDT to W3; a reverted transfer to W4
    c.transfer(103, "i", USDT_ETH, &s, &w(0x33), "f4240")
        .native(103, "j", "0x2", &s, Some(&w(0x44)), "0x9", false);
    c
}

#[tokio::test]
async fn one_follower_step_end_to_end_then_a_watch_back_fill() {
    let (node, url) = serve(chain(), 103).await;
    let h = harness(&url, &[], &[w(0x11), w(0x22)], true);
    booted(&h.app, 99);
    let mut st = FollowerState::new(99);

    follower::step(&h.app, &mut st).await.unwrap();

    let got = h.sink.deposits();
    assert_eq!(got.len(), 2, "{got:#?}");
    let eth = &got[0];
    assert_eq!((eth.network.as_str(), eth.asset.as_str(), eth.contract.as_deref()), ("ethereum", "ETH", None));
    assert_eq!(eth.txid, tx_hash("a"));
    assert_eq!(eth.txid.len(), 66);
    assert_eq!(eth.txid, eth.txid.to_lowercase());
    assert_eq!((eth.log_index, eth.block_num, eth.decimals), (-1, 100, 18));
    assert_eq!(eth.amount_raw, "1000000000000000000");
    assert_eq!(eth.to_addr, evm::to_checksum(&[0x11; 20]));
    assert_eq!(eth.from_addr.as_deref(), Some(evm::to_checksum(&[0x55; 20]).as_str()));
    assert_eq!(eth.block_ts_ms, (1_700_000_000 + 100 * 12) * 1000);
    assert_eq!(eth.confirmations, 3);
    let usdt = &got[1];
    assert_eq!((usdt.asset.as_str(), usdt.contract.as_deref()), ("USDT", Some(USDT_ETH)));
    assert_eq!((usdt.log_index, usdt.block_num, usdt.decimals), (0, 101, 6));
    assert_eq!(usdt.amount_raw, "18446744073709551621", "2^64 + 5, whole");
    assert_eq!(usdt.to_addr, evm::to_checksum(&[0x22; 20]));

    // the stream message keeps the tron-indexer field list
    let keys: Vec<&str> = emit::fields("t", usdt).iter().map(|(k, _)| *k).collect();
    assert_eq!(
        keys,
        ["tenant", "network", "asset", "contract", "txid", "log_index", "block", "to", "from", "amount_raw", "decimals", "confirmations", "block_ts_ms"]
    );
    let stream_of = h.sink.got.lock().unwrap()[0].0.clone();
    assert_eq!(stream_of, "ethereum:deposits:t");

    // cursor saved at the head; one head call, ONE getLogs for the range, one getBlock per
    // block, receipts only for the two native matches (the reverted one included)
    assert_eq!(*h.cursor.value.lock().unwrap(), Some(103));
    assert_eq!(st.last, 103);
    assert_eq!(node.calls_of("eth_chainId"), 1);
    assert_eq!(node.calls_of("eth_getLogs"), 1);
    assert_eq!(node.calls_of("eth_getBlockByNumber"), 1 + 4);
    assert_eq!(node.calls_of("eth_getTransactionReceipt"), 2);
    assert_eq!(h.app.stats.reverted.load(Ordering::Relaxed), 1);

    // --- W3 and W4 become watched: back-filled from the window, no block re-read ---
    let api = serve_api(h.app.clone()).await;
    let calls_before = node.calls_of("eth_getBlockByNumber");
    let r: serde_json::Value = reqwest::Client::new()
        .post(format!("{api}/watch?name=t"))
        .json(&serde_json::json!({"deposits": [w(0x33), w(0x44).to_uppercase().replace("0X", "0x")]}))
        .send()
        .await
        .unwrap()
        .json()
        .await
        .unwrap();
    assert_eq!(r["added"]["deposits"], 2, "{r}");
    eventually("the back-fill", || h.sink.deposits().len() == 4).await;
    eventually("the cursor hold to be saved", || h.app.saved_cursor.load(Ordering::Relaxed) == 101).await;
    let got = h.sink.deposits();
    assert_eq!((got[2].asset.as_str(), got[2].block_num, got[2].log_index), ("ETH", 102, -1));
    assert_eq!(got[2].amount_raw, "340282366920938463463374607431768211457", "2^128 + 1, whole");
    assert_eq!((got[3].asset.as_str(), got[3].block_num, got[3].amount_raw.as_str()), ("USDT", 103, "1000000"));
    // W4's transfer reverted: nothing for it
    assert!(got.iter().all(|d| d.to_addr != evm::to_checksum(&[0x44; 20])));
    assert_eq!(node.calls_of("eth_getBlockByNumber"), calls_before, "a back-fill never re-reads blocks");
    // the saved cursor was held below the back-filled blocks while they were outstanding
    assert!(h.cursor.saves.lock().unwrap().contains(&101));

    // a duplicate push back-fills nothing
    let r: serde_json::Value = reqwest::Client::new()
        .post(format!("{api}/watch?name=t"))
        .json(&serde_json::json!({"address": w(0x33)}))
        .send()
        .await
        .unwrap()
        .json()
        .await
        .unwrap();
    assert_eq!(r["added"]["deposits"], 0);

    // --- the next block: the follower sees W3 itself, and the cursor moves on past the holds ---
    {
        let mut c = node.chain.lock().unwrap();
        c.block(104);
        c.transfer(104, "k", USDT_ETH, &w(0x55), &w(0x33), "2");
    }
    node.finalized.store(104, Ordering::Relaxed);
    follower::step(&h.app, &mut st).await.unwrap();
    let got = h.sink.deposits();
    assert_eq!(got.len(), 5);
    assert_eq!((got[4].block_num, got[4].amount_raw.as_str()), (104, "2"));
    assert_eq!(*h.cursor.value.lock().unwrap(), Some(104));

    // /watch/count and /status answer in the tron-indexer shape
    let c: serde_json::Value = reqwest::get(format!("{api}/watch/count?name=t")).await.unwrap().json().await.unwrap();
    assert_eq!((c["network"].as_str(), c["deposits"].as_u64()), (Some("ethereum"), Some(4)));
    let s: serde_json::Value = reqwest::get(format!("{api}/status")).await.unwrap().json().await.unwrap();
    assert_eq!(s["last_block"], 104);
    assert_eq!(s["rpc"][0]["endpoint"].as_str().unwrap(), url.trim_end_matches("/SECRETKEY123/"));
    assert!(!s.to_string().contains("SECRETKEY123"), "the RPC key never leaves the process");
}

#[tokio::test]
async fn a_failed_emit_keeps_the_range_and_retries_without_re_reading() {
    let (node, url) = serve(chain(), 103).await;
    let h = harness(&url, &[], &[w(0x11), w(0x22)], true);
    booted(&h.app, 99);
    let mut st = FollowerState::new(99);
    h.sink.fail_next.store(1, Ordering::Relaxed);

    follower::step(&h.app, &mut st).await.unwrap();
    assert!(h.sink.deposits().is_empty());
    assert!(h.cursor.saves.lock().unwrap().is_empty(), "the cursor never passes an undelivered deposit");
    assert_eq!(st.last, 99);
    assert_eq!(st.undelivered(), 2);

    follower::step(&h.app, &mut st).await.unwrap();
    assert_eq!(h.sink.deposits().len(), 2);
    assert_eq!(*h.cursor.value.lock().unwrap(), Some(103));
    assert_eq!(node.calls_of("eth_getLogs"), 1, "the range was read once");
    assert_eq!(node.calls_of("eth_getBlockByNumber"), 2 + 4, "two head polls, each block once");
}

#[tokio::test]
async fn a_refused_log_range_is_split() {
    let (node, url) = serve(chain(), 103).await;
    node.logs_limit.store(2, Ordering::Relaxed);
    let h = harness(&url, &[], &[w(0x11), w(0x22)], true);
    booted(&h.app, 99);
    let mut st = FollowerState::new(99);
    follower::step(&h.app, &mut st).await.unwrap();
    assert_eq!(h.sink.deposits().len(), 2);
    assert_eq!(node.calls_of("eth_getLogs"), 3, "100..103 refused, then 100..101 and 102..103");
    assert_eq!(st.last, 103);
}

#[tokio::test]
async fn max_range_bounds_each_read() {
    let (node, url) = serve(chain(), 103).await;
    let h = harness(&url, &[("EVM_MAX_RANGE", "3")], &[w(0x11), w(0x22)], true);
    booted(&h.app, 99);
    let mut st = FollowerState::new(99);
    follower::step(&h.app, &mut st).await.unwrap();
    assert_eq!(node.calls_of("eth_getLogs"), 2, "100..102, then 103");
    assert_eq!(*h.cursor.saves.lock().unwrap(), vec![102, 103]);
}

#[tokio::test]
async fn tokens_only_fetch_a_header_per_matched_block_and_no_receipts() {
    let (node, url) = serve(chain(), 103).await;
    let h = harness(&url, &[("EVM_NATIVE", "false")], &[w(0x11), w(0x22)], true);
    booted(&h.app, 99);
    let mut st = FollowerState::new(99);
    follower::step(&h.app, &mut st).await.unwrap();
    let got = h.sink.deposits();
    assert_eq!(got.len(), 1);
    assert_eq!((got[0].asset.as_str(), got[0].block_num), ("USDT", 101));
    assert_eq!(got[0].block_ts_ms, (1_700_000_000 + 101 * 12) * 1000);
    assert_eq!(node.calls_of("eth_getBlockByNumber"), 1 + 1, "the head, and block 101's header");
    assert_eq!(node.calls_of("eth_getTransactionReceipt"), 0);
}

#[tokio::test]
async fn a_tenant_that_did_not_load_holds_the_follower_within_the_window() {
    let (_node, url) = serve(chain(), 103).await;
    // nothing loaded yet (its database was down at boot); a window of 2 blocks
    let h = harness(&url, &[("EVM_RECENT_BLOCKS", "2")], &[], false);
    booted(&h.app, 99);
    let mut st = FollowerState::new(99);
    follower::step(&h.app, &mut st).await.unwrap();
    assert_eq!(st.last, 101, "boot cursor + the window");
    assert_eq!(*h.cursor.value.lock().unwrap(), Some(99), "the saved cursor stays at the boot cursor");
    assert!(h.app.paused().unwrap().contains("tenant `t`"));
    assert!(h.sink.deposits().is_empty());

    // its first load (what reload_tenant does): addresses in, back-fill the whole tenant, loaded
    h.app.matcher.load_deposits([[0x11u8; 20], [0x22u8; 20]].into_iter(), 0);
    assert_eq!(follower::backfill(&h.app, 0, Scope::Tenant), 3, "W1 twice (one reverted), W2 once");
    h.app.tenants[0].loaded.store(true, Ordering::Relaxed);
    eventually("the back-fill", || h.sink.deposits().len() == 2).await;

    follower::step(&h.app, &mut st).await.unwrap();
    assert_eq!(st.last, 103);
    assert!(h.app.paused().is_none());
    assert_eq!(*h.cursor.value.lock().unwrap(), Some(103));
    let got = h.sink.deposits();
    assert_eq!((got[0].block_num, got[1].block_num), (100, 101));
}

fn checksum(n: u8) -> String {
    evm::to_checksum(&[n; 20])
}

/// (block, asset, recipient byte) of every deposit emitted so far.
fn emitted(h: &Harness) -> Vec<(u64, String, String)> {
    h.sink.deposits().into_iter().map(|d| (d.block_num, d.asset, d.to_addr)).collect()
}

#[tokio::test]
async fn a_short_eth_get_logs_answer_is_completed_by_block_hash() {
    let (node, url) = serve(chain(), 103).await;
    // the node that answers the range is at block 102: it returns the logs it has, and no error
    node.logs_head.store(102, Ordering::Relaxed);
    let h = harness(&url, &[], &[w(0x11), w(0x22), w(0x33)], true);
    booted(&h.app, 99);
    let mut st = FollowerState::new(99);
    follower::step(&h.app, &mut st).await.unwrap();

    // W3's USDT in block 103 (after the answer's last log) is read by block hash, not skipped
    assert_eq!(
        emitted(&h),
        vec![(100, "ETH".into(), checksum(0x11)), (101, "USDT".into(), checksum(0x22)), (102, "ETH".into(), checksum(0x33)), (103, "USDT".into(), checksum(0x33))]
    );
    assert_eq!(node.calls_of("eth_getLogs"), 1);
    assert_eq!(node.calls_of("eth_getLogs(blockHash)"), 1, "only block 103 is after the answer's last log");
    assert_eq!(*h.cursor.value.lock().unwrap(), Some(103));
}

#[tokio::test]
async fn a_tail_the_bloom_rules_out_costs_nothing_and_a_false_positive_one_read() {
    let mut c = chain();
    // 104: no Transfer, but its bloom claims one (a false positive); 105: no Transfer at all
    c.block(104).block(105);
    c.bloom_false_positive.insert(104);
    let (node, url) = serve(c, 105).await;
    let h = harness(&url, &[], &[w(0x11), w(0x22)], true);
    booted(&h.app, 99);
    let mut st = FollowerState::new(99);
    follower::step(&h.app, &mut st).await.unwrap();
    assert_eq!(st.last, 105);
    assert_eq!(h.sink.deposits().len(), 2);
    assert_eq!(node.calls_of("eth_getLogs"), 1);
    assert_eq!(node.calls_of("eth_getLogs(blockHash)"), 1, "block 104 is read by hash (empty), block 105's bloom rules it out");
}

#[tokio::test]
async fn a_tail_that_cannot_be_proved_fails_the_read_and_backs_off() {
    let (node, url) = serve(chain(), 103).await;
    node.logs_head.store(102, Ordering::Relaxed);
    node.hash_logs_unknown.store(true, Ordering::Relaxed);
    let h = harness(&url, &[], &[w(0x11), w(0x22), w(0x33)], true);
    booted(&h.app, 99);
    let mut st = FollowerState::new(99);
    let poll = h.app.cfg.poll_interval;

    follower::step(&h.app, &mut st).await.unwrap();
    assert_eq!((st.last, st.failed_reads), (99, 1));
    assert!(h.sink.deposits().is_empty(), "nothing is delivered from a range that is not proved complete");
    assert!(h.cursor.saves.lock().unwrap().is_empty());
    assert_eq!(st.next_poll_in(poll), poll * 2);
    follower::step(&h.app, &mut st).await.unwrap();
    assert_eq!((st.last, st.failed_reads), (99, 2));
    assert_eq!(st.next_poll_in(poll), (poll * 4).min(READ_RETRY_MAX));

    // a node that has the block answers: the range is read whole, the pause is back to normal
    node.hash_logs_unknown.store(false, Ordering::Relaxed);
    follower::step(&h.app, &mut st).await.unwrap();
    assert_eq!((st.last, st.failed_reads), (103, 0));
    assert_eq!(st.next_poll_in(poll), poll);
    assert!(emitted(&h).contains(&(103, "USDT".into(), checksum(0x33))));
}

#[tokio::test]
async fn a_reorg_below_the_followed_head_goes_back_to_the_common_block() {
    let (node, url) = serve(chain(), 103).await;
    let h = harness(&url, &[], &[w(0x11), w(0x22), w(0x33)], true);
    booted(&h.app, 99);
    let mut st = FollowerState::new(99);
    follower::step(&h.app, &mut st).await.unwrap();
    assert_eq!((st.last, h.sink.deposits().len()), (103, 4));

    // blocks 102 and 103 are replaced (102' holds 7 USDT to W1 instead), 104 builds on 103'
    let s = w(0x55);
    let mut fork = MockChain::new(1);
    fork.block(99).block(100).block(101).fork_block(102, "b").fork_block(103, "b").block(104);
    fork.transfer(102, "x", USDT_ETH, &s, &w(0x11), "7");
    *node.chain.lock().unwrap() = fork;
    node.finalized.store(104, Ordering::Relaxed);

    follower::step(&h.app, &mut st).await.unwrap();
    assert_eq!(st.last, 101, "back to the newest block the node still has");
    assert_eq!(st.failed_reads, 1);
    assert_eq!(*h.cursor.value.lock().unwrap(), Some(101));
    assert_eq!(h.app.window.lock().unwrap().newest(), Some(101), "the orphaned blocks are forgotten: no back-fill finds them");

    follower::step(&h.app, &mut st).await.unwrap();
    assert_eq!((st.last, st.failed_reads), (104, 0));
    let got = h.sink.deposits();
    assert_eq!(got.len(), 5);
    assert_eq!((got[4].block_num, got[4].asset.as_str(), got[4].amount_raw.as_str()), (102, "USDT", "7"));
    assert_eq!(got[4].to_addr, checksum(0x11));
    assert_eq!(*h.cursor.value.lock().unwrap(), Some(104));
}

#[tokio::test]
async fn a_back_fill_in_flight_during_a_reorg_drops_the_orphaned_transfers() {
    let (node, url) = serve(chain(), 103).await;
    let h = harness(&url, &[], &[w(0x11), w(0x22)], true);
    booted(&h.app, 99);
    let mut st = FollowerState::new(99);
    follower::step(&h.app, &mut st).await.unwrap();
    assert_eq!(st.last, 103);

    // 102 and 103 are replaced; W3's ETH (102) and USDT (103) are not on the new chain
    let mut fork = MockChain::new(1);
    fork.block(99).block(100).block(101).fork_block(102, "b").fork_block(103, "b").block(104);
    *node.chain.lock().unwrap() = fork;
    node.finalized.store(104, Ordering::Relaxed);

    // W3 becomes watched just then: its back-fill starts from the window as it was
    h.app.matcher.load_deposits([[0x33u8; 20]].into_iter(), 0);
    assert_eq!(follower::backfill(&h.app, 0, Scope::Only([[0x33u8; 20]].into_iter().collect())), 2);
    // the follower finds the reorg and goes back to 101; the back-fill then drops both transfers
    follower::step(&h.app, &mut st).await.unwrap();
    assert_eq!(st.last, 101);
    follower::step(&h.app, &mut st).await.unwrap();
    assert_eq!(st.last, 104);
    tokio::time::sleep(Duration::from_millis(1_500)).await;
    assert_eq!(h.sink.deposits().len(), 2, "nothing emitted from the orphaned blocks");

    // the holds are released: the next range moves the saved cursor to the head
    node.chain.lock().unwrap().block(105);
    node.finalized.store(105, Ordering::Relaxed);
    follower::step(&h.app, &mut st).await.unwrap();
    assert_eq!(*h.cursor.value.lock().unwrap(), Some(105));
}

#[tokio::test]
async fn a_range_from_a_node_on_another_fork_is_retried_without_a_rewind() {
    let (node, url) = serve(chain(), 103).await;
    let h = harness(&url, &[], &[w(0x11), w(0x22)], true);
    booted(&h.app, 99);
    let mut st = FollowerState::new(99);
    follower::step(&h.app, &mut st).await.unwrap();
    assert_eq!(st.last, 103);

    // block 104 as served does not build on 103, but the node still has our 103
    {
        let mut c = node.chain.lock().unwrap();
        c.block(104);
        c.blocks.get_mut(&104).unwrap()["parentHash"] = serde_json::json!(block_hash(9_999));
    }
    node.finalized.store(104, Ordering::Relaxed);
    follower::step(&h.app, &mut st).await.unwrap();
    assert_eq!((st.last, st.failed_reads), (103, 1), "nothing is rewound");
    assert_eq!(h.app.window.lock().unwrap().newest(), Some(103), "a range that does not link never reaches the window");

    node.chain.lock().unwrap().block(104);
    follower::step(&h.app, &mut st).await.unwrap();
    assert_eq!((st.last, st.failed_reads), (104, 0));
}

#[tokio::test]
async fn a_restart_reads_the_boot_rewind_again_with_every_address_loaded() {
    let (node, url) = serve(chain(), 103).await;
    // The last run delivered everything through 103 and saved it. W3 was not watched then: its two
    // deposits (102, 103) were only in that run's window, which died with it. The cold load of
    // this run has W3.
    // one block per range, so the catch-up saves the cursor three times
    let h = harness(&url, &[("EVM_BOOT_REWIND", "3"), ("EVM_MAX_RANGE", "1")], &[w(0x11), w(0x22), w(0x33)], true);
    *h.cursor.value.lock().unwrap() = Some(103);
    let task = tokio::spawn(follower::run(h.app.clone()));
    eventually("blocks 101..=103 read again", || h.sink.deposits().len() == 3).await;
    // blocks 101..=103 again: W2's USDT (a duplicate the consumer dedupes) and W3's two deposits
    assert_eq!(
        emitted(&h),
        vec![(101, "USDT".into(), checksum(0x22)), (102, "ETH".into(), checksum(0x33)), (103, "USDT".into(), checksum(0x33))]
    );
    eventually("the follower back at the head", || h.app.last_block.load(Ordering::Relaxed) == 103).await;
    assert_eq!(h.app.boot_cursor.load(Ordering::Relaxed), 103);
    assert!(
        h.cursor.saves.lock().unwrap().iter().all(|&c| c >= 103),
        "the saved cursor never drops below the one it booted from (a restart during the catch-up rewinds from there again)"
    );
    task.abort();
    let _ = task.await;

    // a follower restarted inside the process keeps the window: it resumes at the saved cursor
    let head_polls = node.calls_of("eth_getBlockByNumber");
    let task = tokio::spawn(follower::run(h.app.clone()));
    eventually("the restarted follower's first head poll", || node.calls_of("eth_getBlockByNumber") > head_polls).await;
    tokio::time::sleep(Duration::from_millis(200)).await;
    task.abort();
    assert_eq!(h.sink.deposits().len(), 3, "nothing read again");
    assert_eq!(node.calls_of("eth_getBlockByNumber"), head_polls + 1, "only the head poll");
}

#[tokio::test]
async fn a_follower_restarted_during_the_boot_rewind_reads_the_rest_of_it() {
    let (_node, url) = serve(chain(), 103).await;
    let h = harness(&url, &[("EVM_BOOT_REWIND", "3"), ("EVM_POLL_MS", "100")], &[w(0x11), w(0x22), w(0x33)], true);
    // This process booted from the saved cursor 103 and resumed at 100; its follower died after
    // delivering block 101. The saved cursor stays at 103 (never below the boot cursor): the
    // restarted follower must go on from 101, or W3's deposits in 102 and 103 are never read again.
    *h.cursor.value.lock().unwrap() = Some(103);
    booted(&h.app, 103);
    h.app.last_block.store(101, Ordering::Relaxed);
    let task = tokio::spawn(follower::run(h.app.clone()));
    eventually("blocks 102..=103 read", || h.sink.deposits().len() == 2).await;
    task.abort();
    assert_eq!(emitted(&h), vec![(102, "ETH".into(), checksum(0x33)), (103, "USDT".into(), checksum(0x33))]);
    assert_eq!(h.app.last_block.load(Ordering::Relaxed), 103);
    assert_eq!(*h.cursor.value.lock().unwrap(), Some(103));
}

#[tokio::test]
async fn a_reorg_across_an_in_process_restart_is_still_found() {
    let (node, url) = serve(chain(), 103).await;
    let h = harness(&url, &[("EVM_POLL_MS", "100")], &[w(0x11), w(0x22), w(0x33)], true);
    booted(&h.app, 99);
    let mut st = FollowerState::new(99);
    follower::step(&h.app, &mut st).await.unwrap();
    assert_eq!((st.last, h.sink.deposits().len()), (103, 4));

    // the follower dies; meanwhile 102 and 103 are replaced (102' holds 7 USDT to W1)
    let s = w(0x55);
    let mut fork = MockChain::new(1);
    fork.block(99).block(100).block(101).fork_block(102, "b").fork_block(103, "b").block(104);
    fork.transfer(102, "x", USDT_ETH, &s, &w(0x11), "7");
    *node.chain.lock().unwrap() = fork;
    node.finalized.store(104, Ordering::Relaxed);

    // restarted inside the process, its first range must still build on block 103 as this run read
    // it: the reorg is found and 102' is read, instead of reading on from 104
    let task = tokio::spawn(follower::run(h.app.clone()));
    eventually("block 102' read", || h.sink.deposits().len() == 5).await;
    task.abort();
    assert_eq!(emitted(&h)[4], (102, "USDT".into(), checksum(0x11)));
}

#[tokio::test]
async fn a_tenant_that_loads_late_after_a_restart_still_finds_the_boot_rewind_in_the_window() {
    let mut c = chain();
    c.block(104).block(105).block(106);
    let (_node, url) = serve(c, 106).await;
    // A restart from the saved cursor 103 resumes at 100 (EVM_BOOT_REWIND=3); the window holds 3
    // blocks; the tenant's database is down, so none of its addresses are loaded.
    let h = harness(&url, &[("EVM_BOOT_REWIND", "3"), ("EVM_RECENT_BLOCKS", "3"), ("EVM_POLL_MS", "100")], &[], false);
    *h.cursor.value.lock().unwrap() = Some(103);
    let task = tokio::spawn(follower::run(h.app.clone()));
    eventually("the follower past the rewind's first block", || h.app.last_block.load(Ordering::Relaxed) >= 103).await;
    tokio::time::sleep(Duration::from_millis(300)).await;
    // it must not run further than the window reaches from where the rewind started: past 103 the
    // window would drop 101..=103, which the tenant's first load back-fills from
    assert_eq!(h.app.last_block.load(Ordering::Relaxed), 103, "the rewind's start (100) + the window (3)");
    assert!(h.app.paused().unwrap().contains("tenant `t`"));

    // its first load (what reload_tenant does): W2 and W3, then the whole tenant back-filled
    h.app.matcher.load_deposits([[0x22u8; 20], [0x33u8; 20]].into_iter(), 0);
    assert_eq!(follower::backfill(&h.app, 0, Scope::Tenant), 3, "W2 in 101, W3 in 102 and 103");
    h.app.tenants[0].loaded.store(true, Ordering::Relaxed);
    eventually("the back-fill", || h.sink.deposits().len() == 3).await;
    eventually("the follower at the head", || h.app.last_block.load(Ordering::Relaxed) == 106).await;
    task.abort();
    assert_eq!(
        emitted(&h),
        vec![(101, "USDT".into(), checksum(0x22)), (102, "ETH".into(), checksum(0x33)), (103, "USDT".into(), checksum(0x33))]
    );
    assert!(h.app.paused().is_none());
}

#[tokio::test]
async fn a_transfer_a_reorg_brings_back_under_another_log_index_is_named() {
    let (_logs_guard, logs) = capture_logs();
    let (node, url) = serve(chain(), 103).await;
    let h = harness(&url, &[], &[w(0x11), w(0x22), w(0x33)], true);
    booted(&h.app, 99);
    let mut st = FollowerState::new(99);
    follower::step(&h.app, &mut st).await.unwrap();
    // W3's USDT (tx "i") was emitted from block 103 as log index 0, its ETH (tx "h") from 102
    let first = h.sink.deposits();
    assert_eq!((first[3].block_num, first[3].log_index, first[3].txid.clone()), (103, 0, tx_hash("i")));

    // 102 and 103 are replaced: "h" is back in 102' as it was, "i" is back in 103' after another
    // transfer, so its log index is now 1
    let s = w(0x55);
    let mut fork = MockChain::new(1);
    fork.block(99).block(100).block(101).fork_block(102, "b").fork_block(103, "b").block(104);
    fork.native(102, "h", "0x2", &s, Some(&w(0x33)), "0x100000000000000000000000000000001", true);
    fork.transfer(103, "z", USDT_ETH, &s, &w(0x66), "5").transfer(103, "i", USDT_ETH, &s, &w(0x33), "f4240");
    *node.chain.lock().unwrap() = fork;
    node.finalized.store(104, Ordering::Relaxed);

    follower::step(&h.app, &mut st).await.unwrap();
    assert_eq!(st.last, 101);
    let reorg = logs.lines("ERROR", "REORG: blocks 102..=103");
    assert_eq!(reorg.len(), 1, "{}", logs.text());
    assert!(reorg[0].contains("another log index") && reorg[0].contains("twin"), "{}", reorg[0]);
    assert_eq!(logs.lines("ERROR", "read from orphaned block").len(), 2, "W3's two transfers are named for the ledger check");

    follower::step(&h.app, &mut st).await.unwrap();
    assert_eq!(st.last, 104);
    let got = h.sink.deposits();
    assert_eq!(got.len(), 6);
    assert_eq!((got[4].block_num, got[4].log_index, got[4].txid.clone()), (102, -1, tx_hash("h")));
    assert_eq!((got[5].block_num, got[5].log_index, got[5].txid.clone()), (103, 1, tx_hash("i")));
    // the re-emit under another log index is an ERROR naming both; the one under its old
    // identity (the consumer dedupes it) is not
    let reemit = logs.lines("ERROR", "re-emitting");
    assert_eq!(reemit.len(), 1, "{}", logs.text());
    assert!(reemit[0].contains(&tx_hash("i")) && reemit[0].contains("log index 1") && reemit[0].contains("log index 0"), "{}", reemit[0]);
    assert!(!logs.lines("ERROR", &tx_hash("h")).iter().any(|l| l.contains("re-emitting")));
}

#[tokio::test]
async fn failover_to_the_next_endpoint_and_back_to_the_preferred() {
    let (a, url_a) = serve(chain(), 103).await;
    let (b, url_b) = serve(chain(), 103).await;
    a.fail.store(true, Ordering::Relaxed);
    let p = RpcProvider::from_parts(&[url_a.clone(), url_b.clone()], 1, None, Duration::from_millis(250), Duration::from_secs(5), Arc::new(Stats::default())).unwrap();

    // A answers 500: the call is served by B
    assert_eq!(p.head(evm_indexer::config::Finality::Finalized).await.unwrap().number, 103);
    assert!(b.calls_of("eth_getBlockByNumber") >= 1);
    // while A cools down, calls go straight to B
    let a_calls = a.calls.lock().unwrap().len();
    p.header(100).await.unwrap();
    assert_eq!(a.calls.lock().unwrap().len(), a_calls);

    // A recovers: once its cooldown is over it is preferred again
    a.fail.store(false, Ordering::Relaxed);
    tokio::time::sleep(Duration::from_millis(700)).await;
    p.header(101).await.unwrap();
    assert!(a.calls_of("eth_getBlockByNumber") >= 1, "back on the preferred endpoint");

    // a 429 with Retry-After fails over too
    a.rate_limit.store(true, Ordering::Relaxed);
    let b_before = b.calls_of("eth_getBlockByNumber");
    p.header(102).await.unwrap();
    assert_eq!(b.calls_of("eth_getBlockByNumber"), b_before + 1);

    // every endpoint down: an error that names hosts only, never the key in the path
    b.fail.store(true, Ordering::Relaxed);
    let e = p.header(103).await.unwrap_err().to_string();
    assert!(!e.contains("SECRETKEY123"), "{e}");
}

#[tokio::test]
async fn an_endpoint_of_another_chain_refuses_the_start() {
    let (_bsc, url_bsc) = serve(MockChain::new(56), 1).await;
    let (_eth, url_eth) = serve(chain(), 103).await;
    let stats = || Arc::new(Stats::default());
    let p = RpcProvider::from_parts(std::slice::from_ref(&url_bsc), 1, None, Duration::from_millis(50), Duration::from_secs(5), stats()).unwrap();
    let e = p.verify_chain().await.unwrap_err().to_string();
    assert!(e.contains("refusing to start"), "{e}");
    // a wrong fallback refuses too: failing over to it would mix two chains
    let p = RpcProvider::from_parts(&[url_eth.clone(), url_bsc.clone()], 1, None, Duration::from_millis(50), Duration::from_secs(5), stats()).unwrap();
    assert!(p.verify_chain().await.is_err());
    // an endpoint that does not answer at boot is only checked before its first use
    let dead = "http://127.0.0.1:1/KEY/".to_string();
    let p = RpcProvider::from_parts(&[dead, url_eth], 1, None, Duration::from_millis(50), Duration::from_secs(5), stats()).unwrap();
    p.verify_chain().await.unwrap();
    assert_eq!(p.header(100).await.unwrap().number, 100);
}

#[tokio::test]
async fn registry_api_and_health() {
    let (_node, url) = serve(chain(), 103).await;
    let h = harness(&url, &[], &[w(0x11)], true);
    let api = serve_api(h.app.clone()).await;
    let http = reqwest::Client::new();

    // not following yet → 503 with the reason
    let r = http.get(format!("{api}/health")).send().await.unwrap();
    assert_eq!(r.status(), 503);
    let b: serde_json::Value = r.json().await.unwrap();
    assert_eq!((b["status"].as_str(), b["reason"].as_str()), (Some("unhealthy"), Some("follower stopped")));

    booted(&h.app, 99);
    let mut st = FollowerState::new(99);
    follower::step(&h.app, &mut st).await.unwrap();
    let r = http.get(format!("{api}/health")).send().await.unwrap();
    assert_eq!(r.status(), 200);
    let b: serde_json::Value = r.json().await.unwrap();
    assert_eq!((b["head_block"].as_u64(), b["last_block"].as_u64()), (Some(103), Some(103)));

    // legacy bulk: any case, invalid counted
    let b: serde_json::Value = http
        .post(format!("{api}/watch/bulk?tenant=t"))
        .json(&serde_json::json!({"addresses": [w(0x77), w(0x77).to_uppercase().replace("0X", "0x"), "TR7NHqjeKQxGTCi8q8ZY4pL8otSzgjLj6t"]}))
        .send()
        .await
        .unwrap()
        .json()
        .await
        .unwrap();
    assert_eq!((b["tenant"].as_str(), b["added"].as_u64(), b["invalid"].as_u64(), b["watched"].as_u64()), (Some("t"), Some(1), Some(1), Some(2)));

    // grouped push: service wallets
    let b: serde_json::Value = http
        .post(format!("{api}/watch?name=t"))
        .json(&serde_json::json!({"treasury": [w(0x88)], "gaswallet": [w(0x99)]}))
        .send()
        .await
        .unwrap()
        .json()
        .await
        .unwrap();
    assert_eq!(b["added"], serde_json::json!({"deposits": 0, "treasury": 1, "hotwallet": 0, "gaswallet": 1}));
    assert_eq!(b["counts"]["deposits"], 2);

    // unwatch in EIP-55 spelling
    let b: serde_json::Value = http
        .delete(format!("{api}/watch/{}?name=t", evm::to_checksum(&[0x77; 20])))
        .send()
        .await
        .unwrap()
        .json()
        .await
        .unwrap();
    assert_eq!(b["removed"], true);
    let r = http.delete(format!("{api}/watch/nope?name=t")).send().await.unwrap();
    assert_eq!(r.status(), 400);

    // an unknown tenant is refused
    let r = http.post(format!("{api}/watch?name=other")).json(&serde_json::json!({"deposits": [w(0x12)]})).send().await.unwrap();
    assert_eq!(r.status(), 400);
}

#[tokio::test]
async fn without_a_service_query_nothing_runs() {
    let (_node, url) = serve(chain(), 103).await;
    // the harness's tenant database is unreachable: a query would fail (after the pool's timeout)
    let h = harness(&url, &[("TENANT_0_SERVICE_SQL", "")], &[w(0x11)], true);
    assert_eq!(h.app.tenants[0].service_sql, None, "empty = unset");
    h.app.matcher.add_grouped([0x88; 20], 0, Group::Treasury);
    let (guard, logs) = capture_logs();
    let t0 = std::time::Instant::now();
    assert!(evm_indexer::reload_service(&h.app, 0).await.is_none());
    assert!(t0.elapsed() < Duration::from_secs(1), "no database round trip");
    drop(guard);
    assert!(!logs.text().contains("service wallet"), "{}", logs.text());
    assert_eq!((h.app.matcher.count_group(0, Group::Deposits), h.app.matcher.count_group(0, Group::Treasury)), (1, 1), "the groups are kept");
}

#[tokio::test]
async fn the_registry_needs_the_token_when_one_is_set() {
    let (_node, url) = serve(chain(), 103).await;
    let h = harness(&url, &[("INDEXER_ADMIN_TOKEN", "s3cret")], &[], true);
    let api = serve_api(h.app.clone()).await;
    let http = reqwest::Client::new();
    let r = http.get(format!("{api}/watch/count?name=t")).send().await.unwrap();
    assert_eq!(r.status(), 401);
    let r = http.get(format!("{api}/watch/count?name=t")).header("X-Indexer-Token", "s3cret").send().await.unwrap();
    assert_eq!(r.status(), 200);
}

fn sha256_hex(token: &str) -> String {
    use sha2::Digest;
    hex::encode(sha2::Sha256::digest(token.as_bytes()))
}

#[tokio::test]
async fn a_project_token_may_only_use_the_watch_routes_of_its_own_tenant() {
    let (_node, url) = serve(chain(), 103).await;
    let (ht, hu) = (sha256_hex("tok-t"), sha256_hex("tok-u"));
    let h = harness(
        &url,
        &[
            ("INDEXER_ADMIN_TOKEN", "s3cret"),
            ("TENANT_IDS", "0,1"),
            ("TENANT_0_TOKEN_SHA256", &ht),
            ("TENANT_1_NAME", "u"),
            ("TENANT_1_DATABASE_URL", "postgresql://u:p@127.0.0.1:1/db"),
            ("EVM_TENANT_1_TOKEN_SHA256", &hu),
        ],
        &[],
        true,
    );
    let api = serve_api(h.app.clone()).await;
    let http = reqwest::Client::new();
    let status = |r: reqwest::Response| r.status().as_u16();
    let tenant = |b: serde_json::Value| b["tenant"].as_str().map(str::to_string);

    // its own tenant, named or not, on all four /watch routes
    for q in ["", "?name=t", "?tenant=T"] {
        let r = http.post(format!("{api}/watch{q}")).header("X-Indexer-Token", "tok-t").json(&serde_json::json!({"deposits": [w(0x12)]})).send().await.unwrap();
        assert_eq!(r.status(), 200, "{q}");
        assert_eq!(tenant(r.json().await.unwrap()).as_deref(), Some("t"));
    }
    let r = http.post(format!("{api}/watch/bulk")).header("X-Indexer-Token", "tok-t").json(&serde_json::json!({"addresses": [w(0x13)]})).send().await.unwrap();
    assert_eq!(r.status(), 200);
    let b: serde_json::Value = http.get(format!("{api}/watch/count")).header("X-Indexer-Token", "tok-t").send().await.unwrap().json().await.unwrap();
    assert_eq!((b["tenant"].as_str(), b["deposits"].as_u64()), (Some("t"), Some(2)));
    let r = http.delete(format!("{api}/watch/{}", w(0x13))).header("X-Indexer-Token", "tok-t").send().await.unwrap();
    assert_eq!(r.status(), 200);
    // the other tenant's token is routed to the other tenant
    let b: serde_json::Value = http.get(format!("{api}/watch/count")).header("X-Indexer-Token", "tok-u").send().await.unwrap().json().await.unwrap();
    assert_eq!((b["tenant"].as_str(), b["deposits"].as_u64()), (Some("u"), Some(0)));

    // another tenant (or an unknown one) by ?name= / ?tenant=: 403, and nothing changed
    for q in ["?name=u", "?tenant=u", "?name=nope"] {
        let r = http.post(format!("{api}/watch{q}")).header("X-Indexer-Token", "tok-t").json(&serde_json::json!({"deposits": [w(0x14)]})).send().await.unwrap();
        assert_eq!(status(r), 403, "{q}");
        let r = http.get(format!("{api}/watch/count{q}")).header("X-Indexer-Token", "tok-t").send().await.unwrap();
        assert_eq!(status(r), 403, "{q}");
    }
    let r = http.post(format!("{api}/watch/bulk?name=u")).header("X-Indexer-Token", "tok-t").json(&serde_json::json!({"addresses": [w(0x14)]})).send().await.unwrap();
    assert_eq!(r.status(), 403);
    let r = http.delete(format!("{api}/watch/{}?tenant=u", w(0x12))).header("X-Indexer-Token", "tok-t").send().await.unwrap();
    assert_eq!(r.status(), 403);
    assert_eq!(h.app.matcher.len(), 1, "only W12 is watched");

    // any other route: 403
    let r = http.get(format!("{api}/status")).header("X-Indexer-Token", "tok-t").send().await.unwrap();
    assert_eq!(r.status(), 403);
    let r = http.get(format!("{api}/health")).header("X-Indexer-Token", "tok-u").send().await.unwrap();
    assert_eq!(r.status(), 403);
    let r = http.post(format!("{api}/reload")).header("X-Indexer-Token", "tok-t").send().await.unwrap();
    assert_eq!(r.status(), 403);

    // the admin token is unchanged: any tenant, every route; a wrong token is still 401
    let b: serde_json::Value = http.get(format!("{api}/watch/count?name=u")).header("X-Indexer-Token", "s3cret").send().await.unwrap().json().await.unwrap();
    assert_eq!(b["tenant"].as_str(), Some("u"));
    let b: serde_json::Value = http.get(format!("{api}/watch/count")).header("X-Indexer-Token", "s3cret").send().await.unwrap().json().await.unwrap();
    assert_eq!(b["tenant"].as_str(), Some("t"), "the default tenant");
    let r = http.get(format!("{api}/status")).header("X-Indexer-Token", "s3cret").send().await.unwrap();
    assert_eq!(r.status(), 200);
    let r = http.get(format!("{api}/watch/count")).header("X-Indexer-Token", sha256_hex("tok-t")).send().await.unwrap();
    assert_eq!(r.status(), 401, "the hash is not the token");
    let r = http.get(format!("{api}/watch/count")).send().await.unwrap();
    assert_eq!(r.status(), 401);
    // /status without a token stays open, as before
    let r = http.get(format!("{api}/status")).send().await.unwrap();
    assert_eq!(r.status(), 200);
}
