//! Balances mode against the mock JSON-RPC node: a deposit found by bisection and emitted once (and
//! not again after a restart, nor after one that outlasted the window), two deposits and a sweep in
//! one interval, an internal transfer (alert, nothing emitted), the full-block fallback when the
//! node has no state (and the alert when the interval is too long for it), the look-back of a newly
//! watched address, a failed emit that holds the baseline, a batch the node refuses, a node that
//! ignores the state override, the follower reading no full block, and `/health`.

mod common;

use std::sync::atomic::Ordering;
use std::sync::Arc;

use common::*;
use evm_indexer::balances::{self, Base, RoundReport, ScanState, FALLBACK_MAX_BLOCKS};
use evm_indexer::balstore::{BalanceStore, MemBalanceStore, Stored};
use evm_indexer::evm;
use evm_indexer::follower::{self, FollowerState};

const ONE_ETH: &str = "0xde0b6b3a7640000";

fn w(n: u8) -> String {
    addr(n)
}

fn a(n: u8) -> [u8; 20] {
    [n; 20]
}

fn u(n: u128) -> [u8; 32] {
    let mut v = [0u8; 32];
    v[16..].copy_from_slice(&n.to_be_bytes());
    v
}

/// Empty blocks 1..=to.
fn chain_to(to: u64) -> MockChain {
    let mut c = MockChain::new(1);
    for n in 1..=to {
        c.block(n);
    }
    c
}

/// Balances mode on the mock (ethereum id 1), a 50-block look-back window.
const BAL: &[(&str, &str)] = &[("EVM_NATIVE_MODE", "balances"), ("EVM_RECENT_BLOCKS", "50")];

/// One round at the node's current finalized head (the cached head is dropped first).
async fn round(h: &Harness, st: &mut ScanState) -> RoundReport {
    h.app.head_polled_at_ms.store(0, Ordering::Relaxed);
    balances::round(&h.app, st).await.expect("round")
}

fn emitted(h: &Harness) -> Vec<(u64, String, String)> {
    h.sink.deposits().into_iter().map(|d| (d.block_num, d.to_addr, d.amount_raw)).collect()
}

fn cs(n: u8) -> String {
    evm::to_checksum(&a(n))
}

#[tokio::test]
async fn a_deposit_is_found_by_bisection_emitted_once_and_not_again_after_a_restart() {
    let (node, url) = serve(chain_to(320), 100).await;
    let store = Arc::new(MemBalanceStore::default());
    let h = harness_with_store(&url, BAL, &[w(0x11), w(0x22)], true, store.clone());
    let mut st = ScanState::restore(&h.app).await.unwrap();

    // first round: both addresses read zero, which is their baseline
    let r = round(&h, &mut st).await;
    assert_eq!((r.block, r.addresses, r.changed), (Some(100), 2, 0));
    assert_eq!((node.calls_of("eth_call"), node.calls_of("eth_getBalance")), (1, 0));

    // 1 ETH to W1 in block 137; the next round reads at 170
    node.chain.lock().unwrap().native(137, "dep", "0x2", &w(0x55), Some(&w(0x11)), ONE_ETH, true);
    node.finalized.store(170, Ordering::Relaxed);
    let r = round(&h, &mut st).await;
    assert_eq!((r.block, r.changed, r.deposits), (Some(170), 1, 1));
    let got = h.sink.deposits();
    assert_eq!(got.len(), 1);
    let d = &got[0];
    assert_eq!((d.network.as_str(), d.asset.as_str(), d.contract.as_deref(), d.decimals), ("ethereum", "ETH", None, 18));
    assert_eq!((d.txid.clone(), d.log_index, d.block_num), (tx_hash("dep"), -1, 137));
    assert_eq!((d.to_addr.clone(), d.from_addr.clone()), (cs(0x11), Some(cs(0x55))));
    assert_eq!(d.amount_raw, "1000000000000000000");
    assert_eq!(d.block_ts_ms, (1_700_000_000 + 137 * 12) * 1000);
    assert_eq!(d.confirmations, 170 - 137);
    assert_eq!(h.sink.got.lock().unwrap()[0].0, "ethereum:deposits:t");
    // ≈ log2(70) balance calls, one block read whole, one receipt
    let bisect = node.calls_of("eth_getBalance");
    assert!((5..=7).contains(&bisect), "{bisect} eth_getBalance calls");
    assert_eq!(*node.full_blocks.lock().unwrap(), vec![137]);
    assert_eq!(node.calls_of("eth_getTransactionReceipt"), 1);
    assert_eq!(st.base[&a(0x11)], Base { bal: u(1_000_000_000_000_000_000), at: 170 });

    // the head has not moved: nothing read; then one more block with nothing new
    assert_eq!(round(&h, &mut st).await, RoundReport::default());
    node.finalized.store(171, Ordering::Relaxed);
    let r = round(&h, &mut st).await;
    assert_eq!((r.changed, r.deposits), (0, 0));
    assert_eq!(h.sink.deposits().len(), 1);

    // only the non-zero baseline is stored, with the round block
    let snap = store.load().await.unwrap().unwrap();
    assert_eq!(snap.round, 171);
    assert_eq!(snap.entries, vec![Stored { addr: a(0x11), bal: u(1_000_000_000_000_000_000), at: None }]);

    // --- a restart: the baselines come back, nothing is emitted or searched again ---
    let h2 = harness_with_store(&url, BAL, &[w(0x11), w(0x22)], true, store.clone());
    let mut st2 = ScanState::restore(&h2.app).await.unwrap();
    assert_eq!(st2.round, Some(171));
    let calls = node.calls_of("eth_getBalance");
    node.finalized.store(172, Ordering::Relaxed);
    let r = round(&h2, &mut st2).await;
    assert_eq!((r.changed, r.deposits), (0, 0));
    assert!(h2.sink.deposits().is_empty(), "a restart does not re-emit");
    assert_eq!(node.calls_of("eth_getBalance"), calls);

    // --- a restart after a downtime longer than the window: W2 (zero, so not stored) received
    // a deposit in block 200 while the indexer was down; the head is at 320 (window start 270) ---
    node.chain.lock().unwrap().native(200, "down", "0x2", &w(0x55), Some(&w(0x22)), "0x5", true);
    node.finalized.store(320, Ordering::Relaxed);
    let h3 = harness_with_store(&url, BAL, &[w(0x11), w(0x22)], true, store.clone());
    let mut st3 = ScanState::restore(&h3.app).await.unwrap();
    assert_eq!(st3.round, Some(172));
    let r = round(&h3, &mut st3).await;
    assert_eq!((r.changed, r.deposits), (1, 1), "searched back from the last saved round, not only the window");
    assert_eq!(emitted(&h3), vec![(200, cs(0x22), "5".to_string())]);
}

#[tokio::test]
async fn two_deposits_and_a_sweep_in_one_interval() {
    let (node, url) = serve(chain_to(200), 100).await;
    let h = harness(&url, BAL, &[w(0x11)], true);
    let mut st = ScanState::new(h.app.cfg.balance_batch);
    round(&h, &mut st).await;
    {
        let mut c = node.chain.lock().unwrap();
        c.native(120, "d1", "0x2", &w(0x55), Some(&w(0x11)), "0x6f05b59d3b20000", true); // 0.5 ETH
        c.native(150, "d2", "0x0", &w(0x55), Some(&w(0x11)), "0x429d069189e0000", true); // 0.3 ETH
        c.native(160, "sweep", "0x2", &w(0x11), Some(&w(0x99)), "0x2c68af0bb140000", true); // 0.2 ETH out
        c.native(165, "rev", "0x2", &w(0x55), Some(&w(0x11)), "0x1", false); // reverted: moves nothing
    }
    node.finalized.store(170, Ordering::Relaxed);
    let r = round(&h, &mut st).await;
    assert_eq!((r.changed, r.deposits, r.failed), (1, 2, 0));
    assert_eq!(emitted(&h), vec![(120, cs(0x11), "500000000000000000".to_string()), (150, cs(0x11), "300000000000000000".to_string())]);
    assert_eq!(*node.full_blocks.lock().unwrap(), vec![120, 150, 160], "the sweep's block is read to account it");
    assert_eq!(h.app.stats.bal_alerts_total.load(Ordering::Relaxed), 0, "the sweep and its fee are explained");
    let want = 600_000_000_000_000_000u128 - FEE as u128;
    assert_eq!(st.base[&a(0x11)], Base { bal: u(want), at: 170 });
}

#[tokio::test]
async fn an_internal_transfer_raises_an_alert_and_is_not_emitted() {
    let (_logs_guard, logs) = capture_logs();
    let (node, url) = serve(chain_to(200), 100).await;
    let h = harness(&url, BAL, &[w(0x11)], true);
    let mut st = ScanState::new(h.app.cfg.balance_batch);
    round(&h, &mut st).await;
    {
        let mut c = node.chain.lock().unwrap();
        // 140: a contract call to W1 with no value that pays it 5000 wei internally
        c.native(140, "call", "0x2", &w(0x55), Some(&w(0x11)), "0x0", true).internal(140, &w(0x11), 5_000);
        // 150: a real deposit of 7000 wei, and 3000 more internally in the same block
        c.native(150, "dep", "0x2", &w(0x55), Some(&w(0x11)), "0x1b58", true).internal(150, &w(0x11), 3_000);
    }
    node.finalized.store(170, Ordering::Relaxed);
    let r = round(&h, &mut st).await;
    assert_eq!((r.deposits, r.failed), (1, 0));
    assert_eq!(emitted(&h), vec![(150, cs(0x11), "7000".to_string())], "only the top-level transfer is a deposit");
    assert_eq!(h.app.stats.bal_alerts_total.load(Ordering::Relaxed), 2);
    let alerts: Vec<(String, String, u64, u64)> = h.app.bal_alerts.lock().unwrap().iter().map(|a| (a.kind.to_string(), a.amount_raw.clone(), a.from_block, a.to_block)).collect();
    assert_eq!(alerts, vec![("internal_transfer".into(), "5000".into(), 140, 140), ("internal_transfer".into(), "3000".into(), 150, 150)]);
    let lines = logs.lines("ERROR", "BALANCE ALERT");
    assert_eq!(lines.len(), 2, "{}", logs.text());
    assert!(lines[0].contains(&cs(0x11)) && lines[0].contains("5000") && lines[0].contains("credit by hand"), "{}", lines[0]);
    // the baseline moves on: the alert is the operator's, not retried every round
    assert_eq!(st.base[&a(0x11)].at, 170);
}

#[tokio::test]
async fn without_state_the_interval_is_read_block_by_block() {
    let (node, url) = serve(chain_to(200), 100).await;
    let h = harness(&url, BAL, &[w(0x11)], true);
    let mut st = ScanState::new(h.app.cfg.balance_batch);
    round(&h, &mut st).await;
    node.chain.lock().unwrap().native(137, "dep", "0x2", &w(0x55), Some(&w(0x11)), ONE_ETH, true);
    // the node keeps the state of blocks 165 and later only
    node.state_from.store(165, Ordering::Relaxed);
    node.finalized.store(170, Ordering::Relaxed);
    let r = round(&h, &mut st).await;
    assert_eq!((r.deposits, r.failed), (1, 0));
    assert_eq!(emitted(&h), vec![(137, cs(0x11), "1000000000000000000".to_string())]);
    let mut read = node.full_blocks.lock().unwrap().clone();
    read.sort_unstable();
    assert_eq!(read, (101..=170).collect::<Vec<_>>(), "blocks 101..=170 read whole, once each");
    assert_eq!(node.calls_of("eth_getBalance"), 1, "the first bisection step said: no state");
}

#[tokio::test]
async fn an_interval_too_long_to_read_whole_is_an_alert() {
    let to = 100 + FALLBACK_MAX_BLOCKS + 200;
    let (node, url) = serve(chain_to(to), 100).await;
    let h = harness(&url, BAL, &[w(0x11)], true);
    let mut st = ScanState::new(h.app.cfg.balance_batch);
    round(&h, &mut st).await;
    node.chain.lock().unwrap().native(500, "dep", "0x2", &w(0x55), Some(&w(0x11)), ONE_ETH, true);
    node.state_from.store(to - 50, Ordering::Relaxed);
    node.finalized.store(to, Ordering::Relaxed);
    let r = round(&h, &mut st).await;
    assert_eq!((r.deposits, r.failed), (0, 0));
    assert!(h.sink.deposits().is_empty());
    let al = h.app.bal_alerts.lock().unwrap().clone();
    assert_eq!(al.len(), 1);
    assert_eq!((al[0].kind, al[0].amount_raw.as_str(), al[0].from_block, al[0].to_block), ("not_located", "1000000000000000000", 101, to));
    assert!(node.full_blocks.lock().unwrap().is_empty(), "nothing read beyond the bound");
}

#[tokio::test]
async fn a_newly_watched_address_is_searched_back_over_the_window() {
    let (node, url) = serve(chain_to(200), 100).await;
    let h = harness(&url, BAL, &[w(0x11)], true);
    let mut st = ScanState::new(h.app.cfg.balance_batch);
    round(&h, &mut st).await;
    {
        let mut c = node.chain.lock().unwrap();
        // W2 is paid in block 130, before it is watched; W3 in block 110, before the window
        c.native(130, "w2", "0x2", &w(0x55), Some(&w(0x22)), "0x64", true);
        c.native(110, "w3", "0x2", &w(0x55), Some(&w(0x33)), "0x65", true);
    }
    node.finalized.store(170, Ordering::Relaxed);
    round(&h, &mut st).await;
    assert!(h.sink.deposits().is_empty(), "not watched yet");

    // both become watched (a /watch push); the next round reads them for the first time at 171:
    // the look-back starts at 171 − 50 = 121
    h.app.matcher.load_deposits([a(0x22), a(0x33)].into_iter(), 0);
    node.finalized.store(171, Ordering::Relaxed);
    let r = round(&h, &mut st).await;
    assert_eq!((r.changed, r.deposits), (2, 1));
    assert_eq!(emitted(&h), vec![(130, cs(0x22), "100".to_string())]);
    // W3's balance was already there when the window starts: its baseline, nothing emitted
    assert_eq!(st.base[&a(0x33)], Base { bal: u(101), at: 171 });
}

#[tokio::test]
async fn a_failed_emit_holds_the_baseline_until_the_deposit_is_delivered() {
    let (node, url) = serve(chain_to(200), 100).await;
    let store = Arc::new(MemBalanceStore::default());
    let h = harness_with_store(&url, BAL, &[w(0x11)], true, store.clone());
    let mut st = ScanState::new(h.app.cfg.balance_batch);
    round(&h, &mut st).await;
    node.chain.lock().unwrap().native(137, "dep", "0x2", &w(0x55), Some(&w(0x11)), ONE_ETH, true);
    node.finalized.store(170, Ordering::Relaxed);
    h.sink.fail_next.store(1, Ordering::Relaxed);
    let r = round(&h, &mut st).await;
    assert_eq!((r.deposits, r.failed), (0, 1));
    assert!(h.sink.deposits().is_empty());
    assert_eq!(st.base[&a(0x11)], Base { bal: u(0), at: 100 }, "the baseline stays below the undelivered deposit");
    assert!(st.held.contains(&a(0x11)));
    // stored with its own block, so a restart searches the interval again
    let snap = store.load().await.unwrap().unwrap();
    assert_eq!((snap.round, snap.entries.clone()), (170, vec![Stored { addr: a(0x11), bal: u(0), at: Some(100) }]));

    node.finalized.store(171, Ordering::Relaxed);
    let r = round(&h, &mut st).await;
    assert_eq!((r.deposits, r.failed), (1, 0));
    assert_eq!(emitted(&h), vec![(137, cs(0x11), "1000000000000000000".to_string())]);
    assert!(st.held.is_empty());
    let snap = store.load().await.unwrap().unwrap();
    assert_eq!(snap.entries, vec![Stored { addr: a(0x11), bal: u(1_000_000_000_000_000_000), at: None }]);
}

#[tokio::test]
async fn a_refused_batch_is_halved_and_the_smaller_size_kept() {
    let (node, url) = serve(chain_to(200), 100).await;
    node.chain.lock().unwrap().native(80, "dep", "0x2", &w(0x55), Some(&w(0x13)), "0x2a", true);
    node.call_max.store(2, Ordering::Relaxed);
    let watched: Vec<String> = (0x11..=0x15).map(w).collect();
    let h = harness(&url, &[("EVM_NATIVE_MODE", "balances"), ("EVM_RECENT_BLOCKS", "50"), ("EVM_BALANCE_BATCH", "10")], &watched, true);
    let mut st = ScanState::new(h.app.cfg.balance_batch);
    let r = round(&h, &mut st).await;
    assert_eq!((r.addresses, r.deposits), (5, 1));
    assert_eq!(emitted(&h), vec![(80, cs(0x13), "42".to_string())]);
    assert_eq!(st.batch, 2, "the size the node served");
    // 5 refused → 2 + 3; 3 refused → 1 + 2
    assert_eq!(node.calls_of("eth_call"), 5);
    node.finalized.store(101, Ordering::Relaxed);
    round(&h, &mut st).await;
    assert_eq!(node.calls_of("eth_call"), 5 + 3, "2 + 2 + 1 from now on");
}

#[tokio::test]
async fn a_node_that_ignores_the_state_override_is_failed_over() {
    let (bad, url_bad) = serve(chain_to(200), 100).await;
    let (good, url_good) = serve(chain_to(200), 100).await;
    bad.no_override.store(true, Ordering::Relaxed);
    good.chain.lock().unwrap().native(90, "dep", "0x2", &w(0x55), Some(&w(0x11)), "0x7", true);
    bad.chain.lock().unwrap().native(90, "dep", "0x2", &w(0x55), Some(&w(0x11)), "0x7", true);
    let urls = format!("{url_bad},{url_good}");
    let h = harness(&url_bad, &[("EVM_NATIVE_MODE", "balances"), ("EVM_RECENT_BLOCKS", "50"), ("EVM_RPC_URLS", &urls)], &[w(0x11)], true);
    let mut st = ScanState::new(h.app.cfg.balance_batch);
    let r = round(&h, &mut st).await;
    assert_eq!(r.deposits, 1);
    assert_eq!((bad.calls_of("eth_call"), good.calls_of("eth_call")), (1, 1), "the empty answer is refused, the next endpoint serves");
    assert_eq!(st.base[&a(0x11)].bal, u(7));
}

#[tokio::test]
async fn in_balances_mode_the_follower_reads_no_full_block() {
    let mut c = chain_to(103);
    c.native(100, "eth", "0x2", &w(0x55), Some(&w(0x11)), ONE_ETH, true);
    c.transfer(101, "usdt", USDT_ETH, &w(0x55), &w(0x22), "f4240");
    let (node, url) = serve(c, 103).await;
    let h = harness(&url, BAL, &[w(0x11), w(0x22)], true);
    booted(&h.app, 99);
    let mut fst = FollowerState::new(99);
    follower::step(&h.app, &mut fst).await.unwrap();
    assert_eq!(fst.last, 103);
    assert_eq!(emitted(&h), vec![(101, cs(0x22), "1000000".to_string())], "tokens as before; no native from the follower");
    assert!(node.full_blocks.lock().unwrap().is_empty(), "no eth_getBlockByNumber(n, true) in balances mode");
    assert_eq!(node.calls_of("eth_getLogs"), 1);

    // the balance round finds the ETH (a first read: look-back from 103 − 50)
    let mut st = ScanState::new(h.app.cfg.balance_batch);
    let r = round(&h, &mut st).await;
    assert_eq!(r.deposits, 1);
    let got = h.sink.deposits();
    assert_eq!((got[1].asset.as_str(), got[1].block_num, got[1].log_index, got[1].txid.clone()), ("ETH", 100, -1, tx_hash("eth")));
    assert_eq!(*node.full_blocks.lock().unwrap(), vec![100]);
}

#[tokio::test]
async fn health_fails_when_balance_rounds_stop() {
    let (_node, url) = serve(chain_to(103), 103).await;
    let h = harness(&url, BAL, &[w(0x11)], true);
    let api = serve_api(h.app.clone()).await;
    booted(&h.app, 99);
    let mut fst = FollowerState::new(99);
    follower::step(&h.app, &mut fst).await.unwrap();
    let http = reqwest::Client::new();
    let get = || async { http.get(format!("{api}/health")).send().await.unwrap() };

    let r = get().await;
    assert_eq!(r.status(), 503);
    let b: serde_json::Value = r.json().await.unwrap();
    assert_eq!(b["reason"], "balance scanner not started");

    // started 200 s ago (stale after 5 × 30 s), never a round: unhealthy
    let now = evm_indexer::now_ms();
    h.app.bal_started_ms.store(now - 200_000, Ordering::Relaxed);
    let b: serde_json::Value = get().await.json().await.unwrap();
    assert!(b["reason"].as_str().unwrap().contains("no balance round has succeeded"), "{b}");

    // a round succeeds: healthy
    let mut st = ScanState::new(h.app.cfg.balance_batch);
    round(&h, &mut st).await;
    h.app.bal_last_ok_ms.store(evm_indexer::now_ms(), Ordering::Relaxed);
    assert_eq!(get().await.status(), 200);

    let s: serde_json::Value = http.get(format!("{api}/status")).send().await.unwrap().json().await.unwrap();
    assert_eq!(s["native_mode"], "balances");
    assert_eq!(s["balances"]["scan_secs"], 30);
    assert!(s["rpc_calls"]["eth_call"].as_u64().unwrap() >= 1);
}

#[tokio::test]
async fn a_pruned_node_shortens_the_look_back_and_after_a_restore_that_is_an_alert() {
    let (node, url) = serve(chain_to(450), 300).await;
    let store = Arc::new(MemBalanceStore::default());
    let extra = [("EVM_NATIVE_MODE", "balances"), ("EVM_RECENT_BLOCKS", "150")];
    // W1 holds dust from block 120; the node keeps state from block 180 only
    node.chain.lock().unwrap().native(120, "dust", "0x2", &w(0x55), Some(&w(0x11)), "0x9", true);
    node.state_from.store(180, Ordering::Relaxed);
    let h = harness_with_store(&url, &extra, &[w(0x11), w(0x22)], true, store.clone());
    let mut st = ScanState::restore(&h.app).await.unwrap();
    // first boot: the window starts at 150 (no state), searched from 300 − 100 = 200 instead,
    // where W1 already holds its dust: that is its baseline, no alert
    let r = round(&h, &mut st).await;
    assert_eq!((r.changed, r.deposits, r.failed), (1, 0, 0));
    assert_eq!(h.app.stats.bal_alerts_total.load(Ordering::Relaxed), 0);
    assert_eq!(st.base[&a(0x11)], Base { bal: u(9), at: 300 });

    // down from 300 to 450; W2 (zero, so not stored) is paid in block 330, and the node now keeps
    // state from block 340: after the restore W2 is searched from the saved round (300), which has
    // no state; from 450 − 100 = 350 it already holds the deposit — an alert, not a silent baseline
    node.chain.lock().unwrap().native(330, "down", "0x2", &w(0x55), Some(&w(0x22)), "0x5", true);
    node.state_from.store(340, Ordering::Relaxed);
    node.finalized.store(450, Ordering::Relaxed);
    let h2 = harness_with_store(&url, &extra, &[w(0x11), w(0x22)], true, store.clone());
    let mut st2 = ScanState::restore(&h2.app).await.unwrap();
    let r = round(&h2, &mut st2).await;
    assert_eq!((r.changed, r.deposits), (1, 0));
    assert!(h2.sink.deposits().is_empty());
    let al = h2.app.bal_alerts.lock().unwrap().clone();
    assert_eq!(al.len(), 1);
    assert_eq!((al[0].kind, al[0].address.clone(), al[0].amount_raw.as_str(), al[0].from_block, al[0].to_block), ("not_located", cs(0x22), "5", 301, 350));
}

#[tokio::test]
async fn an_endpoint_without_the_state_hands_the_bisection_to_one_that_has_it() {
    let (pruned, url_pruned) = serve(chain_to(200), 100).await;
    let (archive, url_archive) = serve(chain_to(200), 100).await;
    let urls = format!("{url_pruned},{url_archive}");
    let h = harness(&url_pruned, &[("EVM_NATIVE_MODE", "balances"), ("EVM_RECENT_BLOCKS", "50"), ("EVM_RPC_URLS", &urls)], &[w(0x11)], true);
    let mut st = ScanState::new(h.app.cfg.balance_batch);
    round(&h, &mut st).await;
    for n in [&pruned, &archive] {
        n.chain.lock().unwrap().native(137, "dep", "0x2", &w(0x55), Some(&w(0x11)), ONE_ETH, true);
        n.finalized.store(170, Ordering::Relaxed);
    }
    // the preferred endpoint keeps the state of the latest few blocks only (as publicnode)
    pruned.state_from.store(168, Ordering::Relaxed);
    let r = round(&h, &mut st).await;
    assert_eq!((r.deposits, r.failed), (1, 0));
    assert_eq!(emitted(&h), vec![(137, cs(0x11), "1000000000000000000".to_string())]);
    let (p, a) = (pruned.calls_of("eth_getBalance"), archive.calls_of("eth_getBalance"));
    assert!(p >= 1 && a >= 5, "each bisection step tried the preferred endpoint, then the archive one ({p}, {a})");
    let full: usize = pruned.full_blocks.lock().unwrap().len() + archive.full_blocks.lock().unwrap().len();
    assert_eq!(full, 1, "bisected, not read block by block");
}

#[tokio::test]
async fn a_node_without_any_history_takes_a_new_balance_as_its_baseline() {
    let (node, url) = serve(chain_to(200), 100).await;
    node.chain.lock().unwrap().native(90, "dust", "0x2", &w(0x55), Some(&w(0x11)), "0x9", true);
    node.state_from.store(100, Ordering::Relaxed);
    let h = harness(&url, BAL, &[w(0x11)], true);
    let mut st = ScanState::new(h.app.cfg.balance_batch);
    let r = round(&h, &mut st).await;
    assert_eq!((r.changed, r.deposits, r.failed), (1, 0, 0), "no retry loop: the read balance is the baseline");
    assert_eq!(st.base[&a(0x11)], Base { bal: u(9), at: 100 });
    assert_eq!(h.app.stats.bal_alerts_total.load(Ordering::Relaxed), 0, "a first boot: dust, not an alert");
    // later deposits are found as usual (by reading the interval's blocks, the node has no state)
    node.chain.lock().unwrap().native(130, "dep", "0x2", &w(0x55), Some(&w(0x11)), "0x10", true);
    node.state_from.store(140, Ordering::Relaxed);
    node.finalized.store(140, Ordering::Relaxed);
    let r = round(&h, &mut st).await;
    assert_eq!((r.changed, r.deposits), (1, 1));
    assert_eq!(emitted(&h), vec![(130, cs(0x11), "16".to_string())]);
}
