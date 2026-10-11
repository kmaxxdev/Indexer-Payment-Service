//! The chain follower. Polls the head, processes blocks up to `head - confirmations`
//! (finalized — no reorgs below TRON solidification), matches transfers against the
//! watched set, emits deposits to each owning tenant's stream, and advances the cursor.
//! Blocks are fetched with bounded concurrency but processed/committed strictly in order.
//!
//! One follower serves every tenant: a matched transfer's `to` address yields the owner
//! bitmask, and the deposit is emitted once per owning tenant (normally exactly one).

use std::collections::HashSet;
use std::sync::atomic::Ordering;
use std::sync::Arc;
use std::time::Duration;

use num_traits::Zero;

use crate::deposit::{self, Deposit};
use crate::provider::Lane;
use crate::supervise::{retry_forever, Backoff};
use crate::tron::Addr20;
use crate::{emit, state, tron, App};

/// Resolve the starting cursor (kept in Redis — Postgres is read-only here): the saved one, or
/// on a first run a block near the head (saved right away).
async fn resolve_cursor(app: &App, network: &str) -> anyhow::Result<u64> {
    if let Some(n) = state::load_cursor(&app.redis, network).await? {
        return Ok(n);
    }
    let head = app.provider.get_now_block().await?.number;
    let start = app
        .cfg
        .start_block
        .unwrap_or_else(|| head.saturating_sub(app.cfg.confirmations));
    let init = start.saturating_sub(1);
    state::save_cursor(&app.redis, network, init).await?;
    tracing::info!(start = init + 1, head, "first run — starting near head");
    Ok(init)
}

/// The follower loop. Runs under `supervise::supervise` (lib.rs), which restarts it if it ever
/// ends; the startup steps retry with backoff forever instead of ending it, and the liveness
/// stamps on `App` let `/health` fail while it is not following.
pub async fn run(app: Arc<App>) -> anyhow::Result<()> {
    let network = app.cfg.network.clone();
    app.follower_phase.store(crate::PHASE_STARTING, Ordering::Relaxed);

    let mut last: u64 = retry_forever(
        "follower: resolve cursor",
        Backoff::new(Duration::from_secs(1), Duration::from_secs(60)),
        || resolve_cursor(&app, &network),
    )
    .await;
    app.last_block.store(last, Ordering::Relaxed);
    // Record the resume point so a tenant whose DB was down at boot can be backfilled from
    // here (the whole gap since boot) once it first loads, instead of only the recent window.
    // Only the FIRST resolution counts: a restarted follower resumes further on, and the gap of a
    // tenant that has been down since boot still starts at the boot cursor.
    let _ = app.boot_cursor.compare_exchange(0, last, Ordering::Relaxed, Ordering::Relaxed);
    app.last_advance_at_ms.store(crate::now_ms(), Ordering::Relaxed);
    app.follower_phase.store(crate::PHASE_FOLLOWING, Ordering::Relaxed);

    let conc = app.cfg.catchup_concurrency.max(1) as u64;
    // Lag trend: compared once per health window, so `/health` notices a follower that advances
    // but falls further behind the chain (e.g. starved of requests).
    let window_ms = app.cfg.health_stale.as_millis() as u64;
    app.lag_from.store(0, Ordering::Relaxed);
    app.lag_to.store(0, Ordering::Relaxed);
    let mut lag_ref: Option<(u64, u64)> = None; // (lag, measured at ms)
    loop {
        let head = match app.provider.get_now_block().await {
            Ok(h) => h.number,
            Err(e) => {
                tracing::warn!("head poll failed: {e}");
                tokio::time::sleep(app.cfg.poll_interval).await;
                continue;
            }
        };
        let polled_at = crate::now_ms();
        if app.head.swap(head, Ordering::Relaxed) < head {
            app.head_moved_at_ms.store(polled_at, Ordering::Relaxed);
        }
        app.head_polled_at_ms.store(polled_at, Ordering::Relaxed);
        let target = head.saturating_sub(app.cfg.confirmations);
        let lag = target.saturating_sub(last);
        match lag_ref {
            None => lag_ref = Some((lag, polled_at)),
            Some((from, at)) if polled_at.saturating_sub(at) >= window_ms => {
                app.lag_from.store(from, Ordering::Relaxed);
                app.lag_to.store(lag, Ordering::Relaxed);
                lag_ref = Some((lag, polled_at));
            }
            Some(_) => {}
        }

        while last < target {
            let batch_end = (last + conc).min(target);
            let nums: Vec<u64> = ((last + 1)..=batch_end).collect();
            let fetched =
                futures::future::join_all(nums.iter().map(|&n| app.provider.get_block_with_infos(Lane::Live, n)))
                    .await;

            let mut stalled = false;
            for (&n, res) in nums.iter().zip(fetched) {
                let (block, infos) = match res {
                    Ok(v) => v,
                    Err(e) => {
                        tracing::warn!(block = n, "fetch failed: {e}");
                        stalled = true;
                        break;
                    }
                };
                let deposits = match_block(&app, &block, &infos, n, head);
                // If ANY deposit fails to emit, STALL the block — do NOT advance the
                // cursor. Otherwise the block is skipped forever and the deposit is lost.
                // Re-emitting an already-emitted deposit on retry is safe (at-least-once;
                // each tenant's consumer dedupes on network:txid:log:to).
                let emit_ok = emit_deposits(&app, &deposits, n).await;
                if !emit_ok {
                    stalled = true;
                    break; // retry the whole block from `last`; cursor unchanged
                }
                if let Err(e) = state::save_cursor(&app.redis, &network, n).await {
                    tracing::warn!(block = n, "cursor save failed: {e}");
                    stalled = true;
                    break;
                }
                last = n;
                app.last_block.store(last, Ordering::Relaxed);
                app.last_advance_at_ms.store(crate::now_ms(), Ordering::Relaxed);
                if !deposits.is_empty() {
                    tracing::info!(block = n, deposits = deposits.len(), "deposits detected");
                }
            }
            if stalled {
                break; // re-poll head and retry from `last`
            }
        }

        tokio::time::sleep(app.cfg.poll_interval).await;
    }
}

/// Emit each detected deposit to every owning tenant's stream. Returns false (→ stall the
/// block) if any XADD fails, so the cursor isn't advanced past an undelivered deposit.
async fn emit_deposits(app: &App, deposits: &[(Deposit, u64)], block: u64) -> bool {
    for (d, mask) in deposits {
        let mut m = *mask;
        while m != 0 {
            let bit = m.trailing_zeros() as usize;
            m &= m - 1; // clear the lowest set bit
            let Some(tenant) = app.tenants.get(bit) else {
                // A set bit with no tenant should be impossible (mask bits come from the
                // matcher, seeded from app.tenants); guard rather than panic.
                tracing::error!(bit, block, "owner bit has no tenant — skipping");
                continue;
            };
            tracing::info!(
                tenant = %tenant.name,
                network = %d.network,
                asset = %d.asset,
                amount_raw = %d.amount_raw,
                decimals = d.decimals,
                to = %d.to_addr,
                from = d.from_addr.as_deref().unwrap_or("-"),
                txid = %d.txid,
                log_index = d.log_index,
                block,
                confirmations = d.confirmations,
                stream = %tenant.stream,
                "deposit matched → emitting"
            );
            if let Err(e) = emit::emit(&app.redis, &tenant.stream, &tenant.name, d, app.cfg.hub.as_ref()).await {
                tracing::warn!(
                    tenant = %tenant.name, txid = %d.txid, block,
                    "emit failed: {e} — stalling block"
                );
                return false;
            }
        }
    }
    true
}

fn match_block(app: &App, block: &crate::model::Block, infos: &[crate::model::TxInfo], num: u64, head: u64) -> Vec<(Deposit, u64)> {
    match_block_with(app, block, infos, num, head, |a| app.matcher.owners(a))
}

/// Extract deposits from a block, pairing each with the owner bitmask of its `to` address.
/// `owners` returns 0 for an unwatched address (skipped). The live follower passes the
/// whole watched set; `backfill` passes a closure restricted to one tenant's fresh subset.
fn match_block_with(
    app: &App,
    block: &crate::model::Block,
    infos: &[crate::model::TxInfo],
    num: u64,
    head: u64,
    owners: impl Fn(&Addr20) -> u64,
) -> Vec<(Deposit, u64)> {
    // The canonical chain label the apps understand (NOT the node-selection env).
    let chain = &app.cfg.chain_label;
    let confs = head.saturating_sub(num) as i32;
    let mut out = Vec::new();

    // Native TRX transfers.
    for t in &block.transfers {
        if !t.success || t.amount_sun <= 0 {
            continue;
        }
        let mask = owners(&t.to);
        if mask != 0 {
            out.push((Deposit::native(chain.clone(), t, num as i64, confs, block.timestamp_ms), mask));
        }
    }

    // TRC-20 Transfer logs for the configured tokens.
    for info in infos {
        if !info.success {
            continue;
        }
        for (i, log) in info.logs.iter().enumerate() {
            let Some(token) = app.matcher.token_by_contract(&log.contract) else {
                continue;
            };
            if log.topics.len() < 3
                || !log.topics[0].eq_ignore_ascii_case(tron::TRANSFER_TOPIC0)
            {
                continue;
            }
            let Some(to) = tron::topic_to_h20(&log.topics[2]) else {
                continue;
            };
            let mask = owners(&to);
            if mask == 0 {
                continue;
            }
            let from = tron::topic_to_h20(&log.topics[1]);
            let value = deposit::parse_u256_hex(&log.data);
            if value.is_zero() {
                continue; // ignore zero-value (address-poisoning spam) transfers
            }
            out.push((
                Deposit::trc20(
                    chain.clone(),
                    token,
                    info.txid.clone(),
                    i as i32,
                    from,
                    to,
                    value,
                    num as i64,
                    confs,
                    info.block_ts_ms,
                ),
                mask,
            ));
        }
    }
    out
}

/// Cap on how far back a gap-recovery backfill scans — a lite node only serves ~65,536
/// recent blocks, so scanning further is pointless (those blocks are pruned). If a tenant's
/// DB was down longer than this window (~54 h), deposits older than it can't be recovered
/// from a lite node (would need an archive node / TronGrid deep backfill).
const GAP_BACKFILL_MAX_BLOCKS: u64 = 60_000;

/// Rounds of re-fetching the blocks a backfill could not read, with this backoff between them
/// (5 s, 10 s, 20 s, 40 s: long enough to sit out a TronGrid suspension of ~30 s).
const BACKFILL_RETRY_ROUNDS: usize = 4;
const BACKFILL_RETRY_MIN: Duration = Duration::from_secs(5);
const BACKFILL_RETRY_MAX: Duration = Duration::from_secs(60);

/// Where a backfill starts.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum BackfillFrom {
    /// The recent `backfill_blocks` window: addresses that bypassed `/watch`, or a fresh push.
    Window,
    /// At least from this block (or the window, whichever reaches further back): the retry of a
    /// backfill that could not read or deliver everything from here on.
    Since(u64),
    /// The whole gap since this block (the boot cursor): the tenant's DB was down at boot, so the
    /// follower has advanced past its blocks.
    Gap(u64),
}

/// First block of a backfill that ends at `to` (the finalized tip). Never below block 1; a
/// `Since` or `Gap` start never reaches further back than the lite window
/// (`GAP_BACKFILL_MAX_BLOCKS`), a `Window` start is exactly `backfill_blocks` back.
pub fn backfill_start(to: u64, backfill_blocks: u64, from: BackfillFrom) -> u64 {
    let window = to.saturating_sub(backfill_blocks);
    let lite_floor = to.saturating_sub(GAP_BACKFILL_MAX_BLOCKS);
    let start = match from {
        BackfillFrom::Window => window,
        BackfillFrom::Since(f) => f.min(window).max(lite_floor),
        BackfillFrom::Gap(f) => f.max(lite_floor),
    };
    start.max(1)
}

/// What one pass over a list of blocks produced.
#[derive(Default)]
struct ScanOutcome {
    found: usize,
    /// Blocks that could not be fetched (their deposits are unknown).
    fetch_failed: Vec<u64>,
    /// Recipients whose deposit could not be emitted, with the block it was in.
    emit_failed: Vec<(Addr20, u64)>,
}

/// Fetch `blocks` (bounded concurrency), match them against `set` only and emit to the tenant's
/// stream. Failures are collected, never dropped.
async fn scan_blocks(
    app: &App,
    tenant: &crate::Tenant,
    set: &HashSet<Addr20>,
    bit: u64,
    head: u64,
    blocks: &[u64],
) -> ScanOutcome {
    let conc = app.cfg.catchup_concurrency.max(1);
    let mut out = ScanOutcome::default();
    for chunk in blocks.chunks(conc) {
        let fetched = futures::future::join_all(
            chunk.iter().map(|&b| app.provider.get_block_with_infos(Lane::Backfill, b)),
        )
        .await;
        for (&b, res) in chunk.iter().zip(fetched) {
            let (block, infos) = match res {
                Ok(v) => v,
                Err(e) => {
                    tracing::warn!(block = b, "backfill fetch failed: {e} — will retry");
                    out.fetch_failed.push(b);
                    continue;
                }
            };
            // Restrict matching to this tenant's fresh addresses only.
            let deposits = match_block_with(app, &block, &infos, b, head, |a| if set.contains(a) { bit } else { 0 });
            for (d, _mask) in &deposits {
                match emit::emit(&app.redis, &tenant.stream, &tenant.name, d, app.cfg.hub.as_ref()).await {
                    Ok(()) => {
                        out.found += 1;
                        tracing::info!(
                            tenant = %tenant.name, asset = %d.asset, amount_raw = %d.amount_raw,
                            to = %d.to_addr, txid = %d.txid, block = b,
                            "backfill: emitted deposit (consumer dedupes)"
                        );
                    }
                    Err(e) => {
                        // Do NOT drop it: the recipient's backfill is retried.
                        tracing::warn!(txid = %d.txid, block = b, "backfill emit failed: {e} — will retry");
                        if let Some(h) = tron::base58_to_h20(&d.to_addr) {
                            out.emit_failed.push((h, b));
                        }
                    }
                }
            }
        }
    }
    out
}

/// What an incomplete backfill leaves to do: these addresses, from here.
#[derive(Debug, PartialEq, Eq)]
pub struct Retry {
    pub addrs: HashSet<Addr20>,
    pub from: BackfillFrom,
}

/// The retry an incomplete backfill needs, or None when it read and delivered everything. An
/// unread block may hold a deposit to any of the addresses, so a fetch failure retries the whole
/// set; an emit failure only the recipients whose deposit was not delivered. A gap recovery is
/// retried as a gap recovery of the whole set (from the same start); anything else from the first
/// block that failed.
pub fn plan_retry(
    set: &HashSet<Addr20>,
    from: BackfillFrom,
    unread: &[u64],
    undelivered: &[(Addr20, u64)],
) -> Option<Retry> {
    let floor = unread.iter().copied().chain(undelivered.iter().map(|(_, b)| *b)).min()?;
    Some(match from {
        BackfillFrom::Gap(_) => Retry { addrs: set.clone(), from },
        _ => Retry {
            addrs: if unread.is_empty() { undelivered.iter().map(|(a, _)| *a).collect() } else { set.clone() },
            from: BackfillFrom::Since(floor),
        },
    })
}

/// Backfill deposits for addresses that became watched (for one tenant) between live scans —
/// they bypassed `/watch` or were just pushed (`Window`), are a retry of an earlier backfill that
/// did not finish (`Since`), or the tenant's DB was down at boot so the follower advanced the
/// global cursor past its blocks (`Gap(boot_cursor)`, the WHOLE gap since boot, capped to the lite
/// window). Matches ONLY these addresses and emits to the tenant's stream. The consumer dedupes on
/// (network,txid,log,to), so re-emits are safe. Runs on the backfill lane (its own share of the
/// QPS budget), one at a time from the backfill queue (`backfills.rs`).
///
/// Nothing is dropped, and the addresses stay watched by the live follower throughout: blocks
/// that fail to fetch are retried (`BACKFILL_RETRY_ROUNDS`, with backoff); if some still fail, or
/// a deposit could not be emitted, the returned `Retry` is queued again by the caller.
pub async fn backfill(app: Arc<App>, tenant_idx: usize, new_addrs: Vec<Addr20>, from: BackfillFrom) -> Option<Retry> {
    if new_addrs.is_empty() {
        return None;
    }
    // A window backfill honours `backfill_blocks == 0` (operator disabled it); a gap recovery or
    // a retry of a failed backfill is a correctness path and always runs.
    if from == BackfillFrom::Window && app.cfg.backfill_blocks == 0 {
        return None;
    }
    let Some(tenant) = app.tenants.get(tenant_idx) else {
        tracing::error!(tenant_idx, "backfill: no such tenant");
        return None;
    };
    let set: HashSet<Addr20> = new_addrs.into_iter().collect();
    let bit = 1u64 << tenant_idx;

    let head = app.head.load(Ordering::Relaxed);
    if head == 0 {
        // Head not polled yet (early boot). No gap has formed. A gap recovery or a retry is tried
        // again later; a window backfill can be skipped (the live follower covers forward from here).
        return match from {
            BackfillFrom::Window => None,
            _ => Some(Retry { addrs: set, from }),
        };
    }
    let to = head.saturating_sub(app.cfg.confirmations);
    let start = backfill_start(to, app.cfg.backfill_blocks, from);
    tracing::info!(tenant = %tenant.name, addresses = set.len(), from = start, to, mode = ?from, "backfill: scanning for new addresses");

    let blocks: Vec<u64> = (start..=to).collect();
    let first = scan_blocks(&app, tenant, &set, bit, head, &blocks).await;
    let mut found = first.found;
    let mut emit_failed = first.emit_failed;
    let mut pending = first.fetch_failed;

    // Retry the blocks that could not be read, a bounded number of times, with backoff.
    let mut backoff = Backoff::new(BACKFILL_RETRY_MIN, BACKFILL_RETRY_MAX);
    let mut round = 0;
    while !pending.is_empty() && round < BACKFILL_RETRY_ROUNDS {
        round += 1;
        let wait = backoff.next_delay();
        tracing::warn!(tenant = %tenant.name, blocks = pending.len(), round, retry_in_ms = wait.as_millis() as u64, "backfill: retrying blocks that failed to fetch");
        tokio::time::sleep(wait).await;
        let again = scan_blocks(&app, tenant, &set, bit, head, &pending).await;
        found += again.found;
        emit_failed.extend(again.emit_failed);
        pending = again.fetch_failed;
    }

    let retry = plan_retry(&set, from, &pending, &emit_failed);
    if let Some(r) = &retry {
        tracing::error!(
            tenant = %tenant.name, unread_blocks = pending.len(), first_unread = pending.first().copied(),
            undelivered = emit_failed.len(), retry_addresses = r.addrs.len(), retry_mode = ?r.from,
            "backfill incomplete — queued for a retry (the addresses stay watched)"
        );
    }
    tracing::info!(
        tenant = %tenant.name, found, addresses = set.len(),
        unread_blocks = pending.len(), undelivered = emit_failed.len(), "backfill: done"
    );
    retry
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn a_complete_backfill_needs_no_retry() {
        let set: HashSet<Addr20> = [[1u8; 20]].into_iter().collect();
        assert_eq!(plan_retry(&set, BackfillFrom::Window, &[], &[]), None);
    }

    #[test]
    fn an_unread_block_retries_the_whole_set_from_the_first_failed_block() {
        let set: HashSet<Addr20> = [[1u8; 20], [2u8; 20]].into_iter().collect();
        let r = plan_retry(&set, BackfillFrom::Window, &[950, 900], &[([2u8; 20], 920)]).unwrap();
        assert_eq!(r, Retry { addrs: set.clone(), from: BackfillFrom::Since(900) });
    }

    #[test]
    fn an_undelivered_deposit_retries_only_its_recipient() {
        let set: HashSet<Addr20> = [[1u8; 20], [2u8; 20]].into_iter().collect();
        let r = plan_retry(&set, BackfillFrom::Since(800), &[], &[([2u8; 20], 920)]).unwrap();
        assert_eq!(r, Retry { addrs: [[2u8; 20]].into_iter().collect(), from: BackfillFrom::Since(920) });
    }

    #[test]
    fn a_failed_gap_recovery_is_retried_as_the_same_gap_recovery() {
        let set: HashSet<Addr20> = [[1u8; 20], [2u8; 20]].into_iter().collect();
        let r = plan_retry(&set, BackfillFrom::Gap(500), &[], &[([2u8; 20], 920)]).unwrap();
        assert_eq!(r, Retry { addrs: set.clone(), from: BackfillFrom::Gap(500) });
    }

    #[test]
    fn window_backfill_scans_the_recent_blocks() {
        assert_eq!(backfill_start(100_000, 1_500, BackfillFrom::Window), 98_500);
        // young chain / huge window: never below block 1
        assert_eq!(backfill_start(1_000, 1_500, BackfillFrom::Window), 1);
    }

    #[test]
    fn retry_backfill_reaches_back_to_the_first_failed_block() {
        // the failed block is older than the window → start there
        assert_eq!(backfill_start(100_000, 1_500, BackfillFrom::Since(90_000)), 90_000);
        // the failed block is inside the window → the window (it covers it anyway)
        assert_eq!(backfill_start(100_000, 1_500, BackfillFrom::Since(99_000)), 98_500);
        // but never beyond what a lite node still serves
        assert_eq!(backfill_start(100_000, 1_500, BackfillFrom::Since(10)), 100_000 - GAP_BACKFILL_MAX_BLOCKS);
    }

    #[test]
    fn gap_backfill_starts_at_the_boot_cursor_capped_to_the_lite_window() {
        assert_eq!(backfill_start(100_000, 1_500, BackfillFrom::Gap(99_900)), 99_900);
        assert_eq!(backfill_start(100_000, 1_500, BackfillFrom::Gap(5)), 100_000 - GAP_BACKFILL_MAX_BLOCKS);
        assert_eq!(backfill_start(10, 1_500, BackfillFrom::Gap(0)), 1);
    }
}
