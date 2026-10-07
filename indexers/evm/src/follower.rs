//! The chain follower. Each poll asks for the final head (one `eth_getBlockByNumber`), then reads
//! every new range `[cursor+1, min(head, cursor+EVM_MAX_RANGE)]`: one `eth_getLogs` for all
//! configured tokens (split only if the node refuses the range) and, with EVM_NATIVE in blocks
//! mode, every block with its transactions (bounded concurrency, handled strictly in block order;
//! balances mode finds native deposits in `balances.rs` instead). Recipients are
//! matched against the watched set; a matched native transfer needs a successful receipt (a
//! reverted transaction moves nothing). Deposits are emitted to each owning tenant's stream in
//! block order, and only then is the cursor advanced and saved. A failed emit or cursor save keeps
//! the range already read and retries it on the next poll: never dropped, never re-read.
//!
//! An `eth_getLogs` answer is proved complete before it is used (`prove_complete`): a node behind
//! the range's end answers with the logs it has and no error. A range that cannot be read is
//! retried after a growing pause (the poll interval doubled per failure, at most READ_RETRY_MAX).
//! A range whose first block does not build on the last block delivered goes back to the newest
//! block the node still agrees with and reads on from there (`rewind`).
//!
//! After a process restart the follower resumes EVM_BOOT_REWIND blocks (default: the window)
//! before its saved cursor: what the previous run read before an address was watched is read again
//! with every address loaded, and the consumer dedupes what was already emitted. A follower
//! restarted inside the process resumes after the last block it delivered (never skipping the
//! rest of a rewind) and links its first range to the window.
//!
//! A rewind can bring a transfer back under another log index when the chain includes its
//! transaction again (a reorg below the followed head: EVM_FINALITY=safe or N, or a node that
//! served a minority fork). Payments holds such a transfer as a twin of the one emitted before
//! (same txid, recipient and amount, another log index: IGNORED + alert); the follower names each
//! one it can tell (`flag_reincluded`: the reorg rewinds of this process, not the boot rewind).
//!
//! The back-fill lives here too: newly watched addresses are matched against the recent window
//! (`window.rs`) and their deposits delivered with retries, the saved cursor held below them until
//! they are, so a crash re-reads those blocks instead of losing them.

use std::collections::{BTreeMap, HashSet};
use std::future::Future;
use std::sync::atomic::Ordering;
use std::sync::Arc;
use std::time::Duration;

use futures::{StreamExt, TryStreamExt};

use crate::deposit::Deposit;
use crate::evm::{self, Addr20, H256};
use crate::model::{self, FullBlock, Header, Log};
use crate::provider::RangeTooLarge;
use crate::supervise::{retry_forever, Backoff};
use crate::window::{Candidate, Hit, WinBlock};
use crate::{App, Tenant};

/// Back-fill retries: 1 s, 2 s, 4 s … a minute, for as long as it takes (the cursor hold keeps a
/// restart safe meanwhile).
const BACKFILL_RETRY_MIN: Duration = Duration::from_secs(1);
const BACKFILL_RETRY_MAX: Duration = Duration::from_secs(60);

/// A range that cannot be read is retried after the poll interval × 2ⁿ (n consecutive failed
/// reads), at most this long: a range that keeps failing (a node on another fork, a broken
/// endpoint) must not re-fetch up to EVM_MAX_RANGE blocks every poll.
pub const READ_RETRY_MAX: Duration = Duration::from_secs(300);

/// The follower's own position between polls.
pub struct FollowerState {
    /// The last block whose deposits are all delivered and whose cursor was saved.
    pub last: u64,
    /// A range read and matched but not fully delivered yet.
    pending: Option<Prepared>,
    /// Block `last` and its hash as this run read it: the next range must build on it.
    prev: Option<(u64, H256)>,
    /// Consecutive polls whose range read failed (0 again after a read that worked).
    pub failed_reads: u32,
}

impl FollowerState {
    pub fn new(last: u64) -> Self {
        Self { last, pending: None, prev: None, failed_reads: 0 }
    }

    /// Deposits read but not delivered yet (0 when nothing is pending).
    pub fn undelivered(&self) -> usize {
        self.pending.as_ref().map_or(0, |p| p.out.len() - p.done)
    }

    /// How long to wait before the next poll: the poll interval, doubled per consecutive failed
    /// range read, at most READ_RETRY_MAX.
    pub fn next_poll_in(&self, poll: Duration) -> Duration {
        if self.failed_reads == 0 {
            return poll;
        }
        poll.saturating_mul(1u32 << self.failed_reads.min(16)).min(READ_RETRY_MAX.max(poll))
    }
}

/// A range read and matched, waiting to be delivered.
struct Prepared {
    from: u64,
    to: u64,
    /// (deposit, tenant index), in block order.
    out: Vec<(Deposit, usize)>,
    /// How many of `out` are delivered (a failed emit resumes here).
    done: usize,
    logs: u64,
    matches: u64,
    reverted: u64,
    /// The hash of block `to` (EVM_NATIVE reads only).
    last_hash: Option<H256>,
}

/// The first block of a range does not build on block `last` as this run read it: either `last`
/// is no longer the chain (a reorg below the followed head) or the range came from a node on
/// another fork. `rewind` sorts out which.
#[derive(Clone, Debug)]
pub struct BoundaryMismatch {
    pub last: u64,
    /// Block `last`'s hash as this run read it.
    pub ours: H256,
    /// The parent hash of block `last + 1` as the node served it.
    pub parent: H256,
}

impl std::fmt::Display for BoundaryMismatch {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        write!(
            f,
            "block {} does not build on block {} as this run read it (parent {} ≠ {})",
            self.last + 1,
            self.last,
            evm::h256_hex(&self.parent),
            evm::h256_hex(&self.ours)
        )
    }
}

impl std::error::Error for BoundaryMismatch {}

/// The followed head: the finalized / safe block, or latest minus the confirmation count. Stamps
/// the liveness fields `/health` reads.
pub(crate) async fn poll_head(app: &App) -> anyhow::Result<u64> {
    let h = app.provider.head(app.cfg.finality).await?;
    let head = h.number.saturating_sub(app.cfg.finality.offset());
    let now = crate::now_ms();
    if app.head.swap(head, Ordering::Relaxed) < head {
        app.head_moved_at_ms.store(now, Ordering::Relaxed);
    }
    app.head_polled_at_ms.store(now, Ordering::Relaxed);
    Ok(head)
}

/// Where the follower starts, as `(saved, resume)` (the cursor is kept in Redis — Postgres is
/// read-only here). A process restart resumes EVM_BOOT_REWIND blocks before the saved cursor: the
/// previous run's window died with it, and with it the transfers it read to addresses that were
/// not watched yet (an address that the api ping and the payments push both missed reaches the
/// matcher only with the next reload); read again, they match the cold-loaded set, and the
/// consumer dedupes what was already emitted. A follower restarted inside the process keeps the
/// window and `last_block`, and resumes at the lower of the saved cursor and the last block
/// delivered: the saved cursor never goes below the boot cursor, so while the boot rewind (or a
/// reorg rewind below it) is being read again it lies above the last block delivered, and
/// resuming there would skip the rest. A first run (no saved cursor) starts at the block before
/// the final head (or before EVM_START_BLOCK), saved right away.
async fn resolve_cursor(app: &App) -> anyhow::Result<(u64, u64)> {
    if let Some(saved) = app.cursor.load().await? {
        if app.boot().is_some() {
            let resume = saved.min(app.last_block.load(Ordering::Relaxed));
            if resume < saved {
                tracing::info!(saved, from = resume + 1, "follower restarted inside the process: resuming after the last block delivered, below the saved cursor (the rewind being read again goes on)");
            }
            return Ok((saved, resume));
        }
        let rewind = app.cfg.boot_rewind.min(saved);
        if rewind > 0 {
            tracing::info!(
                saved,
                from = saved - rewind + 1,
                rewind,
                "resuming EVM_BOOT_REWIND blocks before the saved cursor: what the last run read before an address was watched is read again (the consumer dedupes the rest)"
            );
        }
        return Ok((saved, saved - rewind));
    }
    let head = poll_head(app).await?;
    let start = app.cfg.start_block.unwrap_or(head);
    let init = start.saturating_sub(1);
    app.cursor.save(init).await?;
    tracing::info!(start, head, "first run — no saved cursor, starting at the final head (EVM_START_BLOCK overrides)");
    Ok((init, init))
}

/// The follower loop. Runs under `supervise::supervise` (lib.rs), which restarts it if it ever
/// ends; the startup steps retry with backoff forever instead of ending it, and the liveness
/// stamps on `App` let `/health` fail while it is not following.
pub async fn run(app: Arc<App>) -> anyhow::Result<()> {
    app.follower_phase.store(crate::PHASE_STARTING, Ordering::Relaxed);
    let (saved, resume) = retry_forever(
        "follower: resolve cursor",
        Backoff::new(Duration::from_secs(1), Duration::from_secs(60)),
        || resolve_cursor(&app),
    )
    .await;
    app.last_block.store(resume, Ordering::Relaxed);
    app.saved_cursor.store(saved, Ordering::Relaxed);
    // Only the FIRST resolution counts: a tenant whose database was down at boot must be covered
    // from where this process resumed (the window must still reach back there when it loads), the
    // saved cursor never goes below the boot cursor (the boot rewind re-reads what lies below),
    // and a restarted follower resumes further on.
    if app.boot().is_none() {
        app.boot_resume.store(resume, Ordering::Relaxed);
    }
    let _ = app.boot_cursor.compare_exchange(crate::UNSET, saved, Ordering::Relaxed, Ordering::Relaxed);
    app.last_advance_at_ms.store(crate::now_ms(), Ordering::Relaxed);
    app.follower_phase.store(crate::PHASE_FOLLOWING, Ordering::Relaxed);
    tracing::info!(from = resume + 1, "following");

    let mut st = FollowerState::new(resume);
    // Restarted inside the process: the next range must build on block `resume` as this run read
    // it (still in the window), so a reorg while the follower was down is found and rewound.
    st.prev = app.window.lock().unwrap_or_else(|p| p.into_inner()).hash_of(resume).map(|h| (resume, h));
    loop {
        if let Err(e) = step(&app, &mut st).await {
            tracing::warn!("head poll failed: {e:#}");
        }
        tokio::time::sleep(st.next_poll_in(app.cfg.poll_interval)).await;
    }
}

/// One poll: read the head, then read and deliver ranges until the head is reached or a range
/// cannot be read or delivered (it is retried on the next poll; a failed read also lengthens the
/// pause before it, see `FollowerState::next_poll_in`). Err only when the head poll fails.
pub async fn step(app: &App, st: &mut FollowerState) -> anyhow::Result<()> {
    let head = poll_head(app).await?;
    loop {
        if st.pending.is_none() {
            if st.last >= head {
                app.set_paused(None);
                break;
            }
            let mut to = head.min(st.last.saturating_add(app.cfg.max_range));
            // A tenant whose addresses have not loaded yet is back-filled from the window once they
            // do: read on from where this process resumed only as far as the window reaches back.
            match app.load_cap() {
                Some((tenant, cap)) if st.last >= cap => {
                    app.set_paused(Some(format!(
                        "holding at block {}: tenant `{tenant}` has not loaded its addresses yet and the recent window (EVM_RECENT_BLOCKS) must still reach back to where this process resumed (the boot rewind's first block)",
                        st.last
                    )));
                    break;
                }
                Some((_, cap)) => to = to.min(cap),
                None => {}
            }
            app.set_paused(None);
            let from = st.last + 1;
            match read_range(app, from, to, st.prev, head).await {
                Ok(p) => {
                    st.failed_reads = 0;
                    st.pending = Some(p);
                }
                Err(e) => {
                    st.failed_reads = st.failed_reads.saturating_add(1);
                    let retry_in_ms = st.next_poll_in(app.cfg.poll_interval).as_millis() as u64;
                    match e.downcast_ref::<BoundaryMismatch>().cloned() {
                        Some(m) => {
                            if let Err(e) = rewind(app, st, &m).await {
                                tracing::warn!(retry_in_ms, "{m} — reading the node's block {} failed: {e:#}; retrying", m.last);
                            }
                        }
                        None => tracing::warn!(from, to, failures = st.failed_reads, retry_in_ms, "range read failed: {e:#} — retrying"),
                    }
                    break;
                }
            }
        }
        let Some(p) = st.pending.as_mut() else { break };
        if !deliver(app, p).await {
            break; // the range stays pending; nothing is re-read
        }
        let Some(p) = st.pending.take() else { break };
        st.last = p.to;
        st.prev = p.last_hash.map(|h| (p.to, h));
        app.last_block.store(p.to, Ordering::Relaxed);
        app.last_advance_at_ms.store(crate::now_ms(), Ordering::Relaxed);
        app.stats.blocks.fetch_add(p.to - p.from + 1, Ordering::Relaxed);
        app.stats.logs.fetch_add(p.logs, Ordering::Relaxed);
        app.stats.matches.fetch_add(p.matches, Ordering::Relaxed);
        app.stats.reverted.fetch_add(p.reverted, Ordering::Relaxed);
        if !p.out.is_empty() {
            tracing::info!(from = p.from, to = p.to, deposits = p.out.len(), "deposits delivered");
        }
    }
    Ok(())
}

/// A range's first block does not build on block `m.last` as this run read it. If the node still
/// has that block, the range came from a node on another fork: nothing changes, the read is
/// retried. Otherwise `m.last` is no longer the chain (a reorg below the followed head — possible
/// with EVM_FINALITY=safe or a confirmation count — or a node that had served a minority fork):
/// go back to the newest block this run read that the node still has, found by a binary search
/// over the hashes the window keeps (the blocks read form one chain, so once one matches every
/// older one does), forget the window above it, save the cursor there and read on from it. The
/// blocks after it are read again as the chain now has them; what was already emitted from the
/// orphaned ones cannot be taken back, so it is logged as an error for the ledger to be checked,
/// and remembered: one the chain includes again under another log index is named when it is
/// emitted (`flag_reincluded`). With no block in the window the node agrees with, the follower goes back to the oldest block it
/// could compare and reads on from there without the link check.
async fn rewind(app: &App, st: &mut FollowerState, m: &BoundaryMismatch) -> anyhow::Result<()> {
    let last = m.last;
    if app.provider.header(last).await?.hash == m.ours {
        tracing::warn!(block = last, "{m} — the node still has block {last} as this run read it, so the range came from a node on another fork; retrying");
        return Ok(());
    }
    let known = app.window.lock().unwrap_or_else(|p| p.into_inner()).hashes_below(last);
    let mut found: Option<(u64, H256)> = None;
    let (mut lo, mut hi) = (0usize, known.len());
    while lo < hi {
        let mid = lo + (hi - lo) / 2;
        let (n, h) = known[mid];
        if app.provider.header(n).await?.hash == h {
            found = Some((n, h));
            lo = mid + 1;
        } else {
            hi = mid;
        }
    }
    let back_to = match found {
        Some((n, _)) => n,
        None => known.first().map_or(last, |(n, _)| *n).saturating_sub(1),
    };
    // The transfers to watched addresses of the forgotten blocks (emitted from them): remembered,
    // so that one the chain includes again under another log index is named when it is emitted.
    let orphaned: Vec<Hit> = {
        let mut w = app.window.lock().unwrap_or_else(|p| p.into_inner());
        let gone = w.forget_after(back_to);
        let hits: Vec<Hit> = gone
            .iter()
            .flat_map(|b| b.cands.iter().filter(|c| app.matcher.owners(&c.to) != 0).map(move |c| Hit::of(b, c)))
            .collect();
        w.remember_orphans(&hits);
        hits
    };
    if found.is_some() {
        tracing::error!(
            from = back_to + 1,
            to = last,
            watched_transfers = orphaned.len(),
            "REORG: blocks {}..={last} as this run read them are no longer the chain (block {back_to} still is) — reading them again. Deposits already emitted from them may not exist on the chain: check them in the ledger. {REINCLUDED}",
            back_to + 1
        );
    } else {
        tracing::error!(
            from = back_to + 1,
            to = last,
            watched_transfers = orphaned.len(),
            "REORG deeper than the recent window (EVM_RECENT_BLOCKS): no block this run kept is still the chain — reading again from block {} without the link check. Deposits already emitted from blocks up to {last} may not exist on the chain: check them in the ledger. {REINCLUDED}",
            back_to + 1
        );
    }
    for h in &orphaned {
        tracing::error!(
            txid = %evm::h256_hex(&h.cand.txid),
            log_index = h.cand.log_index,
            to = %evm::to_checksum(&h.cand.to),
            asset = asset_of(app, &h.cand),
            amount_raw = %evm::u256_to_dec(&h.cand.value),
            "REORG: a transfer to a watched address was read from orphaned block {}: check it in the ledger",
            h.block
        );
    }
    st.last = back_to;
    st.prev = found;
    app.last_block.store(back_to, Ordering::Relaxed);
    if let Err(e) = app.persist_cursor(back_to).await {
        tracing::warn!(block = back_to, "cursor save after the rewind failed: {e:#} (the follower saves on its next range)");
    }
    Ok(())
}

/// Said with every REORG line: what becomes of a transfer the chain includes again.
const REINCLUDED: &str = "A transfer whose transaction the chain includes again can come back under another log index: payments holds that one as a twin of the one emitted before (IGNORED + alert) and never credits it twice";

/// A candidate's asset symbol (for log lines).
fn asset_of<'a>(app: &'a App, c: &Candidate) -> &'a str {
    match c.token {
        None => app.cfg.chain.native_symbol(),
        Some(i) => app.cfg.tokens.get(i as usize).map_or("?", |t| t.symbol.as_str()),
    }
}

/// Name a transfer about to be emitted that a reorg rewind dropped with its block (same txid,
/// recipient, asset and amount). Under another log index it is a new stream identity: payments
/// holds it as a twin (IGNORED + alert) instead of crediting it twice, and this ERROR is for the
/// ledger check. Under its old log index the consumer dedupes it.
fn flag_reincluded(app: &App, hit: &Hit) {
    let orphans = app.window.lock().unwrap_or_else(|p| p.into_inner()).orphans_of(&hit.cand);
    if orphans.is_empty() {
        return;
    }
    let txid = evm::h256_hex(&hit.cand.txid);
    if let Some(o) = orphans.iter().find(|o| o.log_index == hit.cand.log_index) {
        tracing::info!(%txid, block = hit.block, orphaned_block = o.block, log_index = hit.cand.log_index,
            "REORG: a transfer emitted from an orphaned block is back under the same log index — the consumer dedupes it");
        return;
    }
    let before: Vec<String> = orphans.iter().map(|o| format!("log index {} in block {}", o.log_index, o.block)).collect();
    tracing::error!(
        %txid,
        to = %evm::to_checksum(&hit.cand.to),
        asset = asset_of(app, &hit.cand),
        amount_raw = %evm::u256_to_dec(&hit.cand.value),
        block = hit.block,
        log_index = hit.cand.log_index,
        "REORG: re-emitting transfer {txid} under log index {} in block {}; it was emitted from an orphaned block as {} — payments holds it as a twin (IGNORED + alert): check the ledger",
        hit.cand.log_index,
        hit.block,
        before.join(", ")
    );
}

/// One node's answer to one `eth_getLogs` range.
#[derive(Debug, PartialEq)]
pub struct LogsAnswer<T> {
    pub from: u64,
    pub to: u64,
    pub logs: Vec<T>,
}

/// Fetch logs for `from..=to` with `get`, halving a range the node refuses as too large until it
/// is served; a single block that is still refused is an error. The answers come back left to
/// right, each with the range it covers (`prove_complete` checks each one on its own).
pub async fn logs_split<T, F, Fut>(from: u64, to: u64, mut get: F) -> anyhow::Result<Vec<LogsAnswer<T>>>
where
    F: FnMut(u64, u64) -> Fut,
    Fut: Future<Output = anyhow::Result<Vec<T>>>,
{
    let mut out = Vec::new();
    // the top of the stack is always the leftmost range not read yet
    let mut stack = vec![(from, to)];
    while let Some((a, b)) = stack.pop() {
        match get(a, b).await {
            Ok(logs) => out.push(LogsAnswer { from: a, to: b, logs }),
            Err(e) if a < b && e.downcast_ref::<RangeTooLarge>().is_some() => {
                let mid = a + (b - a) / 2;
                tracing::debug!(from = a, to = b, "eth_getLogs range refused — splitting");
                stack.push((mid + 1, b));
                stack.push((a, mid));
            }
            Err(e) => return Err(e),
        }
    }
    Ok(out)
}

/// The token logs of a range, proved complete. An `eth_getLogs` range answer can stop short: a
/// node behind the range's end (a lagging member of a load-balanced pool, or the endpoint a
/// failover moved to) answers with the logs it has and no error. It never skips a block below its
/// own head, so an answer is complete up to the last block it returned a log for; each block after
/// that (the answer's tail) is settled on its own. The header's `logsBloom` covers the address and
/// topics of every log in the block: when it rules out a Transfer of our contracts, the block has
/// none; otherwise (a real Transfer, or a bloom false positive) its logs are read by block hash,
/// an answer that is complete or an error. USDT moves in nearly every block on both chains, so the
/// tail is almost always empty and this costs nothing.
///
/// `headers` holds the headers this read already has (every block with EVM_NATIVE); the tail
/// headers still missing are fetched into it and must link to each other. Every returned log must
/// be in its block's bloom and name its block's hash, or the read fails (the nodes disagree).
async fn prove_complete(app: &App, contracts: &[Addr20], answers: Vec<LogsAnswer<Log>>, headers: &mut BTreeMap<u64, Header>) -> anyhow::Result<Vec<Log>> {
    let conc = app.cfg.fetch_concurrency;
    let mut logs: Vec<Log> = Vec::new();
    let mut tail: Vec<u64> = Vec::new();
    for a in answers {
        // logs come sorted by block: the last one is the highest block the node proved it had
        let start = a.logs.last().map_or(a.from, |l| l.block_number + 1);
        tail.extend(start..=a.to);
        logs.extend(a.logs);
    }

    let missing: Vec<u64> = tail.iter().copied().filter(|n| !headers.contains_key(n)).collect();
    if !missing.is_empty() {
        let fetched: Vec<Header> = futures::stream::iter(missing).map(|n| app.provider.header(n)).buffered(conc).try_collect().await?;
        for h in fetched {
            if let Some(p) = h.number.checked_sub(1).and_then(|n| headers.get(&n)) {
                anyhow::ensure!(h.parent_hash == p.hash, "block {} does not build on block {} — the nodes disagree", h.number, p.number);
            }
            if let Some(c) = headers.get(&(h.number + 1)) {
                anyhow::ensure!(c.parent_hash == h.hash, "block {} does not build on block {} — the nodes disagree", c.number, h.number);
            }
            headers.insert(h.number, h);
        }
    }

    for l in &logs {
        let Some(h) = headers.get(&l.block_number) else { continue };
        anyhow::ensure!(
            h.hash == l.block_hash,
            "log {}#{} names block hash {} for block {}, the block is {} — the nodes disagree",
            evm::h256_hex(&l.tx_hash),
            l.log_index,
            evm::h256_hex(&l.block_hash),
            l.block_number,
            evm::h256_hex(&h.hash)
        );
        let in_bloom = evm::bloom_contains(&h.logs_bloom, &l.address)
            && l.topics.iter().filter_map(|t| evm::parse_h256(t)).all(|t| evm::bloom_contains(&h.logs_bloom, &t));
        anyhow::ensure!(
            in_bloom,
            "log {}#{} of block {} is not in the block's logsBloom — the nodes disagree",
            evm::h256_hex(&l.tx_hash),
            l.log_index,
            l.block_number
        );
    }

    let mut unsure: Vec<(u64, H256)> = Vec::new();
    for n in &tail {
        let h = headers.get(n).ok_or_else(|| anyhow::anyhow!("block {n}: no header to prove its logs complete"))?;
        if model::bloom_may_hold_transfer(&h.logs_bloom, contracts) {
            unsure.push((h.number, h.hash));
        }
    }
    if !unsure.is_empty() {
        let blocks: Vec<u64> = unsure.iter().map(|(n, _)| *n).collect();
        let found: Vec<Vec<Log>> = futures::stream::iter(unsure)
            .map(|(n, h)| app.provider.block_transfer_logs(n, h, contracts))
            .buffered(conc)
            .try_collect()
            .await?;
        let extra: usize = found.iter().map(Vec::len).sum();
        if extra > 0 {
            tracing::info!(?blocks, logs = extra, "an eth_getLogs answer stopped short of its range (a node behind it) — the missing blocks were read by hash");
        } else {
            tracing::debug!(?blocks, "blocks after the last log that the bloom does not rule out: read by hash, none there");
        }
        logs.extend(found.into_iter().flatten());
        logs.sort_by_key(|l| (l.block_number, l.log_index));
    }
    Ok(logs)
}

/// Read blocks `from..=to`: token logs (proved complete), native candidates, the window insert +
/// match, receipts and timestamps of the matches. Any inconsistency between the answers (a block
/// that does not link to the one before it, a log whose block hash is not the block's) fails the
/// read: it is retried. A first block that does not build on the last block delivered is a
/// `BoundaryMismatch` (`step` rewinds when the node no longer has that block).
async fn read_range(app: &App, from: u64, to: u64, prev: Option<(u64, H256)>, head: u64) -> anyhow::Result<Prepared> {
    let cfg = &app.cfg;
    let conc = cfg.fetch_concurrency;
    let contracts: Vec<Addr20> = cfg.tokens.iter().map(|t| t.contract).collect();

    let answers = if contracts.is_empty() {
        Vec::new()
    } else {
        logs_split(from, to, |a, b| app.provider.transfer_logs(a, b, &contracts)).await?
    };
    // balances mode (and EVM_NATIVE=false) reads no block for native: headers only where the
    // completeness proof of the logs or a token match needs one
    let blocks: Vec<FullBlock> = if cfg.native_blocks() {
        futures::stream::iter(from..=to).map(|n| app.provider.block(n)).buffered(conc).try_collect().await?
    } else {
        Vec::new()
    };

    // The blocks must form one chain, continuing the previous range when this run read it.
    let mut parent = prev.filter(|(n, _)| n + 1 == from).map(|(_, h)| h);
    for b in &blocks {
        if let Some(p) = parent {
            if b.header.number == from && b.header.parent_hash != p {
                return Err(BoundaryMismatch { last: from - 1, ours: p, parent: b.header.parent_hash }.into());
            }
            anyhow::ensure!(
                b.header.parent_hash == p,
                "block {} does not build on the block before it (parent {} ≠ {}) — the nodes disagree",
                b.header.number,
                evm::h256_hex(&b.header.parent_hash),
                evm::h256_hex(&p)
            );
        }
        parent = Some(b.header.hash);
    }

    let mut headers: BTreeMap<u64, Header> = blocks.iter().map(|b| (b.header.number, b.header.clone())).collect();
    let logs = if contracts.is_empty() { Vec::new() } else { prove_complete(app, &contracts, answers, &mut headers).await? };

    let mut wblocks: Vec<WinBlock> = (from..=to)
        .map(|n| {
            let h = headers.get(&n);
            WinBlock { number: n, hash: h.map(|h| h.hash), ts_ms: h.map(|h| h.timestamp_ms), cands: Vec::new() }
        })
        .collect();
    for (wb, b) in wblocks.iter_mut().zip(&blocks) {
        wb.cands.extend(b.candidates.iter().map(Candidate::native));
    }
    let mut n_logs = 0u64;
    for log in &logs {
        let Some(t) = model::decode_transfer(log, &cfg.tokens)? else { continue };
        n_logs += 1;
        let wb = &mut wblocks[(log.block_number - from) as usize];
        match wb.hash {
            Some(h) => anyhow::ensure!(
                h == log.block_hash,
                "log {}#{} names block hash {} for block {}, the block is {} — the nodes disagree",
                evm::h256_hex(&log.tx_hash),
                log.log_index,
                evm::h256_hex(&log.block_hash),
                log.block_number,
                evm::h256_hex(&h)
            ),
            None => wb.hash = Some(log.block_hash),
        }
        // a zero-value Transfer moves nothing (address-poisoning spam)
        if evm::u256_is_zero(&t.value) {
            continue;
        }
        wb.cands.push(Candidate::token(log, &t));
    }
    for wb in &mut wblocks {
        wb.cands.sort_by_key(|c| (c.tx_index, c.log_index));
    }
    let last_hash = blocks.last().map(|b| b.header.hash);

    // Insert into the window and match under ONE lock hold (window.rs explains why).
    let mut hits: Vec<(Hit, u64)> = Vec::new();
    {
        let mut w = app.window.lock().unwrap_or_else(|p| p.into_inner());
        for wb in wblocks {
            let masks = app.matcher.owners_of(wb.cands.iter().map(|c| &c.to));
            for (c, mask) in wb.cands.iter().zip(masks) {
                if mask != 0 {
                    hits.push((Hit::of(&wb, c), mask));
                }
            }
            w.insert(wb);
        }
    }
    let matches = hits.len() as u64;

    // Token matches in blocks this read has no header of (EVM_NATIVE=false): one header each.
    let need_ts: Vec<u64> = {
        let mut s: Vec<u64> = hits.iter().filter(|(h, _)| h.ts_ms.is_none()).map(|(h, _)| h.block).collect();
        s.dedup();
        s
    };
    if !need_ts.is_empty() {
        let fetched: Vec<Header> = futures::stream::iter(need_ts).map(|n| app.provider.header(n)).buffered(conc).try_collect().await?;
        let by_num: BTreeMap<u64, Header> = fetched.into_iter().map(|h| (h.number, h)).collect();
        for (h, _) in hits.iter_mut().filter(|(h, _)| h.ts_ms.is_none()) {
            if let Some(hd) = by_num.get(&h.block) {
                if let Some(bh) = h.block_hash {
                    anyhow::ensure!(hd.hash == bh, "block {} header hash differs from its logs' block hash — the nodes disagree", h.block);
                }
                h.ts_ms = Some(hd.timestamp_ms);
            }
        }
    }

    // Receipts of the native matches (a reverted transaction moves nothing).
    // (futures built up front: a closure over borrowed hits trips the Send check of the spawned follower)
    let settling: Vec<_> = hits.iter().map(|(h, _)| settle(app, h)).collect();
    let settled: Vec<Option<i64>> = futures::stream::iter(settling).buffered(conc).try_collect().await?;

    let mut out = Vec::new();
    let mut reverted = 0u64;
    for ((hit, mask), ts) in hits.iter().zip(settled) {
        let Some(ts) = ts else {
            reverted += 1;
            tracing::info!(txid = %evm::h256_hex(&hit.cand.txid), block = hit.block, to = %evm::to_checksum(&hit.cand.to),
                "native transfer to a watched address reverted — not a deposit");
            continue;
        };
        let d = Deposit::from_hit(cfg, hit, ts, head)?;
        flag_reincluded(app, hit);
        let mut m = *mask;
        while m != 0 {
            let bit = m.trailing_zeros() as usize;
            m &= m - 1; // clear the lowest set bit
            out.push((d.clone(), bit));
        }
    }
    Ok(Prepared { from, to, out, done: 0, logs: n_logs, matches, reverted, last_hash })
}

/// Settle one matched candidate: a native transfer's receipt must be a success in the same block
/// (`Ok(None)`: it reverted); the timestamp comes from the block read or its header.
async fn settle(app: &App, hit: &Hit) -> anyhow::Result<Option<i64>> {
    if hit.cand.token.is_none() {
        let r = app.provider.receipt(&hit.cand.txid).await?;
        anyhow::ensure!(
            r.block_number == hit.block && hit.block_hash.is_none_or(|h| h == r.block_hash),
            "receipt of {} is in block {} ({}), the transaction was read in block {} — the nodes disagree",
            evm::h256_hex(&hit.cand.txid),
            r.block_number,
            evm::h256_hex(&r.block_hash),
            hit.block
        );
        if !r.success {
            return Ok(None);
        }
    }
    match hit.ts_ms {
        Some(ts) => Ok(Some(ts)),
        None => {
            let hd = app.provider.header(hit.block).await?;
            if let Some(bh) = hit.block_hash {
                anyhow::ensure!(hd.hash == bh, "block {} header hash differs from the one read before — the nodes disagree", hit.block);
            }
            Ok(Some(hd.timestamp_ms))
        }
    }
}

/// Emit what is left of a prepared range, then save the cursor. False (→ keep it pending, retry on
/// the next poll) if an XADD or the cursor save fails.
async fn deliver(app: &App, p: &mut Prepared) -> bool {
    while p.done < p.out.len() {
        let (d, ti) = &p.out[p.done];
        let Some(tenant) = app.tenants.get(*ti) else {
            // mask bits come from the matcher, seeded from app.tenants; guard rather than panic
            tracing::error!(bit = ti, block = d.block_num, "owner bit has no tenant — skipping");
            p.done += 1;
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
            block = d.block_num,
            stream = %tenant.stream,
            "deposit matched → emitting"
        );
        if let Err(e) = app.sink.emit(&tenant.stream, &tenant.name, d).await {
            tracing::warn!(tenant = %tenant.name, txid = %d.txid, block = d.block_num, "emit failed: {e:#} — holding the range, retrying on the next poll");
            return false;
        }
        app.stats.emitted.fetch_add(1, Ordering::Relaxed);
        p.done += 1;
    }
    match app.persist_cursor(p.to).await {
        Ok(_) => true,
        Err(e) => {
            tracing::warn!(block = p.to, "cursor save failed: {e:#} — retrying on the next poll");
            false
        }
    }
}

/// Which of a tenant's addresses a back-fill looks for.
pub enum Scope {
    /// These addresses only: a `/watch` push or a reload that found new ones.
    Only(HashSet<Addr20>),
    /// Every address of the tenant: its first successful load after the one at boot failed.
    Tenant,
}

/// Back-fill addresses that were just added to the matcher for tenant `idx`: match the recent
/// window against them and deliver what they received, in a background task. Must be called
/// AFTER they are in the matcher. The matching blocks are held (the saved cursor stays below them)
/// until delivered. Returns how many transfers were found.
pub fn backfill(app: &Arc<App>, idx: usize, scope: Scope) -> usize {
    let bit = 1u64 << idx;
    let hits = {
        let w = app.window.lock().unwrap_or_else(|p| p.into_inner());
        match &scope {
            Scope::Only(set) if set.is_empty() => return 0,
            Scope::Only(set) => w.scan(|c| set.contains(&c.to)),
            Scope::Tenant => w.scan(|c| app.matcher.owners(&c.to) & bit != 0),
        }
    };
    if hits.is_empty() {
        return 0;
    }
    app.hold(hits.iter().map(|h| h.block));
    let n = hits.len();
    let Some(tenant) = app.tenants.get(idx).cloned() else {
        tracing::error!(tenant_idx = idx, "back-fill: no such tenant");
        app.release(hits.iter().map(|h| h.block));
        return 0;
    };
    tracing::info!(tenant = %tenant.name, transfers = n, from = hits[0].block, "back-fill: recent transfers to newly watched addresses");
    let bf = app.clone();
    tokio::spawn(async move { deliver_backfill(bf, tenant, hits).await });
    n
}

/// Deliver back-filled transfers one by one, each retried until it is delivered (or found
/// reverted, or found to be of a block a reorg rewind replaced). Nothing else is dropped: while
/// one is outstanding its block holds the saved cursor.
async fn deliver_backfill(app: Arc<App>, tenant: Arc<Tenant>, hits: Vec<Hit>) {
    let mut backoff = Backoff::new(BACKFILL_RETRY_MIN, BACKFILL_RETRY_MAX);
    // Lower the saved cursor below these blocks first: if the process dies before they are
    // delivered, the restarted follower re-reads them with every address loaded.
    loop {
        match app.persist_cursor(app.last_block.load(Ordering::Relaxed)).await {
            Ok(_) => break,
            Err(e) => {
                let wait = backoff.next_delay();
                tracing::warn!(tenant = %tenant.name, retry_in_ms = wait.as_millis() as u64, "back-fill: cursor hold not saved: {e:#}");
                tokio::time::sleep(wait).await;
            }
        }
    }
    let (mut emitted, mut reverted, mut orphaned) = (0usize, 0usize, 0usize);
    for hit in &hits {
        backoff.reset();
        let mut attempt = 0u32;
        loop {
            attempt += 1;
            match backfill_one(&app, &tenant, hit, attempt).await {
                Ok(Backfilled::Emitted) => {
                    emitted += 1;
                    break;
                }
                Ok(Backfilled::Reverted) => {
                    reverted += 1;
                    break;
                }
                Ok(Backfilled::Orphaned) => {
                    orphaned += 1;
                    break;
                }
                Err(e) => {
                    let wait = backoff.next_delay();
                    let txid = evm::h256_hex(&hit.cand.txid);
                    if attempt >= 5 {
                        tracing::error!(tenant = %tenant.name, %txid, block = hit.block, attempt, retry_in_ms = wait.as_millis() as u64,
                            "back-fill still failing: {e:#} — the saved cursor stays below this block until it is delivered");
                    } else {
                        tracing::warn!(tenant = %tenant.name, %txid, block = hit.block, attempt, retry_in_ms = wait.as_millis() as u64, "back-fill failed: {e:#}");
                    }
                    tokio::time::sleep(wait).await;
                }
            }
        }
        app.release(std::iter::once(hit.block));
    }
    tracing::info!(tenant = %tenant.name, emitted, reverted, orphaned, "back-fill: done");
}

/// What became of one back-filled transfer.
enum Backfilled {
    Emitted,
    /// A reverted native transfer: not a deposit.
    Reverted,
    /// Its block is no longer the chain (a reorg rewind forgot it): the follower reads the chain
    /// again from the common block and finds the transfer wherever it is now.
    Orphaned,
}

/// Settle and emit one back-filled transfer, unless a reorg rewind replaced its block since the
/// window was scanned (checked on every attempt: a native transfer whose receipt moved to another
/// block would otherwise be retried forever, holding the saved cursor below it). `attempt` counts
/// from 1 (a re-included transfer is named on the first only).
async fn backfill_one(app: &App, tenant: &Tenant, hit: &Hit, attempt: u32) -> anyhow::Result<Backfilled> {
    let replaced = hit.block_hash.is_some_and(|h| app.window.lock().unwrap_or_else(|p| p.into_inner()).replaced(hit.block, &h));
    if replaced {
        tracing::error!(tenant = %tenant.name, txid = %evm::h256_hex(&hit.cand.txid), block = hit.block,
            "back-fill: the block of this transfer is no longer the chain (reorg) — dropped; the follower reads the chain again from the common block");
        return Ok(Backfilled::Orphaned);
    }
    let Some(ts) = settle(app, hit).await? else {
        app.stats.reverted.fetch_add(1, Ordering::Relaxed);
        tracing::info!(tenant = %tenant.name, txid = %evm::h256_hex(&hit.cand.txid), block = hit.block,
            "back-fill: native transfer reverted — not a deposit");
        return Ok(Backfilled::Reverted);
    };
    let d = Deposit::from_hit(&app.cfg, hit, ts, app.head.load(Ordering::Relaxed))?;
    if attempt == 1 {
        flag_reincluded(app, hit);
    }
    app.sink.emit(&tenant.stream, &tenant.name, &d).await?;
    app.stats.emitted.fetch_add(1, Ordering::Relaxed);
    tracing::info!(
        tenant = %tenant.name, asset = %d.asset, amount_raw = %d.amount_raw, to = %d.to_addr,
        txid = %d.txid, log_index = d.log_index, block = d.block_num,
        "back-fill: emitted deposit (consumer dedupes)"
    );
    Ok(Backfilled::Emitted)
}

#[cfg(test)]
mod tests {
    use super::*;
    use std::sync::Mutex;

    /// A fake node that refuses ranges wider than `limit` blocks and records every call.
    async fn fake_get(calls: &Mutex<Vec<(u64, u64)>>, limit: u64, a: u64, b: u64) -> anyhow::Result<Vec<u64>> {
        calls.lock().unwrap().push((a, b));
        if b - a + 1 > limit {
            return Err(RangeTooLarge(format!("{a}..{b}")).into());
        }
        Ok((a..=b).collect())
    }

    #[tokio::test]
    async fn range_splitting_halves_until_served_and_keeps_block_order() {
        let calls = Mutex::new(Vec::new());
        let got = logs_split(100, 109, |a, b| fake_get(&calls, 3, a, b)).await.unwrap();
        // each answer carries the range it covers (the completeness proof is per answer)
        let spans: Vec<(u64, u64)> = got.iter().map(|a| (a.from, a.to)).collect();
        assert_eq!(spans, vec![(100, 102), (103, 104), (105, 107), (108, 109)]);
        assert_eq!(got.into_iter().flat_map(|a| a.logs).collect::<Vec<_>>(), (100..=109).collect::<Vec<_>>());
        let calls = calls.into_inner().unwrap();
        assert_eq!(calls[0], (100, 109));
        // every served range is at most 3 blocks, visited left to right
        let served: Vec<(u64, u64)> = calls.iter().copied().filter(|(a, b)| b - a < 3).collect();
        assert_eq!(served, vec![(100, 102), (103, 104), (105, 107), (108, 109)]);
    }

    #[tokio::test]
    async fn one_call_when_the_node_serves_the_range() {
        let calls = Mutex::new(Vec::new());
        let got = logs_split(1, 50, |a, b| fake_get(&calls, 50, a, b)).await.unwrap();
        assert_eq!(calls.into_inner().unwrap(), vec![(1, 50)]);
        assert_eq!(got.len(), 1);
        assert_eq!((got[0].from, got[0].to, got[0].logs.len()), (1, 50, 50));
    }

    #[test]
    fn a_failed_read_backs_off_up_to_the_cap() {
        let poll = Duration::from_secs(3);
        let mut st = FollowerState::new(0);
        assert_eq!(st.next_poll_in(poll), poll);
        let waits: Vec<u64> = (1..=9)
            .map(|n| {
                st.failed_reads = n;
                st.next_poll_in(poll).as_secs()
            })
            .collect();
        assert_eq!(waits, vec![6, 12, 24, 48, 96, 192, 300, 300, 300]);
        st.failed_reads = u32::MAX;
        assert_eq!(st.next_poll_in(poll), READ_RETRY_MAX);
        // a poll interval above the cap is never shortened
        assert_eq!(st.next_poll_in(Duration::from_secs(600)), Duration::from_secs(600));
    }

    #[tokio::test]
    async fn a_refused_single_block_or_another_error_is_an_error() {
        let calls = Mutex::new(Vec::new());
        let e = logs_split(5, 6, |a, b| fake_get(&calls, 0, a, b)).await.unwrap_err();
        assert!(e.downcast_ref::<RangeTooLarge>().is_some());
        let e = logs_split(5, 6, |_, _| async { Err::<Vec<u64>, _>(anyhow::anyhow!("boom")) }).await.unwrap_err();
        assert_eq!(e.to_string(), "boom");
    }
}
