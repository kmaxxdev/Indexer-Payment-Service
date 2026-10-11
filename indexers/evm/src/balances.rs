//! Balances mode (`EVM_NATIVE_MODE=balances`, the default on every chain but Ethereum): native deposits found from the
//! balances of the watched deposit addresses instead of from every block.
//!
//! Every `EVM_BALANCE_SCAN_SECS` a round reads, at the followed (final) head B, the native balance
//! of every deposit address: one `eth_call` of the balance reader (`reader.rs`) per
//! `EVM_BALANCE_BATCH` addresses, every chunk at the same block number B. Each address keeps a
//! baseline: its balance at the block its deposits are accounted up to. Where a balance changed
//! since its baseline (block A), the block(s) of the change are found by bisecting
//! `eth_getBalance(addr, n)` over (A, B]; each such block is read with its transactions, and every
//! successful top-level transaction to the address with a value is a deposit, emitted exactly as
//! blocks mode emits it (txid, log_index -1, block, block_ts_ms), so the consumer dedupes it the
//! same way. The address's own transactions in those blocks (a sweep, the fee of a token sweep) are
//! accounted from their receipts (plus the OP-stack `l1Fee`); an increase that the block's top-level transactions do not
//! explain (BNB sent by a contract: an internal transfer) is not emitted but raised as an alert
//! (ERROR line, `/status` → `balances.alerts`, the minute line's `bal_alerts`) with the address,
//! the amount and the block, for an operator to credit by hand.
//!
//! Safety:
//! - Only final blocks: B is the head the follower follows (finalized by default).
//! - A baseline moves to B only after every deposit found below it was emitted; a read error, an
//!   RPC error while locating, a failed emit or an exhausted round budget leaves it where it was
//!   and the next round looks again over the longer interval (the consumer dedupes a re-emit).
//! - A round whose balance read fails changes nothing; rounds back off (doubling, at most 5 min).
//! - When the node no longer has the state of a block inside the interval, the interval's blocks
//!   are read whole instead (at most FALLBACK_MAX_BLOCKS); a longer one is an alert.
//! - Newly watched addresses (`/watch`, a reload, a cold load): their first read is the baseline.
//!   A first read above zero is searched back over the recent window (B − EVM_RECENT_BLOCKS), so a
//!   deposit made right after the address was issued, before it was watched, is still emitted.
//! - Baselines persist in the indexer's Dragonfly (`balstore.rs`): a restart neither re-emits nor
//!   re-alerts; an address that was not stored is treated as newly watched, searched back from the
//!   last saved round (or the window, whichever is older).
//!
//! What it cannot see: a deposit exactly cancelled within one round by an outgoing transfer of the
//! same address (deposit addresses only send sweeps of deposits already credited, which come
//! later). Cost: the reads grow with the watched set (200 000 addresses at 10 000 per call are 20
//! calls a round), a deposit costs ≈ log2(blocks per round) + 2 calls.

use std::collections::{HashMap, HashSet};
use std::future::Future;
use std::sync::atomic::{AtomicU64, Ordering};
use std::sync::{Arc, Mutex};
use std::time::Duration;

use futures::{StreamExt, TryStreamExt};
use num_bigint::{BigInt, Sign};

use crate::balstore::{Delta, Stored};
use crate::deposit::Deposit;
use crate::evm::{self, Addr20, H256, U256};
use crate::model::{BlockTxs, Receipt};
use crate::provider::{RangeTooLarge, StateUnavailable};
use crate::supervise::{retry_forever, Backoff};
use crate::window::{Candidate, Hit};
use crate::App;

/// `eth_getBalance` calls of one address's bisection; more means the balance moved in many
/// blocks of the interval, and the interval's blocks are read whole instead.
pub const JOB_CALL_MAX: u32 = 64;
/// `eth_getBalance` calls and fallback block reads of one round; the jobs beyond it wait for the
/// next round (their baselines stay).
pub const ROUND_CALL_MAX: u64 = 3_000;
/// The longest interval read block by block when its state is not available (or its balance moved
/// too often to bisect): 1 000 BSC blocks ≈ 7.5 min ≈ 20 000 credits. Longer: an alert.
pub const FALLBACK_MAX_BLOCKS: u64 = 1_000;
/// A first read whose look-back block has no state any more is searched from this many blocks
/// back instead (every node keeps at least the last 128 blocks' state).
pub const SHORT_LOOKBACK: u64 = 100;
/// A failed round is retried after the scan interval × 2ⁿ, at most this long.
pub const ROUND_RETRY_MAX: Duration = Duration::from_secs(300);
/// Alerts kept for `/status`.
pub const ALERTS_KEPT: usize = 50;

/// An address's baseline: its balance at block `at`, every deposit up to `at` accounted.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub struct Base {
    pub bal: U256,
    pub at: u64,
}

/// The scanner's state between rounds.
pub struct ScanState {
    /// The block of the last completed round (None before the first).
    pub round: Option<u64>,
    /// The round restored from the store at boot, until the first round after it: an address the
    /// store does not have was zero then, if it was watched then.
    restored: Option<u64>,
    pub base: HashMap<Addr20, Base>,
    /// Baselines below the round (their deposits not delivered yet).
    pub held: HashSet<Addr20>,
    /// Newly watched addresses whose first search did not finish: where it starts, and whether it
    /// began right after a restore.
    first_lo: HashMap<Addr20, (u64, bool)>,
    /// Addresses whose stored form changed since the last save.
    dirty: HashSet<Addr20>,
    /// Addresses per `eth_call` (halved for good when a node refuses a batch).
    pub batch: usize,
    /// Consecutive failed rounds (drives the backoff).
    pub failed_rounds: u32,
}

impl ScanState {
    pub fn new(batch: usize) -> Self {
        Self {
            round: None,
            restored: None,
            base: HashMap::new(),
            held: HashSet::new(),
            first_lo: HashMap::new(),
            dirty: HashSet::new(),
            batch: batch.max(1),
            failed_rounds: 0,
        }
    }

    /// The state the store holds (`ScanState::new` when it holds none).
    pub async fn restore(app: &App) -> anyhow::Result<Self> {
        let mut st = Self::new(app.cfg.balance_batch);
        if let Some(snap) = app.bal_store.load().await? {
            for e in snap.entries {
                if let Some(at) = e.at {
                    st.held.insert(e.addr);
                    st.base.insert(e.addr, Base { bal: e.bal, at });
                } else {
                    st.base.insert(e.addr, Base { bal: e.bal, at: snap.round });
                }
            }
            st.round = Some(snap.round);
            st.restored = Some(snap.round);
            tracing::info!(round = snap.round, stored = st.base.len(), held = st.held.len(), "balances: baselines restored");
        } else {
            tracing::info!("balances: no saved baselines — the first round reads every address as newly watched");
        }
        Ok(st)
    }

    /// How long to wait before the next round.
    pub fn next_round_in(&self, every: Duration) -> Duration {
        if self.failed_rounds == 0 {
            return every;
        }
        every.saturating_mul(1u32 << self.failed_rounds.min(16)).min(ROUND_RETRY_MAX.max(every))
    }

    pub fn nonzero(&self) -> usize {
        self.base.values().filter(|b| !evm::u256_is_zero(&b.bal)).count()
    }
}

/// One alert for `/status`: a balance change that was not emitted and needs an operator.
#[derive(Clone, Debug, serde::Serialize)]
pub struct BalanceAlert {
    /// `internal_transfer`: an increase no top-level transaction explains; `not_located`: the
    /// change could not be pinned to blocks (no state, interval too long).
    pub kind: &'static str,
    pub address: String,
    /// Wei, signed decimal.
    pub amount_raw: String,
    pub from_block: u64,
    pub to_block: u64,
    pub at_ms: u64,
}

/// What `/status` shows of the scanner.
#[derive(Clone, Debug, Default, serde::Serialize)]
pub struct BalanceStatus {
    pub round_block: Option<u64>,
    pub tracked: usize,
    pub nonzero: usize,
    pub held: usize,
    pub batch: usize,
    pub last_round_ms: u64,
    pub last_changed: usize,
    pub last_deposits: usize,
    pub last_deferred: usize,
    pub last_failed: usize,
}

/// A run of blocks whose balance changed, as bisection leaves it: the change happened in `block`.
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct Leaf {
    pub block: u64,
    pub before: U256,
    pub after: U256,
}

/// A bisection or a round ran out of calls. `round`: the round's budget (the job waits for the
/// next round); else the job's own (its balance moved in too many blocks: read them whole).
#[derive(Debug)]
pub struct Exhausted {
    pub round: bool,
}

impl std::fmt::Display for Exhausted {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        if self.round {
            write!(f, "the round's call budget is spent")
        } else {
            write!(f, "the balance moved in too many blocks to bisect")
        }
    }
}

impl std::error::Error for Exhausted {}

/// Find the blocks of (lo, hi] in which the balance changed, given its value at both ends, with
/// `get(n)` = the balance at block n. A sub-interval whose ends are equal is taken as unchanged
/// (see the module docs). Leaves come in block order. At most `max_calls` calls, else
/// `Exhausted { round: false }`; `get`'s errors (StateUnavailable, an exhausted round) pass through.
pub async fn bisect<F, Fut>(lo: u64, vlo: U256, hi: u64, vhi: U256, max_calls: u32, mut get: F) -> anyhow::Result<Vec<Leaf>>
where
    F: FnMut(u64) -> Fut,
    Fut: Future<Output = anyhow::Result<U256>>,
{
    anyhow::ensure!(lo < hi, "bisect: empty interval {lo}..{hi}");
    let mut leaves = Vec::new();
    let mut calls = 0u32;
    // the top of the stack is always the leftmost interval not settled yet
    let mut stack = vec![(lo, vlo, hi, vhi)];
    while let Some((l, vl, h, vh)) = stack.pop() {
        if vl == vh {
            continue;
        }
        if h == l + 1 {
            leaves.push(Leaf { block: h, before: vl, after: vh });
            continue;
        }
        if calls >= max_calls {
            return Err(Exhausted { round: false }.into());
        }
        calls += 1;
        let m = l + (h - l) / 2;
        let vm = get(m).await?;
        stack.push((m, vm, h, vh));
        stack.push((l, vl, m, vm));
    }
    Ok(leaves)
}

pub fn big(v: &U256) -> BigInt {
    BigInt::from_bytes_be(Sign::Plus, v)
}

/// What a set of blocks says about one address: its deposits (successful top-level transactions to
/// it with a value) and the change of its balance they and its own transactions explain.
#[derive(Debug, PartialEq)]
pub struct Accounting {
    pub hits: Vec<Hit>,
    pub explained: BigInt,
}

/// Does this transaction move `addr`'s balance (a receipt is needed)?
pub fn touches(addr: &Addr20, tx: &crate::model::Tx) -> bool {
    tx.from == *addr || (tx.to == Some(*addr) && !evm::u256_is_zero(&tx.value))
}

/// Account `addr` over `blocks` with the receipts of the transactions that touch it: + each
/// successful transfer to it, − each of its own transactions' value (if successful) and fee.
pub fn explain(addr: &Addr20, blocks: &[Arc<BlockTxs>], receipts: &HashMap<H256, Receipt>) -> anyhow::Result<Accounting> {
    let mut hits = Vec::new();
    let mut explained = BigInt::from(0);
    for b in blocks {
        for tx in b.txs.iter().filter(|t| touches(addr, t)) {
            let r = receipts.get(&tx.hash).ok_or_else(|| anyhow::anyhow!("no receipt for {}", evm::h256_hex(&tx.hash)))?;
            anyhow::ensure!(
                r.block_number == b.header.number && r.block_hash == b.header.hash,
                "receipt of {} is in block {} ({}), the transaction was read in block {} — the nodes disagree",
                evm::h256_hex(&tx.hash),
                r.block_number,
                evm::h256_hex(&r.block_hash),
                b.header.number
            );
            if tx.to == Some(*addr) && !evm::u256_is_zero(&tx.value) && r.success {
                explained += big(&tx.value);
                hits.push(Hit {
                    block: b.header.number,
                    block_hash: Some(b.header.hash),
                    ts_ms: Some(b.header.timestamp_ms),
                    cand: Candidate { txid: tx.hash, tx_index: tx.tx_index, log_index: -1, token: None, from: tx.from, to: *addr, value: tx.value },
                });
            }
            if tx.from == *addr {
                let used = r.gas_used.ok_or_else(|| anyhow::anyhow!("receipt of {} has no gasUsed", evm::h256_hex(&tx.hash)))?;
                let price = r
                    .effective_gas_price
                    .or(tx.gas_price)
                    .ok_or_else(|| anyhow::anyhow!("no gas price for {}", evm::h256_hex(&tx.hash)))?;
                explained -= big(&price) * BigInt::from(used);
                if let Some(l1) = &r.l1_fee {
                    explained -= big(l1);
                }
                if r.success {
                    explained -= big(&tx.value);
                }
            }
        }
    }
    hits.sort_by_key(|h| (h.block, h.cand.tx_index));
    Ok(Accounting { hits, explained })
}

/// One address to look at this round.
#[derive(Clone, Debug)]
struct Job {
    addr: Addr20,
    /// None: newly watched (its value at `lo` is read first).
    vlo: Option<U256>,
    lo: u64,
    cur: U256,
    /// A newly read address right after a restore: it was zero at the saved round if it was
    /// watched then, so a balance found where the look-back had to be shortened is an alert.
    after_restore: bool,
}

enum Outcome {
    /// Everything up to the round is accounted: the baseline moves to the round.
    Done { deposits: usize },
    /// Not finished (the round's budget, an RPC or emit error): the baseline stays.
    Pending { why: String, budget: bool },
}

/// What one round shares between its jobs.
struct Ctx<'a> {
    app: &'a App,
    b: u64,
    budget: AtomicU64,
    blocks: Mutex<HashMap<u64, Arc<tokio::sync::OnceCell<Arc<BlockTxs>>>>>,
    /// Newly read addresses that already held a balance where the look-back starts.
    preexisting: AtomicU64,
    /// Newly read addresses whose look-back was shortened (no state at the window's start).
    shortened: AtomicU64,
}

impl Ctx<'_> {
    fn spend(&self) -> anyhow::Result<()> {
        let left = self.budget.fetch_update(Ordering::Relaxed, Ordering::Relaxed, |v| v.checked_sub(1));
        left.map(|_| ()).map_err(|_| Exhausted { round: true }.into())
    }

    async fn balance(&self, a: &Addr20, n: u64) -> anyhow::Result<U256> {
        self.spend()?;
        self.app.provider.balance_at(a, n).await
    }

    /// Block `n` with every transaction, read once per round however many addresses need it.
    async fn block(&self, n: u64) -> anyhow::Result<Arc<BlockTxs>> {
        let cell = self.blocks.lock().unwrap_or_else(|p| p.into_inner()).entry(n).or_default().clone();
        let b = cell.get_or_try_init(|| async { self.app.provider.block_txs(n).await.map(Arc::new) }).await?;
        Ok(b.clone())
    }

    async fn receipts(&self, addr: &Addr20, blocks: &[Arc<BlockTxs>]) -> anyhow::Result<HashMap<H256, Receipt>> {
        let hashes: Vec<H256> = blocks.iter().flat_map(|b| b.txs.iter().filter(|t| touches(addr, t)).map(|t| t.hash)).collect();
        let conc = self.app.cfg.fetch_concurrency;
        // (futures built up front: a closure in the stream trips the Send check of the spawned task)
        let futs: Vec<_> = hashes.iter().map(|h| self.app.provider.receipt(h)).collect();
        let got: Vec<Receipt> = futures::stream::iter(futs).buffered(conc).try_collect().await?;
        Ok(got.into_iter().map(|r| (r.tx_hash, r)).collect())
    }
}

fn signed(v: &BigInt) -> String {
    v.to_str_radix(10)
}

/// Raise an alert: an ERROR line, the counters, the list in `/status`.
fn alert(app: &App, kind: &'static str, addr: &Addr20, amount: &BigInt, from_block: u64, to_block: u64, why: &str) {
    let address = evm::to_checksum(addr);
    tracing::error!(
        kind,
        address = %address,
        amount_raw = %signed(amount),
        from_block,
        to_block,
        "BALANCE ALERT: {why} — not emitted; check the address on an explorer and credit by hand if it is a player's deposit"
    );
    app.stats.alert();
    let mut a = app.bal_alerts.lock().unwrap_or_else(|p| p.into_inner());
    if a.len() >= ALERTS_KEPT {
        a.pop_front();
    }
    a.push_back(BalanceAlert { kind, address, amount_raw: signed(amount), from_block, to_block, at_ms: crate::now_ms() });
}

/// Account blocks for `addr` against the balance change they must explain: the deposits found, and
/// an alert for an increase they do not explain.
async fn account(ctx: &Ctx<'_>, addr: &Addr20, blocks: Vec<Arc<BlockTxs>>, change: &BigInt, from_block: u64, to_block: u64) -> anyhow::Result<Vec<Hit>> {
    let receipts = ctx.receipts(addr, &blocks).await?;
    let acc = explain(addr, &blocks, &receipts)?;
    let unexplained = change - &acc.explained;
    if unexplained > BigInt::from(0) {
        let where_ = if from_block == to_block { format!("block {to_block}") } else { format!("blocks {from_block}..={to_block}") };
        alert(
            ctx.app,
            "internal_transfer",
            addr,
            &unexplained,
            from_block,
            to_block,
            &format!("the balance rose by {} wei more in {where_} than its top-level transactions explain (native coin sent by a contract: an internal transfer)", signed(&unexplained)),
        );
    } else if unexplained < BigInt::from(0) {
        tracing::warn!(address = %evm::to_checksum(addr), amount_raw = %signed(&unexplained), from_block, to_block,
            "balances: the balance fell more than the address's own transactions explain — nothing to emit");
    }
    Ok(acc.hits)
}

/// Read (lo, hi] block by block and account it whole (the state is gone or the balance moved too
/// often to bisect). Ok(None) when the interval is longer than FALLBACK_MAX_BLOCKS.
async fn read_whole(ctx: &Ctx<'_>, addr: &Addr20, lo: u64, vlo: &U256, hi: u64, cur: &U256) -> anyhow::Result<Option<Vec<Hit>>> {
    if hi - lo > FALLBACK_MAX_BLOCKS {
        return Ok(None);
    }
    for _ in lo + 1..=hi {
        ctx.spend()?;
    }
    let conc = ctx.app.cfg.fetch_concurrency;
    let futs: Vec<_> = (lo + 1..=hi).map(|n| ctx.block(n)).collect();
    let blocks: Vec<Arc<BlockTxs>> = futures::stream::iter(futs).buffered(conc).try_collect().await?;
    for w in blocks.windows(2) {
        anyhow::ensure!(w[1].header.parent_hash == w[0].header.hash, "block {} does not build on block {} — the nodes disagree", w[1].header.number, w[0].header.number);
    }
    let change = big(cur) - big(vlo);
    Ok(Some(account(ctx, addr, blocks, &change, lo + 1, hi).await?))
}

/// Find and account every change of `addr`'s balance in (lo, hi]: bisection to the blocks, or the
/// whole interval when the state is gone or the balance moved too often. When the change cannot
/// be located (no state and the interval is longer than FALLBACK_MAX_BLOCKS) an alert is raised and
/// nothing is returned: the baseline moves on, the operator has the alert. (A job that fails after
/// raising an alert raises it again on its next try.)
async fn locate(ctx: &Ctx<'_>, addr: &Addr20, lo: u64, vlo: U256, cur: U256) -> anyhow::Result<Vec<Hit>> {
    let hi = ctx.b;
    let leaves = bisect(lo, vlo, hi, cur, JOB_CALL_MAX, |n| ctx.balance(addr, n)).await;
    let why = match leaves {
        Ok(leaves) => {
            let mut hits = Vec::new();
            for leaf in leaves {
                let b = ctx.block(leaf.block).await?;
                let change = big(&leaf.after) - big(&leaf.before);
                hits.extend(account(ctx, addr, vec![b], &change, leaf.block, leaf.block).await?);
            }
            return Ok(hits);
        }
        Err(e) if e.downcast_ref::<StateUnavailable>().is_some() => format!("the node has no state inside the interval ({e:#})"),
        Err(e) if e.downcast_ref::<Exhausted>().is_some_and(|x| !x.round) => "the balance moved in too many blocks to bisect".to_string(),
        Err(e) => return Err(e),
    };
    tracing::info!(address = %evm::to_checksum(addr), from = lo + 1, to = hi, "balances: {why} — reading the interval's blocks");
    match read_whole(ctx, addr, lo, &vlo, hi, &cur).await? {
        Some(hits) => Ok(hits),
        None => {
            alert(
                ctx.app,
                "not_located",
                addr,
                &(big(&cur) - big(&vlo)),
                lo + 1,
                hi,
                &format!("the balance changed by {} wei and {why}; the interval is longer than {FALLBACK_MAX_BLOCKS} blocks", signed(&(big(&cur) - big(&vlo)))),
            );
            Ok(Vec::new())
        }
    }
}

/// Emit what a job found (every owning tenant), in block order. Err on the first failed emit.
async fn emit(ctx: &Ctx<'_>, addr: &Addr20, hits: &[Hit]) -> anyhow::Result<usize> {
    let app = ctx.app;
    let mask = app.matcher.owners(addr);
    let mut n = 0;
    for hit in hits {
        let ts = hit.ts_ms.unwrap_or(0);
        let d = Deposit::from_hit(&app.cfg, hit, ts, ctx.b)?;
        let mut m = mask;
        while m != 0 {
            let bit = m.trailing_zeros() as usize;
            m &= m - 1;
            let Some(tenant) = app.tenants.get(bit) else {
                tracing::error!(bit, block = d.block_num, "owner bit has no tenant — skipping");
                continue;
            };
            tracing::info!(
                tenant = %tenant.name, network = %d.network, asset = %d.asset, amount_raw = %d.amount_raw, decimals = d.decimals,
                to = %d.to_addr, from = d.from_addr.as_deref().unwrap_or("-"), txid = %d.txid, log_index = d.log_index,
                block = d.block_num, stream = %tenant.stream, source = "balances",
                "deposit matched → emitting"
            );
            app.sink.emit(&tenant.stream, &tenant.name, &d).await?;
            app.stats.emitted.fetch_add(1, Ordering::Relaxed);
            n += 1;
        }
        app.stats.matches.fetch_add(1, Ordering::Relaxed);
    }
    Ok(n)
}

async fn process(ctx: &Ctx<'_>, job: &Job) -> Outcome {
    match run_job(ctx, job).await {
        Ok(deposits) => Outcome::Done { deposits },
        Err(e) => {
            let budget = e.downcast_ref::<Exhausted>().is_some_and(|x| x.round);
            Outcome::Pending { why: format!("{e:#}"), budget }
        }
    }
}

async fn run_job(ctx: &Ctx<'_>, job: &Job) -> anyhow::Result<usize> {
    let addr = &job.addr;
    let (lo, vlo) = match job.vlo {
        Some(v) => (job.lo, v),
        None => {
            // newly watched with a balance: search back from the window's start
            let no_state = |e: &anyhow::Error| e.downcast_ref::<StateUnavailable>().is_some();
            let (lo, v, shortened) = match ctx.balance(addr, job.lo).await {
                Ok(v) => (job.lo, v, false),
                Err(e) if no_state(&e) && ctx.b.saturating_sub(SHORT_LOOKBACK) > job.lo => {
                    let short = ctx.b.saturating_sub(SHORT_LOOKBACK);
                    ctx.shortened.fetch_add(1, Ordering::Relaxed);
                    match ctx.balance(addr, short).await {
                        Ok(v) => (short, v, true),
                        // no state at all (a node that serves the latest blocks only): the
                        // balance read now is the baseline, nothing searched
                        Err(e) if no_state(&e) => (ctx.b, job.cur, true),
                        Err(e) => return Err(e),
                    }
                }
                // the same, when the look-back is already shorter than SHORT_LOOKBACK
                Err(e) if no_state(&e) => {
                    ctx.shortened.fetch_add(1, Ordering::Relaxed);
                    (ctx.b, job.cur, true)
                }
                Err(e) => return Err(e),
            };
            if !evm::u256_is_zero(&v) {
                if shortened && job.after_restore {
                    alert(
                        ctx.app,
                        "not_located",
                        addr,
                        &big(&v),
                        job.lo + 1,
                        lo,
                        &format!(
                            "the address held {} wei at block {lo} and the node has no state at block {} to search from (a deposit while the indexer was down?)",
                            evm::u256_to_dec(&v),
                            job.lo
                        ),
                    );
                } else {
                    ctx.preexisting.fetch_add(1, Ordering::Relaxed);
                    tracing::debug!(address = %evm::to_checksum(addr), block = lo, balance = %evm::u256_to_dec(&v),
                        "balances: newly read address already held a balance where the look-back starts — what arrived before is not searched");
                }
            }
            (lo, v)
        }
    };
    if vlo == job.cur || lo >= ctx.b {
        return Ok(0);
    }
    let hits = locate(ctx, addr, lo, vlo, job.cur).await?;
    emit(ctx, addr, &hits).await
}

/// What a round did.
#[derive(Clone, Debug, Default, PartialEq, Eq)]
pub struct RoundReport {
    /// The round block (None: the head has not moved since the last round).
    pub block: Option<u64>,
    pub addresses: usize,
    pub changed: usize,
    pub deposits: usize,
    pub deferred: usize,
    pub failed: usize,
}

/// The head this round reads at: the follower's (fresh), else polled here.
async fn round_head(app: &App) -> anyhow::Result<u64> {
    let polled = app.head_polled_at_ms.load(Ordering::Relaxed);
    let fresh = (app.cfg.poll_interval * 2).max(Duration::from_secs(10)).as_millis() as u64;
    if polled == 0 || crate::now_ms().saturating_sub(polled) > fresh {
        return crate::follower::poll_head(app).await;
    }
    Ok(app.head.load(Ordering::Relaxed))
}

/// Read every address's balance at `b`, `batch` per call (concurrently), every call at `b`. A
/// batch the node refuses is halved until served; the size served becomes the batch for good.
async fn read_balances(app: &App, b: u64, addrs: &[Addr20], batch: &mut usize) -> anyhow::Result<Vec<U256>> {
    let conc = app.cfg.fetch_concurrency;
    let size = (*batch).max(1);
    let futs: Vec<_> = addrs.chunks(size).map(|c| read_chunk(app, b, c)).collect();
    let read: Vec<(Vec<U256>, Option<usize>)> = futures::stream::iter(futs).buffered(conc).try_collect().await?;
    let mut out = Vec::with_capacity(addrs.len());
    for (v, served) in read {
        if let Some(s) = served {
            if s < *batch {
                tracing::warn!(from = *batch, to = s, "balances: the node refused a batch — reading {s} addresses per eth_call from now on (EVM_BALANCE_BATCH)");
                *batch = s;
            }
        }
        out.extend(v);
    }
    anyhow::ensure!(out.len() == addrs.len(), "balances: {} balances for {} addresses", out.len(), addrs.len());
    Ok(out)
}

/// One chunk, halved while the node refuses it. Returns the balances and, when it was split, the
/// largest size served.
async fn read_chunk(app: &App, b: u64, addrs: &[Addr20]) -> anyhow::Result<(Vec<U256>, Option<usize>)> {
    let mut out = Vec::with_capacity(addrs.len());
    let mut served: Option<usize> = None;
    let mut split = false;
    let mut stack = vec![(0usize, addrs.len())];
    while let Some((a, z)) = stack.pop() {
        match app.provider.balances_at(b, &addrs[a..z]).await {
            Ok(v) => {
                if split {
                    served = Some(served.map_or(z - a, |s| s.max(z - a)));
                }
                out.extend(v);
            }
            Err(e) if z - a > 1 && e.downcast_ref::<RangeTooLarge>().is_some() => {
                split = true;
                let mid = a + (z - a) / 2;
                stack.push((mid, z));
                stack.push((a, mid));
            }
            Err(e) => return Err(e),
        }
    }
    Ok((out, served))
}

/// One round: read every deposit address at the head, locate and emit what changed, move the
/// baselines that are settled, save. Err when the balance read fails (nothing changes then).
pub async fn round(app: &App, st: &mut ScanState) -> anyhow::Result<RoundReport> {
    let b = round_head(app).await?;
    if st.round.is_some_and(|r| b <= r) {
        return Ok(RoundReport::default());
    }
    let addrs = app.matcher.deposit_addresses();
    let bals = read_balances(app, b, &addrs, &mut st.batch).await?;

    // forget what is no longer watched
    {
        let watched: HashSet<&Addr20> = addrs.iter().collect();
        let dirty = &mut st.dirty;
        st.base.retain(|a, _| {
            let keep = watched.contains(a);
            if !keep {
                dirty.insert(*a);
            }
            keep
        });
        st.held.retain(|a| watched.contains(a));
        st.first_lo.retain(|a, _| watched.contains(a));
    }

    let window_lo = b.saturating_sub(app.cfg.recent_blocks);
    let first_lo = match st.restored {
        Some(r) => window_lo.min(r),
        None => window_lo,
    };
    let mut jobs: Vec<Job> = Vec::new();
    for (addr, cur) in addrs.iter().zip(bals) {
        match st.base.get_mut(addr) {
            Some(base) if base.bal == cur => {
                if base.at != b {
                    base.at = b;
                    if st.held.remove(addr) {
                        st.dirty.insert(*addr);
                    }
                }
            }
            Some(base) => jobs.push(Job { addr: *addr, vlo: Some(base.bal), lo: base.at, cur, after_restore: false }),
            None if evm::u256_is_zero(&cur) => {
                st.base.insert(*addr, Base { bal: cur, at: b });
                st.first_lo.remove(addr);
            }
            None => match st.first_lo.get(addr) {
                Some(&(lo, after_restore)) => jobs.push(Job { addr: *addr, vlo: None, lo, cur, after_restore }),
                None => jobs.push(Job { addr: *addr, vlo: None, lo: first_lo, cur, after_restore: st.restored.is_some() }),
            },
        }
    }

    let ctx = Ctx {
        app,
        b,
        budget: AtomicU64::new(ROUND_CALL_MAX),
        blocks: Mutex::new(HashMap::new()),
        preexisting: AtomicU64::new(0),
        shortened: AtomicU64::new(0),
    };
    let c = &ctx;
    let conc = app.cfg.fetch_concurrency;
    let futs: Vec<_> = jobs
        .into_iter()
        .map(move |j| async move {
            let o = process(c, &j).await;
            (j, o)
        })
        .collect();
    let outcomes: Vec<(Job, Outcome)> = futures::stream::iter(futs).buffer_unordered(conc).collect().await;

    let mut rep = RoundReport { block: Some(b), addresses: addrs.len(), changed: outcomes.len(), ..Default::default() };
    let mut budget_left = 0usize;
    for (job, o) in outcomes {
        match o {
            Outcome::Done { deposits } => {
                rep.deposits += deposits;
                st.base.insert(job.addr, Base { bal: job.cur, at: b });
                st.held.remove(&job.addr);
                st.first_lo.remove(&job.addr);
                st.dirty.insert(job.addr);
            }
            Outcome::Pending { why, budget } => {
                if budget {
                    rep.deferred += 1;
                    budget_left += 1;
                } else {
                    rep.failed += 1;
                    tracing::warn!(address = %evm::to_checksum(&job.addr), from = job.lo + 1, to = b, "balances: {why} — the baseline stays, retried next round");
                }
                match job.vlo {
                    Some(_) => {
                        st.held.insert(job.addr);
                        st.dirty.insert(job.addr);
                    }
                    None => {
                        st.first_lo.insert(job.addr, (job.lo, job.after_restore));
                    }
                }
            }
        }
    }
    let (pre, short) = (ctx.preexisting.load(Ordering::Relaxed), ctx.shortened.load(Ordering::Relaxed));
    if short > 0 {
        tracing::warn!(addresses = short, "balances: newly read addresses — the node has no state where the look-back starts (EVM_RECENT_BLOCKS back); searched back {SHORT_LOOKBACK} blocks only, or not at all when it has none of those either (use an endpoint that keeps recent state)");
    }
    if pre > 0 {
        tracing::info!(addresses = pre, "balances: newly read addresses already held a balance where the look-back starts (dust, an old deposit): that balance is their baseline");
    }
    if budget_left > 0 {
        tracing::warn!(deferred = budget_left, budget = ROUND_CALL_MAX, "balances: the round's call budget is spent — the other changed addresses wait for the next round");
    }
    st.round = Some(b);
    st.restored = None;
    save(app, st, b).await;
    app.stats.rounds.fetch_add(1, Ordering::Relaxed);
    if rep.changed > 0 {
        tracing::info!(block = b, addresses = rep.addresses, changed = rep.changed, deposits = rep.deposits, deferred = rep.deferred, failed = rep.failed, "balances: round");
    }
    Ok(rep)
}

/// Write what changed since the last save (with the round block, atomically). A failed save keeps
/// it for the next round: a restart before then searches those addresses again (the consumer
/// dedupes a re-emit).
async fn save(app: &App, st: &mut ScanState, b: u64) {
    let mut d = Delta { round: b, ..Default::default() };
    for a in &st.dirty {
        match st.base.get(a) {
            Some(bs) if bs.at == b && evm::u256_is_zero(&bs.bal) => d.delete.push(*a),
            Some(bs) => d.upsert.push(Stored { addr: *a, bal: bs.bal, at: (bs.at != b).then_some(bs.at) }),
            None => d.delete.push(*a),
        }
    }
    match app.bal_store.save(&d).await {
        Ok(()) => st.dirty.clear(),
        Err(e) => tracing::warn!(pending = st.dirty.len(), "balances: saving the baselines failed: {e:#} — retried after the next round"),
    }
}

/// The scanner loop (supervised, as the follower).
pub async fn run(app: Arc<App>) -> anyhow::Result<()> {
    // the first start only: a scanner that keeps being restarted must not look fresh to /health
    let _ = app.bal_started_ms.compare_exchange(0, crate::now_ms(), Ordering::Relaxed, Ordering::Relaxed);
    let mut st = retry_forever("balances: restore baselines", Backoff::new(Duration::from_secs(1), Duration::from_secs(60)), || ScanState::restore(&app)).await;
    tracing::info!(every_secs = app.cfg.balance_scan.as_secs(), batch = st.batch, "balances: scanning the deposit addresses for native deposits");
    loop {
        let t0 = std::time::Instant::now();
        match round(&app, &mut st).await {
            Ok(rep) => {
                st.failed_rounds = 0;
                app.bal_last_ok_ms.store(crate::now_ms(), Ordering::Relaxed);
                let mut s = app.bal_status.lock().unwrap_or_else(|p| p.into_inner());
                s.round_block = st.round;
                s.tracked = st.base.len();
                s.nonzero = st.nonzero();
                s.held = st.held.len();
                s.batch = st.batch;
                if rep.block.is_some() {
                    s.last_round_ms = t0.elapsed().as_millis() as u64;
                    s.last_changed = rep.changed;
                    s.last_deposits = rep.deposits;
                    s.last_deferred = rep.deferred;
                    s.last_failed = rep.failed;
                }
            }
            Err(e) => {
                st.failed_rounds = st.failed_rounds.saturating_add(1);
                tracing::warn!(failures = st.failed_rounds, retry_in_ms = st.next_round_in(app.cfg.balance_scan).as_millis() as u64,
                    "balances: round failed: {e:#} — no baseline moved");
            }
        }
        let wait = st.next_round_in(app.cfg.balance_scan).saturating_sub(if st.failed_rounds == 0 { t0.elapsed() } else { Duration::ZERO });
        tokio::time::sleep(wait).await;
    }
}

/// `/health`'s part: Err when no balance round succeeded for `stale_ms` (since the scanner
/// started, if it never did).
pub fn balance_verdict(started_ms: u64, last_ok_ms: u64, now_ms: u64, stale_ms: u64) -> Result<(), String> {
    if started_ms == 0 {
        return Err("balance scanner not started".into());
    }
    let since = last_ok_ms.max(started_ms);
    let idle = now_ms.saturating_sub(since);
    if idle > stale_ms {
        return Err(if last_ok_ms == 0 {
            format!("no balance round has succeeded in {}s", idle / 1000)
        } else {
            format!("no successful balance round for {}s", idle / 1000)
        });
    }
    Ok(())
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::model::{Header, Tx};
    use std::sync::atomic::AtomicU32;

    fn u(n: u128) -> U256 {
        let mut w = [0u8; 32];
        w[16..].copy_from_slice(&n.to_be_bytes());
        w
    }

    /// A balance history: `changes` = (block, signed change); the balance at n sums those ≤ n.
    struct Hist {
        start: i128,
        changes: Vec<(u64, i128)>,
        calls: AtomicU32,
        /// Blocks below this have no state.
        pruned_below: u64,
    }

    impl Hist {
        fn new(start: i128, changes: &[(u64, i128)]) -> Self {
            Self { start, changes: changes.to_vec(), calls: AtomicU32::new(0), pruned_below: 0 }
        }
        fn at(&self, n: u64) -> U256 {
            u((self.start + self.changes.iter().filter(|(b, _)| *b <= n).map(|(_, c)| c).sum::<i128>()) as u128)
        }
        async fn get(&self, n: u64) -> anyhow::Result<U256> {
            self.calls.fetch_add(1, Ordering::Relaxed);
            if n < self.pruned_below {
                return Err(StateUnavailable(format!("missing trie node at {n}")).into());
            }
            Ok(self.at(n))
        }
        async fn run(&self, lo: u64, hi: u64, max: u32) -> anyhow::Result<Vec<Leaf>> {
            bisect(lo, self.at(lo), hi, self.at(hi), max, |n| self.get(n)).await
        }
    }

    fn blocks(leaves: &[Leaf]) -> Vec<u64> {
        leaves.iter().map(|l| l.block).collect()
    }

    #[tokio::test]
    async fn one_deposit_is_found_in_about_log2_calls() {
        let h = Hist::new(0, &[(1_037, 5)]);
        let leaves = h.run(1_000, 1_067, 64).await.unwrap();
        assert_eq!(leaves, vec![Leaf { block: 1_037, before: u(0), after: u(5) }]);
        assert!(h.calls.load(Ordering::Relaxed) <= 7, "{} calls for 67 blocks", h.calls.load(Ordering::Relaxed));
    }

    #[tokio::test]
    async fn two_deposits_in_one_interval_are_both_found() {
        let h = Hist::new(3, &[(1_010, 5), (1_050, 7)]);
        let leaves = h.run(1_000, 1_067, 64).await.unwrap();
        assert_eq!(blocks(&leaves), vec![1_010, 1_050]);
        assert_eq!((leaves[1].before, leaves[1].after), (u(8), u(15)));
        // two in adjacent blocks, and one at each end of the interval
        let h = Hist::new(0, &[(1_001, 1), (1_002, 1), (1_067, 1)]);
        assert_eq!(blocks(&h.run(1_000, 1_067, 64).await.unwrap()), vec![1_001, 1_002, 1_067]);
    }

    #[tokio::test]
    async fn a_decrease_and_a_deposit_in_one_interval() {
        // a sweep then a new deposit: the net change is negative, both blocks are found
        let h = Hist::new(100, &[(1_020, -100), (1_040, 30)]);
        let leaves = h.run(1_000, 1_067, 64).await.unwrap();
        assert_eq!(blocks(&leaves), vec![1_020, 1_040]);
        assert!(leaves[0].after < leaves[0].before && leaves[1].after > leaves[1].before);
        // a plain decrease is one leaf too (the block is read to account the sweep)
        let h = Hist::new(100, &[(1_030, -99)]);
        assert_eq!(blocks(&h.run(1_000, 1_067, 64).await.unwrap()), vec![1_030]);
    }

    #[tokio::test]
    async fn the_budget_and_the_state_stop_a_bisection() {
        let h = Hist::new(0, &(1..=60).map(|i| (1_000 + i, 1)).collect::<Vec<_>>());
        let e = h.run(1_000, 1_067, 8).await.unwrap_err();
        assert!(e.downcast_ref::<Exhausted>().is_some_and(|x| !x.round));
        let mut h = Hist::new(0, &[(1_037, 5)]);
        h.pruned_below = 1_040;
        let e = h.run(1_000, 1_067, 64).await.unwrap_err();
        assert!(e.downcast_ref::<StateUnavailable>().is_some());
        // an unchanged interval costs nothing
        let h = Hist::new(9, &[]);
        assert!(h.run(1_000, 1_067, 64).await.unwrap().is_empty());
        assert_eq!(h.calls.load(Ordering::Relaxed), 0);
    }

    fn block(n: u64, txs: Vec<Tx>) -> Arc<BlockTxs> {
        Arc::new(BlockTxs { header: Header { number: n, hash: [n as u8; 32], parent_hash: [0; 32], timestamp_ms: n as i64 * 1000, logs_bloom: [0; 256] }, txs })
    }

    fn tx(tag: u8, idx: u32, from: u8, to: Option<u8>, value: u128) -> Tx {
        Tx { hash: [tag; 32], tx_index: idx, from: [from; 20], to: to.map(|t| [t; 20]), value: u(value), gas_price: Some(u(2)) }
    }

    fn receipt(tag: u8, n: u64, ok: bool, gas: Option<u64>) -> (H256, Receipt) {
        ([tag; 32], Receipt { success: ok, block_number: n, block_hash: [n as u8; 32], tx_hash: [tag; 32], gas_used: gas, effective_gas_price: Some(u(3)), l1_fee: None })
    }

    const X: Addr20 = [0x11; 20];

    #[test]
    fn a_deposit_and_the_addresses_own_spending_are_accounted() {
        // block 7: 50 wei to X (ok), 9 wei to X (reverted), a sweep of 20 from X (ok, 21000 gas at 3),
        // an unrelated transfer, a value-0 call to X
        let b = block(7, vec![tx(1, 0, 0x55, Some(0x11), 50), tx(2, 1, 0x55, Some(0x11), 9), tx(3, 2, 0x11, Some(0x99), 20), tx(4, 3, 0x55, Some(0x66), 1), tx(5, 4, 0x55, Some(0x11), 0)]);
        let receipts: HashMap<H256, Receipt> = [receipt(1, 7, true, Some(21_000)), receipt(2, 7, false, Some(21_000)), receipt(3, 7, true, Some(21_000))].into_iter().collect();
        let acc = explain(&X, std::slice::from_ref(&b), &receipts).unwrap();
        assert_eq!(acc.hits.len(), 1);
        let h = &acc.hits[0];
        assert_eq!((h.block, h.block_hash, h.ts_ms, h.cand.log_index, h.cand.token), (7, Some([7; 32]), Some(7_000), -1, None));
        assert_eq!((h.cand.txid, h.cand.from, h.cand.to, h.cand.value), ([1; 32], [0x55; 20], X, u(50)));
        assert_eq!(acc.explained, BigInt::from(50 - 20 - 21_000 * 3));
        // a receipt from another block: the nodes disagree
        let bad: HashMap<H256, Receipt> = [receipt(1, 8, true, Some(21_000)), receipt(2, 7, false, Some(1)), receipt(3, 7, true, Some(1))].into_iter().collect();
        assert!(explain(&X, std::slice::from_ref(&b), &bad).is_err());
        // a missing receipt, or a spending without gasUsed, is an error, never a guess
        assert!(explain(&X, std::slice::from_ref(&b), &HashMap::new()).is_err());
        let nogas: HashMap<H256, Receipt> = [receipt(1, 7, true, Some(1)), receipt(2, 7, false, Some(1)), receipt(3, 7, true, None)].into_iter().collect();
        assert!(explain(&X, &[b], &nogas).is_err());
    }

    #[test]
    fn the_op_stack_l1_fee_of_a_sweep_is_accounted() {
        // Base / Optimism: a sweep of 20 pays 21000 gas at 3 and an L1 data fee of 700
        let b = block(7, vec![tx(1, 0, 0x55, Some(0x11), 50), tx(3, 1, 0x11, Some(0x99), 20)]);
        let (h3, mut r3) = receipt(3, 7, true, Some(21_000));
        r3.l1_fee = Some(u(700));
        let receipts: HashMap<H256, Receipt> = [receipt(1, 7, true, Some(21_000)), (h3, r3)].into_iter().collect();
        let acc = explain(&X, &[b], &receipts).unwrap();
        assert_eq!(acc.hits.len(), 1);
        assert_eq!(acc.explained, BigInt::from(50 - 20 - 21_000 * 3 - 700));
    }

    #[test]
    fn an_increase_without_a_top_level_transfer_is_unexplained() {
        // the balance rose by 40 in block 9, whose only transaction to X is a value-0 contract call
        let b = block(9, vec![tx(1, 0, 0x55, Some(0x11), 0), tx(2, 1, 0x55, Some(0x77), 40)]);
        let acc = explain(&X, &[b], &HashMap::new()).unwrap();
        assert!(acc.hits.is_empty());
        assert_eq!(BigInt::from(40) - acc.explained, BigInt::from(40), "the whole increase is unexplained: an alert, nothing emitted");
    }

    #[test]
    fn rounds_back_off_and_health_follows_the_last_success() {
        let mut st = ScanState::new(10_000);
        let every = Duration::from_secs(30);
        assert_eq!(st.next_round_in(every), every);
        st.failed_rounds = 3;
        assert_eq!(st.next_round_in(every), Duration::from_secs(240));
        st.failed_rounds = 10;
        assert_eq!(st.next_round_in(every), ROUND_RETRY_MAX);
        let stale = 150_000;
        assert!(balance_verdict(0, 0, 1_000_000, stale).is_err());
        assert!(balance_verdict(1_000_000, 0, 1_100_000, stale).is_ok(), "the first round is still within the interval");
        assert!(balance_verdict(1_000_000, 0, 1_200_000, stale).unwrap_err().contains("no balance round has succeeded"));
        assert!(balance_verdict(1_000_000, 1_100_000, 1_200_000, stale).is_ok());
        assert!(balance_verdict(1_000_000, 1_100_000, 1_300_000, stale).unwrap_err().contains("no successful balance round"));
    }
}
