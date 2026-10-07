//! The recent window: every candidate transfer (native value transactions and token Transfer logs)
//! of the last `cap` blocks the follower read, kept in memory so that an address that becomes
//! watched later (a `/watch` push, a reload, a tenant whose database was down at boot) is
//! back-filled from here without a single RPC rescan.
//!
//! Why nothing slips between the follower and a new address: the follower inserts a range and
//! matches it against the matcher while holding the window lock; a new address is added to the
//! matcher first and only then scans the window (taking the same lock). If the follower matched
//! before the address was added, the scan comes after and finds the range in the window; if it
//! matched after, the follower itself saw the address.
//!
//! Memory is bounded by `cap` blocks (the oldest are dropped). A native candidate's receipt is not
//! known here: it is fetched only when a watched address matches.

use std::collections::{BTreeMap, HashMap};

use crate::evm::{Addr20, H256, U256};
use crate::model::{Log, NativeTx, TokenTransfer};

/// One candidate transfer.
#[derive(Clone, Debug, PartialEq)]
pub struct Candidate {
    pub txid: H256,
    pub tx_index: u32,
    /// -1 for a native transfer, else the log's index in its block.
    pub log_index: i64,
    /// Index into `Config::tokens`; None for the native coin.
    pub token: Option<u8>,
    pub from: Addr20,
    pub to: Addr20,
    pub value: U256,
}

impl Candidate {
    pub fn native(tx: &NativeTx) -> Self {
        Self { txid: tx.hash, tx_index: tx.tx_index, log_index: -1, token: None, from: tx.from, to: tx.to, value: tx.value }
    }

    pub fn token(log: &Log, t: &TokenTransfer) -> Self {
        Self {
            txid: log.tx_hash,
            tx_index: log.tx_index,
            log_index: i64::from(log.log_index),
            // at most a handful of tokens are configured
            token: Some(t.token_idx as u8),
            from: t.from,
            to: t.to,
            value: t.value,
        }
    }
}

/// One block's candidates. `hash` / `ts_ms` are known when the block (or, for token logs, the
/// log's block hash) was read; a token-only read (EVM_NATIVE=false) has no timestamp.
#[derive(Clone, Debug)]
pub struct WinBlock {
    pub number: u64,
    pub hash: Option<H256>,
    pub ts_ms: Option<i64>,
    pub cands: Vec<Candidate>,
}

/// A candidate found by a scan, with its block's metadata.
#[derive(Clone, Debug, PartialEq)]
pub struct Hit {
    pub block: u64,
    pub block_hash: Option<H256>,
    pub ts_ms: Option<i64>,
    pub cand: Candidate,
}

impl Hit {
    pub fn of(b: &WinBlock, c: &Candidate) -> Self {
        Self { block: b.number, block_hash: b.hash, ts_ms: b.ts_ms, cand: c.clone() }
    }
}

/// Where a transfer to a watched address was read before a reorg rewind forgot its block.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub struct Orphan {
    pub block: u64,
    pub log_index: i64,
}

/// (txid, recipient, token index, amount): what stays the same when the chain includes a
/// transaction again, while its log index may not.
type OrphanKey = (H256, Addr20, Option<u8>, U256);

fn orphan_key(c: &Candidate) -> OrphanKey {
    (c.txid, c.to, c.token, c.value)
}

pub struct Window {
    cap: u64,
    blocks: BTreeMap<u64, WinBlock>,
    cands: usize,
    /// Transfers to watched addresses of forgotten (orphaned) blocks, see `remember_orphans`.
    orphans: HashMap<OrphanKey, Vec<Orphan>>,
}

impl Window {
    /// `cap` = 0 keeps nothing (back-fill disabled).
    pub fn new(cap: u64) -> Self {
        Self { cap, blocks: BTreeMap::new(), cands: 0, orphans: HashMap::new() }
    }

    /// Add (or replace — a re-read after a restart) one block, then drop blocks (and orphans) that
    /// fell out of the last `cap` behind the newest.
    pub fn insert(&mut self, b: WinBlock) {
        if self.cap == 0 {
            return;
        }
        self.cands += b.cands.len();
        if let Some(old) = self.blocks.insert(b.number, b) {
            self.cands -= old.cands.len();
        }
        let Some(&newest) = self.blocks.keys().next_back() else { return };
        let floor = newest.saturating_sub(self.cap); // keep numbers above it
        while let Some((&n, _)) = self.blocks.first_key_value() {
            if n > floor {
                break;
            }
            if let Some((_, old)) = self.blocks.pop_first() {
                self.cands -= old.cands.len();
            }
        }
        if !self.orphans.is_empty() {
            self.orphans.retain(|_, v| {
                v.retain(|o| o.block > floor);
                !v.is_empty()
            });
        }
    }

    /// Every candidate `pred` accepts, in block order.
    pub fn scan(&self, mut pred: impl FnMut(&Candidate) -> bool) -> Vec<Hit> {
        let mut out = Vec::new();
        for b in self.blocks.values() {
            for c in &b.cands {
                if pred(c) {
                    out.push(Hit::of(b, c));
                }
            }
        }
        out
    }

    /// The blocks below `n` whose hash was read, oldest first (the reorg rewind searches them).
    pub fn hashes_below(&self, n: u64) -> Vec<(u64, H256)> {
        self.blocks.range(..n).filter_map(|(&k, b)| b.hash.map(|h| (k, h))).collect()
    }

    /// Block `n`'s hash as this run read it, while the window holds it.
    pub fn hash_of(&self, n: u64) -> Option<H256> {
        self.blocks.get(&n).and_then(|b| b.hash)
    }

    /// Drop the blocks above `n` and return them: they are no longer the chain (a reorg), and a
    /// back-fill must not find their transfers before they are read again.
    pub fn forget_after(&mut self, n: u64) -> Vec<WinBlock> {
        let gone: Vec<WinBlock> = self.blocks.split_off(&n.saturating_add(1)).into_values().collect();
        for old in &gone {
            self.cands -= old.cands.len();
        }
        gone
    }

    /// Remember transfers to watched addresses of blocks a reorg rewind forgot (what was emitted
    /// from them), for as long as the window reaches back to their blocks: if the chain includes
    /// such a transaction again, the same transfer can come back under another log index.
    pub fn remember_orphans<'a>(&mut self, hits: impl IntoIterator<Item = &'a Hit>) {
        if self.cap == 0 {
            return;
        }
        for h in hits {
            let o = Orphan { block: h.block, log_index: h.cand.log_index };
            let v = self.orphans.entry(orphan_key(&h.cand)).or_default();
            if !v.contains(&o) {
                v.push(o);
            }
        }
    }

    /// The remembered orphans with this candidate's txid, recipient, asset and amount.
    pub fn orphans_of(&self, c: &Candidate) -> Vec<Orphan> {
        self.orphans.get(&orphan_key(c)).cloned().unwrap_or_default()
    }

    /// Is block `n` as read with hash `h` no longer the chain as this run follows it? True when a
    /// reorg rewind forgot it (it lies above the newest block kept, or everything was forgotten) or
    /// the block was read again with another hash. A block that merely aged out is not known here.
    pub fn replaced(&self, n: u64, h: &H256) -> bool {
        match self.blocks.get(&n) {
            Some(b) => b.hash.is_some_and(|bh| bh != *h),
            None => self.newest().is_none_or(|newest| n > newest),
        }
    }

    /// The chain time the window covers once it is full: the newest minus the oldest block's
    /// timestamp. None while it is filling, or when either end has no timestamp (EVM_NATIVE=false
    /// stamps only the blocks a read fetched a header of; a few stamped tail blocks say nothing
    /// about the window). It shrinks when the chain's blocks get faster.
    pub fn span(&self) -> Option<std::time::Duration> {
        if self.cap == 0 || (self.blocks.len() as u64) < self.cap {
            return None;
        }
        let oldest = self.blocks.values().next()?.ts_ms?;
        let newest = self.blocks.values().next_back()?.ts_ms?;
        Some(std::time::Duration::from_millis(u64::try_from(newest.saturating_sub(oldest)).unwrap_or(0)))
    }

    pub fn blocks(&self) -> usize {
        self.blocks.len()
    }
    pub fn candidates(&self) -> usize {
        self.cands
    }
    pub fn oldest(&self) -> Option<u64> {
        self.blocks.keys().next().copied()
    }
    pub fn newest(&self) -> Option<u64> {
        self.blocks.keys().next_back().copied()
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    fn cand(to: u8, tx: u8) -> Candidate {
        Candidate { txid: [tx; 32], tx_index: 0, log_index: -1, token: None, from: [0; 20], to: [to; 20], value: [1; 32] }
    }

    fn block(n: u64, cands: Vec<Candidate>) -> WinBlock {
        WinBlock { number: n, hash: Some([n as u8; 32]), ts_ms: Some(n as i64 * 1000), cands }
    }

    #[test]
    fn keeps_the_last_cap_blocks_and_counts_candidates() {
        let mut w = Window::new(3);
        for n in 1..=5 {
            w.insert(block(n, vec![cand(n as u8, n as u8), cand(9, n as u8)]));
        }
        assert_eq!((w.oldest(), w.newest(), w.blocks(), w.candidates()), (Some(3), Some(5), 3, 6));
        // a re-read replaces, never duplicates
        w.insert(block(4, vec![cand(4, 4)]));
        assert_eq!((w.blocks(), w.candidates()), (3, 5));
        let hits = w.scan(|c| c.to == [9; 20]);
        assert_eq!(hits.iter().map(|h| h.block).collect::<Vec<_>>(), vec![3, 5]);
        assert_eq!(hits[1].ts_ms, Some(5000));
    }

    #[test]
    fn a_zero_cap_keeps_nothing() {
        let mut w = Window::new(0);
        w.insert(block(1, vec![cand(1, 1)]));
        assert_eq!((w.blocks(), w.candidates()), (0, 0));
        assert!(w.scan(|_| true).is_empty());
        assert_eq!(w.span(), None);
    }

    #[test]
    fn a_reorg_forgets_the_orphaned_blocks_and_the_hashes_below_stay() {
        let mut w = Window::new(10);
        for n in 1..=6 {
            w.insert(block(n, vec![cand(n as u8, n as u8)]));
        }
        assert_eq!(w.hashes_below(4), vec![(1, [1; 32]), (2, [2; 32]), (3, [3; 32])]);
        w.forget_after(4);
        assert_eq!((w.newest(), w.blocks(), w.candidates()), (Some(4), 4, 4));
        assert!(w.scan(|c| c.to == [5; 20]).is_empty(), "an orphaned transfer is never back-filled");
        w.forget_after(u64::MAX);
        assert_eq!(w.blocks(), 4);
        // a hit of a forgotten block, or of a block read again with another hash, is replaced
        assert!(w.replaced(5, &[5; 32]));
        assert!(!w.replaced(4, &[4; 32]));
        w.insert(WinBlock { number: 5, hash: Some([0x55; 32]), ts_ms: None, cands: vec![] });
        assert!(w.replaced(5, &[5; 32]));
        assert!(!w.replaced(5, &[0x55; 32]));
        // an aged-out block is not known: not replaced
        let mut w = Window::new(2);
        for n in 1..=6 {
            w.insert(block(n, vec![]));
        }
        assert!(!w.replaced(1, &[0x99; 32]));
        // everything forgotten (a rewind below the window): every hit is replaced
        w.forget_after(0);
        assert!(w.replaced(6, &[6; 32]));
    }

    #[test]
    fn the_span_is_known_once_the_window_is_full() {
        let mut w = Window::new(4);
        for n in 1..=3 {
            w.insert(block(n, vec![]));
        }
        assert_eq!(w.span(), None, "still filling");
        for n in 4..=9 {
            w.insert(block(n, vec![]));
        }
        // blocks 6..=9, one second apart
        assert_eq!(w.span(), Some(std::time::Duration::from_secs(3)));
    }

    #[test]
    fn the_orphans_of_a_rewind_are_kept_while_the_window_reaches_back_to_them() {
        let mut w = Window::new(3);
        let token = |to: u8, tx: u8, li: i64| Candidate { log_index: li, token: Some(0), ..cand(to, tx) };
        for n in 1..=5 {
            w.insert(block(n, vec![token(n as u8, n as u8, 0), token(n as u8, n as u8, 1)]));
        }
        let gone = w.forget_after(3);
        assert_eq!(gone.iter().map(|b| b.number).collect::<Vec<_>>(), vec![4, 5]);
        assert_eq!((w.newest(), w.candidates()), (Some(3), 2));
        let hits: Vec<Hit> = gone.iter().flat_map(|b| b.cands.iter().map(move |c| Hit::of(b, c))).collect();
        w.remember_orphans(&hits);
        w.remember_orphans(&hits); // a second rewind over the same blocks adds nothing
        // the same txid, recipient, asset and amount: found whatever the log index is now
        assert_eq!(w.orphans_of(&token(4, 4, 7)), vec![Orphan { block: 4, log_index: 0 }, Orphan { block: 4, log_index: 1 }]);
        assert!(w.orphans_of(&token(4, 4, 7)).iter().any(|o| o.log_index == 1));
        assert!(w.orphans_of(&cand(4, 4)).is_empty(), "the native coin is another asset");
        assert!(w.orphans_of(&Candidate { value: [2; 32], ..token(4, 4, 0) }).is_empty(), "another amount");
        // kept while the window reaches back to block 4, then dropped
        w.insert(block(6, vec![]));
        assert_eq!(w.orphans_of(&token(4, 4, 0)).len(), 2);
        w.insert(block(7, vec![]));
        assert!(w.orphans_of(&token(4, 4, 0)).is_empty());
        assert_eq!(w.orphans_of(&token(5, 5, 0)).len(), 2);
        assert_eq!(w.hash_of(7), Some([7; 32]));
        assert_eq!(w.hash_of(3), None, "aged out");
    }

    /// With EVM_NATIVE=false a block has a timestamp only when a read fetched its header (a range's
    /// tail after its last log, a matched block): a few tail blocks say nothing about the window.
    #[test]
    fn the_span_needs_the_timestamps_of_the_oldest_and_the_newest_block() {
        let stamped = |n: u64, ts: bool| WinBlock { number: n, hash: Some([n as u8; 32]), ts_ms: ts.then_some(n as i64 * 1000), cands: vec![] };
        let mut w = Window::new(4);
        for n in 1..=8 {
            w.insert(stamped(n, n >= 7));
        }
        assert_eq!(w.span(), None, "blocks 5..=8, only 7 and 8 stamped: the nominal span is used");
        w.insert(stamped(9, false));
        assert_eq!(w.span(), None, "the newest block has no timestamp");
        let mut w = Window::new(4);
        for n in 1..=8 {
            w.insert(stamped(n, n == 5 || n == 8));
        }
        assert_eq!(w.span(), Some(std::time::Duration::from_secs(3)), "both ends stamped: measured");
    }
}
