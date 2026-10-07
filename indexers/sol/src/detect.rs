//! Deposit detection, kept free of Dragonfly and the RPC (behind the `Sink` / `Fetch` / `Walker`
//! traits) so it is tested offline with fakes.
//!
//! * [`publish`]: the emission order, per owning tenant (a deposit goes to the stream of EVERY
//!   tenant that watches its `to`). For each owner: a deposit already marked seen for that tenant is
//!   skipped; otherwise it is XADDed to the tenant's stream and only then marked seen for it. A
//!   failed XADD leaves no marker and returns an error (after the other owners were tried), and
//!   the caller keeps its position behind the transaction, so the deposit is retried — for the
//!   owners that miss it only — instead of lost. A marker write that fails after a good XADD costs
//!   at most a duplicate stream entry, which payments dedupes durably on (network, txid,
//!   log_index, address).
//! * [`decode_signature`]: the one decoder of both paths. `getTransaction` at finalized commitment
//!   → `rpc::parse_raw` → [`publish`]. The Helius webhook contributes nothing but the signature.
//! * [`walk_target`]: the resumable backfill walk over one account's signatures.
//!
//! The round-robin sweep share of each pass lives with the watched set (`Registry::sweep`).

use anyhow::{anyhow, Context};
use serde_json::Value;

use crate::registry::bits;
use crate::rpc::{self, RpcError, SigInfo};
use crate::store::Deposit;

/// Where deposits go: the watched registry (owner tenants of an address), the emitted markers and
/// the output streams, per tenant index (bit `k` of the owner mask ↔ tenant `k`).
pub trait Sink {
    /// The tenants watching `owner` (bitmask; 0 = nobody's).
    fn owners(&self, owner: &str) -> u64;
    async fn seen(&self, d: &Deposit, tenant: usize) -> anyhow::Result<bool>;
    async fn emit(&self, d: &Deposit, tenant: usize, source: &str) -> anyhow::Result<()>;
    async fn mark_seen(&self, d: &Deposit, tenant: usize) -> anyhow::Result<()>;
}

/// The finalized transaction for a signature (`None` while it is not finalized, or unknown).
pub trait Fetch {
    async fn transaction(&self, sig: &str) -> Result<Option<Value>, RpcError>;
}

/// What the backfill walk needs: signature pages, the decoder and the per-target walk state.
pub trait Walker {
    async fn signatures(&self, target: &str, before: Option<&str>, until: Option<&str>, limit: usize) -> anyhow::Result<Vec<SigInfo>>;
    async fn decode(&self, sig: &str) -> anyhow::Result<Decoded>;
    async fn cursor(&self, target: &str) -> anyhow::Result<Option<String>>;
    async fn set_cursor(&self, target: &str, sig: &str) -> anyhow::Result<()>;
    async fn walk(&self, target: &str) -> anyhow::Result<Option<Walk>>;
    async fn set_walk(&self, target: &str, w: &Walk) -> anyhow::Result<()>;
    async fn clear_walk(&self, target: &str) -> anyhow::Result<()>;
    async fn bump_failure(&self, sig: &str) -> anyhow::Result<u32>;
    async fn record_skipped(&self, target: &str, sig: &str, reason: &str) -> anyhow::Result<()>;
}

/// A walk under way: `top` = the newest signature when it started (the cursor once it completes),
/// `before` = the oldest signature handled so far (the next page starts strictly below it).
#[derive(Debug, Clone, PartialEq)]
pub struct Walk {
    pub top: String,
    pub before: String,
}

#[derive(Debug, PartialEq)]
pub enum Decoded {
    /// Fully handled: every deposit in it is in the stream (now or before).
    Done { emitted: usize },
    /// Not decodable right now (not finalized yet, unknown to the node, an incomplete answer).
    /// Counted against the signature and retried.
    Unavailable(String),
}

#[derive(Debug, Clone)]
pub struct Limits {
    /// Signatures per `getSignaturesForAddress` page.
    pub page: usize,
    /// Pages per target per pass; the walk resumes where it stopped.
    pub max_pages: usize,
    /// `getTransaction` calls per target per pass.
    pub tx_budget: usize,
    /// Tries before an undecodable signature is given up and recorded.
    pub max_failures: u32,
    /// Ignore transactions older than this (unix ms); 0 = the whole history.
    pub since_ms: i64,
}

#[derive(Debug, Default, PartialEq)]
pub struct Report {
    pub emitted: usize,
    pub decoded: usize,
    pub skipped: usize,
    /// The walk reached the cursor (or the start of history / the `since` floor).
    pub complete: bool,
}

/// Emit `d` to every tenant that watches `d.to` and has not got it yet. `Ok(true)` = XADDed to at
/// least one stream now. One owner's failure does not keep the others from theirs; the first error
/// is returned once all were tried.
pub async fn publish<S: Sink>(sink: &S, d: &Deposit, source: &str) -> anyhow::Result<bool> {
    let mut emitted = false;
    let mut failed: Option<anyhow::Error> = None;
    for tenant in bits(sink.owners(&d.to)) {
        match publish_to(sink, d, tenant, source).await {
            Ok(now) => emitted |= now,
            Err(e) => {
                failed.get_or_insert(e.context(format!("tenant #{tenant}")));
            }
        }
    }
    match failed {
        Some(e) => Err(e),
        None => Ok(emitted),
    }
}

async fn publish_to<S: Sink>(sink: &S, d: &Deposit, tenant: usize, source: &str) -> anyhow::Result<bool> {
    if sink.seen(d, tenant).await.context("dedup lookup")? {
        tracing::debug!(txid = %d.txid, log_index = d.log_index, tenant, source, "already emitted");
        return Ok(false);
    }
    sink.emit(d, tenant, source).await.context("XADD")?;
    if let Err(e) = sink.mark_seen(d, tenant).await {
        tracing::warn!(
            txid = %d.txid,
            log_index = d.log_index,
            tenant,
            "seen marker not written ({e:#}) — a re-scan may emit it again; payments dedupes on (network, txid, log_index, address)"
        );
    }
    Ok(true)
}

/// Fetch `sig` at finalized commitment, decode it and publish its deposits. `Err` = a transport
/// or publish failure (retry without counting it against the transaction).
pub async fn decode_signature<F: Fetch, S: Sink>(fetch: &F, sink: &S, sig: &str, source: &str) -> anyhow::Result<Decoded> {
    let tx = match fetch.transaction(sig).await {
        Ok(Some(tx)) => tx,
        Ok(None) => return Ok(Decoded::Unavailable("not found at finalized commitment".into())),
        Err(e) if e.is_transient() => return Err(anyhow::Error::new(e).context(format!("getTransaction {sig}"))),
        Err(e) => return Ok(Decoded::Unavailable(e.to_string())),
    };
    let deposits = match rpc::parse_raw(sig, &tx, &|a| sink.owners(a) != 0) {
        Ok(d) => d,
        Err(why) => return Ok(Decoded::Unavailable(format!("undecodable answer: {why}"))),
    };
    let mut emitted = 0;
    for d in &deposits {
        if publish(sink, d, source).await? {
            emitted += 1;
        }
    }
    Ok(Decoded::Done { emitted })
}

async fn save<W: Walker>(w: &W, target: &str, top: &Option<String>, before: &Option<String>) -> anyhow::Result<()> {
    if let (Some(top), Some(before)) = (top, before) {
        w.set_walk(target, &Walk { top: top.clone(), before: before.clone() }).await?;
    }
    Ok(())
}

/// Save progress on the way out of a failed walk; the original error is the one returned.
async fn save_then<W: Walker>(w: &W, target: &str, top: &Option<String>, before: &Option<String>, err: anyhow::Error) -> anyhow::Error {
    if let Err(e) = save(w, target, top, before).await {
        tracing::warn!(target, "walk progress not saved ({e:#}) — the next pass redoes part of it");
    }
    err
}

/// Walk `target`'s finalized signatures newest-first, from the top down to its cursor (the top
/// of the last completed walk), in pages of `lim.page` with `before` / `until`. Each signature is
/// decoded and its deposits published before the walk moves past it; the walk state is saved
/// after every page, so a walk cut short (page / decode budget, an error) resumes exactly where it
/// stopped and a gap of any size is covered in bounded steps. A signature that cannot be handled
/// stops the walk just above it, and the next pass starts with it: nothing is stepped over. Only a
/// signature that stays undecodable for `lim.max_failures` tries is given up, logged at error
/// level and recorded (`record_skipped`), so one broken transaction cannot stall an address.
/// Signatures that failed on chain move nothing and are passed without decoding.
pub async fn walk_target<W: Walker>(w: &W, target: &str, lim: &Limits) -> anyhow::Result<Report> {
    let cursor = w.cursor(target).await?;
    let resumed = w.walk(target).await?;
    let had_state = resumed.is_some();
    let (mut top, mut before) = match resumed {
        Some(s) => (Some(s.top), Some(s.before)),
        None => (None, None),
    };
    let mut report = Report::default();
    let mut pages = 0;
    loop {
        let page = match w.signatures(target, before.as_deref(), cursor.as_deref(), lim.page).await {
            Ok(p) => p,
            Err(e) => return Err(e.context("getSignaturesForAddress")),
        };
        if page.is_empty() {
            break;
        }
        pages += 1;
        if top.is_none() {
            top = Some(page[0].signature.clone());
        }
        let mut floor = false;
        for s in &page {
            if lim.since_ms > 0 && s.block_time.is_some_and(|t| t.saturating_mul(1000) < lim.since_ms) {
                floor = true;
                break;
            }
            if !s.failed {
                if report.decoded >= lim.tx_budget {
                    save(w, target, &top, &before).await?;
                    return Ok(report);
                }
                report.decoded += 1;
                match w.decode(&s.signature).await {
                    Ok(Decoded::Done { emitted }) => report.emitted += emitted,
                    Ok(Decoded::Unavailable(why)) => {
                        let tries = match w.bump_failure(&s.signature).await {
                            Ok(n) => n,
                            Err(e) => return Err(save_then(w, target, &top, &before, e).await),
                        };
                        if tries < lim.max_failures {
                            let e = anyhow!("{} undecodable ({why}), try {tries}/{} — the walk resumes here next pass", s.signature, lim.max_failures);
                            return Err(save_then(w, target, &top, &before, e).await);
                        }
                        tracing::error!(
                            target,
                            signature = %s.signature,
                            tries,
                            "giving up on an undecodable signature ({why}) — recorded in solana:bf:skipped; any deposit in it was NOT emitted"
                        );
                        if let Err(e) = w.record_skipped(target, &s.signature, &why).await {
                            return Err(save_then(w, target, &top, &before, e).await);
                        }
                        report.skipped += 1;
                    }
                    Err(e) => {
                        let e = e.context(format!("{} not processed — the walk resumes here next pass", s.signature));
                        return Err(save_then(w, target, &top, &before, e).await);
                    }
                }
            }
            before = Some(s.signature.clone());
        }
        save(w, target, &top, &before).await?;
        if floor {
            break;
        }
        if pages >= lim.max_pages {
            return Ok(report);
        }
    }
    if let Some(t) = &top {
        if cursor.as_deref() != Some(t.as_str()) {
            w.set_cursor(target, t).await?;
        }
    }
    if had_state || before.is_some() {
        w.clear_walk(target).await?;
    }
    report.complete = true;
    Ok(report)
}

#[cfg(test)]
mod tests {
    use super::*;
    use serde_json::json;
    use std::cell::{Cell, RefCell};
    use std::collections::{HashMap, HashSet, VecDeque};

    const WATCHED: &str = "WatchedAddr1111111111111111111111111111111";

    // ── publish ────────────────────────────────────────────────────────────────────────

    /// One tenant (index 0) watching `WATCHED`, unless `owners` says otherwise. `stream` holds tenant
    /// 0's entries, `streams` every tenant's; markers are per tenant.
    #[derive(Default)]
    struct FakeSink {
        owners: RefCell<HashMap<String, u64>>,
        seen: RefCell<HashSet<(String, i64)>>,
        seen_by: RefCell<HashSet<(usize, String, i64)>>,
        stream: RefCell<Vec<(Deposit, String)>>,
        streams: RefCell<HashMap<usize, Vec<Deposit>>>,
        fail_emit: Cell<usize>,
        /// Fail the next XADDs of this tenant only.
        fail_emit_for: Cell<Option<(usize, usize)>>,
        fail_mark: Cell<usize>,
    }

    impl Sink for FakeSink {
        fn owners(&self, owner: &str) -> u64 {
            match self.owners.borrow().get(owner) {
                Some(m) => *m,
                None => (owner == WATCHED) as u64,
            }
        }
        async fn seen(&self, d: &Deposit, tenant: usize) -> anyhow::Result<bool> {
            Ok(self.seen_by.borrow().contains(&(tenant, d.txid.clone(), d.log_index)))
        }
        async fn emit(&self, d: &Deposit, tenant: usize, source: &str) -> anyhow::Result<()> {
            if self.fail_emit.get() > 0 {
                self.fail_emit.set(self.fail_emit.get() - 1);
                return Err(anyhow!("OOM command not allowed"));
            }
            if let Some((t, n)) = self.fail_emit_for.get() {
                if t == tenant && n > 0 {
                    self.fail_emit_for.set(Some((t, n - 1)));
                    return Err(anyhow!("stream of tenant {t} refused"));
                }
            }
            if tenant == 0 {
                self.stream.borrow_mut().push((d.clone(), source.to_string()));
            }
            self.streams.borrow_mut().entry(tenant).or_default().push(d.clone());
            Ok(())
        }
        async fn mark_seen(&self, d: &Deposit, tenant: usize) -> anyhow::Result<()> {
            if self.fail_mark.get() > 0 {
                self.fail_mark.set(self.fail_mark.get() - 1);
                return Err(anyhow!("connection reset"));
            }
            if tenant == 0 {
                self.seen.borrow_mut().insert((d.txid.clone(), d.log_index));
            }
            self.seen_by.borrow_mut().insert((tenant, d.txid.clone(), d.log_index));
            Ok(())
        }
    }

    fn dep(txid: &str, log_index: i64, to: &str) -> Deposit {
        Deposit {
            asset: "USDC".into(),
            contract: rpc::USDC_MINT.into(),
            txid: txid.into(),
            log_index,
            block: 1,
            to: to.into(),
            from: "Sender".into(),
            amount_raw: "7000000".into(),
            decimals: 6,
            confirmations: 32,
            block_ts_ms: 0,
        }
    }

    #[tokio::test]
    async fn a_failed_xadd_leaves_no_marker_and_is_retried() {
        let sink = FakeSink::default();
        sink.fail_emit.set(1);
        let d = dep("sig1", 4000, WATCHED);
        assert!(publish(&sink, &d, "backfill").await.is_err());
        assert!(sink.seen.borrow().is_empty(), "no marker after a failed XADD");
        assert!(sink.stream.borrow().is_empty());
        // the retry emits it, and only once
        assert!(publish(&sink, &d, "backfill").await.unwrap());
        assert!(!publish(&sink, &d, "webhook").await.unwrap());
        assert_eq!(sink.stream.borrow().len(), 1);
        // not ours → nothing
        assert!(!publish(&sink, &dep("sig2", 0, "Stranger"), "backfill").await.unwrap());
        assert_eq!(sink.stream.borrow().len(), 1);
    }

    #[tokio::test]
    async fn a_failed_marker_after_xadd_is_not_an_error() {
        let sink = FakeSink::default();
        sink.fail_mark.set(1);
        let d = dep("sig1", 4000, WATCHED);
        assert!(publish(&sink, &d, "backfill").await.unwrap());
        // at worst a duplicate stream entry, which payments dedupes; never a loss
        assert!(publish(&sink, &d, "backfill").await.unwrap());
        assert!(!publish(&sink, &d, "backfill").await.unwrap());
        assert_eq!(sink.stream.borrow().len(), 2);
    }

    #[tokio::test]
    async fn a_deposit_goes_to_every_owner_once() {
        let sink = FakeSink::default();
        sink.owners.borrow_mut().insert("Shared".into(), 0b101);
        sink.owners.borrow_mut().insert("OnlyOne".into(), 0b010);
        assert!(publish(&sink, &dep("sig1", 0, "Shared"), "webhook").await.unwrap());
        assert!(publish(&sink, &dep("sig1", 1000, "OnlyOne"), "webhook").await.unwrap());
        let count = |t: usize| sink.streams.borrow().get(&t).map_or(0, Vec::len);
        assert_eq!((count(0), count(1), count(2)), (1, 1, 1));
        // the other path finds all of them already emitted
        assert!(!publish(&sink, &dep("sig1", 0, "Shared"), "backfill").await.unwrap());
        assert!(!publish(&sink, &dep("sig1", 1000, "OnlyOne"), "backfill").await.unwrap());
        assert_eq!((count(0), count(1), count(2)), (1, 1, 1));
        // a tenant that joins later gets it on the next decode; the others do not get it twice
        sink.owners.borrow_mut().insert("Shared".into(), 0b111);
        assert!(publish(&sink, &dep("sig1", 0, "Shared"), "backfill").await.unwrap());
        assert_eq!((count(0), count(1), count(2)), (1, 2, 1));
    }

    #[tokio::test]
    async fn one_owners_failed_xadd_is_retried_for_that_owner_only() {
        let sink = FakeSink::default();
        sink.owners.borrow_mut().insert("Shared".into(), 0b011);
        sink.fail_emit_for.set(Some((0, 1)));
        let d = dep("sig9", 2000, "Shared");
        let e = publish(&sink, &d, "backfill").await.unwrap_err();
        assert!(format!("{e:#}").contains("tenant #0"), "{e:#}");
        // tenant 1 got it despite tenant 0's failure; tenant 0 has no marker
        let count = |t: usize| sink.streams.borrow().get(&t).map_or(0, Vec::len);
        assert_eq!((count(0), count(1)), (0, 1));
        assert!(!sink.seen_by.borrow().contains(&(0, "sig9".into(), 2000)));
        // the retry fills the gap, nothing doubled
        assert!(publish(&sink, &d, "backfill").await.unwrap());
        assert_eq!((count(0), count(1)), (1, 1));
        assert!(!publish(&sink, &d, "backfill").await.unwrap());
    }

    #[tokio::test]
    async fn the_decoder_emits_to_the_owners_of_each_recipient() {
        let sig = "5rpcFixtureSig1111111111111111111111111111111111111111111111111111111111111111111111";
        let fetch = FakeFetch::new(vec![(sig, vec![Ok(Some(rpc_fixture_as(sig)))])]);
        let sink = FakeSink::default();
        // the fixture pays WATCHED; give it to tenants 1 and 3 instead of 0
        sink.owners.borrow_mut().insert(WATCHED.into(), 0b1010);
        assert_eq!(decode_signature(&fetch, &sink, sig, "webhook").await.unwrap(), Decoded::Done { emitted: 4 });
        let streams = sink.streams.borrow();
        assert!(!streams.contains_key(&0));
        assert_eq!(streams[&1], streams[&3]);
        assert_eq!(streams[&1].len(), 4);
    }

    // ── decode_signature (webhook re-fetch + backfill share it) ────────────────────────

    type Answer = Result<Option<Value>, RpcError>;

    struct FakeFetch(RefCell<HashMap<String, VecDeque<Answer>>>);

    impl FakeFetch {
        fn new(entries: Vec<(&str, Vec<Answer>)>) -> Self {
            Self(RefCell::new(entries.into_iter().map(|(s, v)| (s.to_string(), v.into())).collect()))
        }
    }

    impl Fetch for FakeFetch {
        async fn transaction(&self, sig: &str) -> Result<Option<Value>, RpcError> {
            self.0.borrow_mut().get_mut(sig).and_then(VecDeque::pop_front).unwrap_or(Ok(None))
        }
    }

    fn rpc_fixture_as(sig: &str) -> Value {
        let mut tx: Value = serde_json::from_str(include_str!("../tests/fixtures/rpc_transaction.json")).unwrap();
        tx["transaction"]["signatures"] = json!([sig]);
        tx
    }

    /// The payload claims 1.5 SOL + 12.5 USDC (and a forged 999 "USDT"); the finalized transaction
    /// says otherwise, and only the transaction counts.
    #[tokio::test]
    async fn webhook_amounts_come_from_the_finalized_transaction() {
        let payload: Value = serde_json::from_str(include_str!("../tests/fixtures/helius_enhanced.json")).unwrap();
        let (sigs, _) = crate::helius::webhook_signatures(&payload);
        let sig = sigs[0].as_str();
        let fetch = FakeFetch::new(vec![(sig, vec![Ok(None), Ok(Some(rpc_fixture_as(sig)))])]);
        let sink = FakeSink::default();
        // not finalized yet → retried later
        assert_eq!(decode_signature(&fetch, &sink, sig, "webhook").await.unwrap(), Decoded::Unavailable("not found at finalized commitment".into()));
        assert_eq!(decode_signature(&fetch, &sink, sig, "webhook").await.unwrap(), Decoded::Done { emitted: 4 });
        let got: Vec<(String, i64, String)> = sink.stream.borrow().iter().map(|(d, _)| (d.asset.clone(), d.log_index, d.amount_raw.clone())).collect();
        assert_eq!(
            got,
            vec![
                ("SOL".into(), 2000, "250000000".into()),
                ("USDC".into(), 4000, "7000000".into()),
                ("SOL".into(), 5001, "10000000".into()),
                ("USDT".into(), 5002, "3000000".into()),
            ]
        );
    }

    /// The same transaction through the webhook path and the backfill path gives the same deposit
    /// keys, so the second path finds them already emitted (no second credit).
    #[tokio::test]
    async fn webhook_and_backfill_agree_on_the_deposit_keys() {
        let sig = "5rpcFixtureSig1111111111111111111111111111111111111111111111111111111111111111111111";
        let fetch = FakeFetch::new(vec![(sig, vec![Ok(Some(rpc_fixture_as(sig))), Ok(Some(rpc_fixture_as(sig)))])]);
        let sink = FakeSink::default();
        assert_eq!(decode_signature(&fetch, &sink, sig, "webhook").await.unwrap(), Decoded::Done { emitted: 4 });
        let first: Vec<(String, i64, String)> = sink.stream.borrow().iter().map(|(d, _)| (d.txid.clone(), d.log_index, d.to.clone())).collect();
        assert_eq!(decode_signature(&fetch, &sink, sig, "backfill").await.unwrap(), Decoded::Done { emitted: 0 });
        assert_eq!(sink.stream.borrow().len(), 4);
        // and a fresh sink (markers expired) re-derives exactly the same keys → payments dedupes them
        let sink2 = FakeSink::default();
        let fetch2 = FakeFetch::new(vec![(sig, vec![Ok(Some(rpc_fixture_as(sig)))])]);
        decode_signature(&fetch2, &sink2, sig, "backfill").await.unwrap();
        let again: Vec<(String, i64, String)> = sink2.stream.borrow().iter().map(|(d, _)| (d.txid.clone(), d.log_index, d.to.clone())).collect();
        assert_eq!(first, again);
    }

    #[tokio::test]
    async fn rpc_errors_are_retried_or_counted() {
        let fetch = FakeFetch::new(vec![
            ("t", vec![Err(RpcError::Transport(anyhow!("connection refused"))), Err(RpcError::Rpc { code: -32005, message: "node is behind".into() })]),
            ("p", vec![Err(RpcError::Rpc { code: -32015, message: "Transaction version (1) is not supported".into() })]),
            ("x", vec![Ok(Some(json!({"meta": null})))]),
        ]);
        let sink = FakeSink::default();
        assert!(decode_signature(&fetch, &sink, "t", "backfill").await.is_err());
        assert!(decode_signature(&fetch, &sink, "t", "backfill").await.is_err());
        assert!(matches!(decode_signature(&fetch, &sink, "p", "backfill").await.unwrap(), Decoded::Unavailable(_)));
        assert!(matches!(decode_signature(&fetch, &sink, "x", "backfill").await.unwrap(), Decoded::Unavailable(_)));
        // a publish failure is an error (retried, never counted as "undecodable")
        let fetch = FakeFetch::new(vec![("s", vec![Ok(Some(rpc_fixture_as("s")))])]);
        sink.fail_emit.set(1);
        assert!(decode_signature(&fetch, &sink, "s", "backfill").await.is_err());
    }

    // ── walk_target ────────────────────────────────────────────────────────────────────

    enum Outcome {
        Done,
        Unavailable,
        Fail,
    }

    #[derive(Default)]
    struct FakeWalker {
        /// newest first
        sigs: RefCell<Vec<SigInfo>>,
        script: RefCell<HashMap<String, VecDeque<Outcome>>>,
        decoded: RefCell<Vec<String>>,
        cursor: RefCell<Option<String>>,
        walk: RefCell<Option<Walk>>,
        failures: RefCell<HashMap<String, u32>>,
        skipped: RefCell<Vec<String>>,
        pages: Cell<usize>,
    }

    fn sig(i: usize) -> String {
        format!("s{i:05}")
    }

    impl FakeWalker {
        /// Signatures s00000 (oldest) … s{n-1} (newest); every 7th failed on chain; block_time = 1000 + i.
        fn with_history(n: usize) -> Self {
            let w = Self::default();
            w.push_newer(0..n);
            w
        }
        fn push_newer(&self, range: std::ops::Range<usize>) {
            let mut sigs = self.sigs.borrow_mut();
            for i in range {
                sigs.insert(0, SigInfo { signature: sig(i), failed: i % 7 == 3, block_time: Some(1000 + i as i64) });
            }
        }
        fn script(&self, s: &str, outcomes: Vec<Outcome>) {
            self.script.borrow_mut().insert(s.to_string(), outcomes.into());
        }
    }

    impl Walker for FakeWalker {
        async fn signatures(&self, _t: &str, before: Option<&str>, until: Option<&str>, limit: usize) -> anyhow::Result<Vec<SigInfo>> {
            self.pages.set(self.pages.get() + 1);
            let all = self.sigs.borrow();
            let pos = |s: &str| all.iter().position(|x| x.signature == s);
            let start = match before {
                Some(b) => pos(b).ok_or_else(|| anyhow!("unknown before"))? + 1,
                None => 0,
            };
            let end = until.and_then(pos).unwrap_or(all.len());
            Ok(all[start.min(end)..end].iter().take(limit).cloned().collect())
        }
        async fn decode(&self, s: &str) -> anyhow::Result<Decoded> {
            self.decoded.borrow_mut().push(s.to_string());
            match self.script.borrow_mut().get_mut(s).and_then(VecDeque::pop_front).unwrap_or(Outcome::Done) {
                Outcome::Done => Ok(Decoded::Done { emitted: 1 }),
                Outcome::Unavailable => Ok(Decoded::Unavailable("not found".into())),
                Outcome::Fail => Err(anyhow!("XADD failed")),
            }
        }
        async fn cursor(&self, _t: &str) -> anyhow::Result<Option<String>> {
            Ok(self.cursor.borrow().clone())
        }
        async fn set_cursor(&self, _t: &str, s: &str) -> anyhow::Result<()> {
            *self.cursor.borrow_mut() = Some(s.to_string());
            Ok(())
        }
        async fn walk(&self, _t: &str) -> anyhow::Result<Option<Walk>> {
            Ok(self.walk.borrow().clone())
        }
        async fn set_walk(&self, _t: &str, w: &Walk) -> anyhow::Result<()> {
            *self.walk.borrow_mut() = Some(w.clone());
            Ok(())
        }
        async fn clear_walk(&self, _t: &str) -> anyhow::Result<()> {
            *self.walk.borrow_mut() = None;
            Ok(())
        }
        async fn bump_failure(&self, s: &str) -> anyhow::Result<u32> {
            let mut f = self.failures.borrow_mut();
            let n = f.entry(s.to_string()).or_default();
            *n += 1;
            Ok(*n)
        }
        async fn record_skipped(&self, _t: &str, s: &str, _why: &str) -> anyhow::Result<()> {
            self.skipped.borrow_mut().push(s.to_string());
            Ok(())
        }
    }

    fn limits() -> Limits {
        Limits { page: 1000, max_pages: 100, tx_budget: 100_000, max_failures: 3, since_ms: 0 }
    }

    /// Every signature newer than `floor` that did not fail on chain, newest first.
    fn expected(from: usize, to_exclusive: usize) -> Vec<String> {
        (from..to_exclusive).rev().filter(|i| i % 7 != 3).map(sig).collect()
    }

    #[tokio::test]
    async fn pages_down_to_the_cursor_and_decodes_everything_once() {
        let w = FakeWalker::with_history(2500);
        *w.cursor.borrow_mut() = Some(sig(100));
        let r = walk_target(&w, "T", &limits()).await.unwrap();
        assert!(r.complete);
        assert_eq!(*w.decoded.borrow(), expected(101, 2500));
        assert_eq!(r.decoded, w.decoded.borrow().len());
        assert_eq!(w.cursor.borrow().as_deref(), Some(sig(2499).as_str()));
        assert!(w.walk.borrow().is_none());
        // 3 pages of ≤1000 + the empty one that ends the walk
        assert_eq!(w.pages.get(), 4);
        // nothing new → one empty page, no writes
        w.decoded.borrow_mut().clear();
        let r = walk_target(&w, "T", &limits()).await.unwrap();
        assert!(r.complete && w.decoded.borrow().is_empty());
    }

    #[tokio::test]
    async fn a_new_address_is_walked_to_the_start_of_its_history() {
        let w = FakeWalker::with_history(1234);
        assert!(walk_target(&w, "T", &limits()).await.unwrap().complete);
        assert_eq!(*w.decoded.borrow(), expected(0, 1234));
        // an account with no history at all: complete, and no cursor to write
        let empty = FakeWalker::default();
        assert!(walk_target(&empty, "T", &limits()).await.unwrap().complete);
        assert!(empty.cursor.borrow().is_none());
    }

    #[tokio::test]
    async fn a_failure_keeps_the_walk_behind_the_transaction() {
        let w = FakeWalker::with_history(2500);
        *w.cursor.borrow_mut() = Some(sig(100));
        w.script(&sig(1500), vec![Outcome::Fail]);
        assert!(walk_target(&w, "T", &limits()).await.is_err());
        // cursor untouched, walk parked just above the failed signature
        assert_eq!(w.cursor.borrow().as_deref(), Some(sig(100).as_str()));
        assert_eq!(*w.walk.borrow(), Some(Walk { top: sig(2499), before: sig(1501) }));
        let first_pass = w.decoded.borrow().len();
        assert!(walk_target(&w, "T", &limits()).await.unwrap().complete);
        let decoded = w.decoded.borrow();
        // the failed one is retried first, then the walk carries on; nothing skipped or doubled
        assert_eq!(decoded[first_pass], sig(1500));
        let mut all = decoded.clone();
        all.remove(first_pass - 1); // the failed attempt
        assert_eq!(all, expected(101, 2500));
        assert_eq!(w.cursor.borrow().as_deref(), Some(sig(2499).as_str()));
    }

    #[tokio::test]
    async fn budgets_resume_and_newer_signatures_wait_for_the_next_walk() {
        let w = FakeWalker::with_history(2500);
        let lim = Limits { page: 400, max_pages: 2, tx_budget: 300, ..limits() };
        let mut passes = 0;
        loop {
            passes += 1;
            let r = walk_target(&w, "T", &lim).await.unwrap();
            if passes == 2 {
                // deposits keep arriving while the first walk is still under way
                w.push_newer(2500..2510);
            }
            if r.complete {
                break;
            }
            assert!(passes < 50);
        }
        assert!(passes > 5);
        assert_eq!(w.cursor.borrow().as_deref(), Some(sig(2499).as_str()));
        assert!(walk_target(&w, "T", &lim).await.unwrap().complete);
        assert_eq!(w.cursor.borrow().as_deref(), Some(sig(2509).as_str()));
        let mut want = expected(0, 2500);
        want.extend(expected(2500, 2510));
        assert_eq!(*w.decoded.borrow(), want);
    }

    #[tokio::test]
    async fn an_undecodable_signature_is_retried_then_recorded() {
        let w = FakeWalker::with_history(50);
        w.script(&sig(20), vec![Outcome::Unavailable, Outcome::Unavailable, Outcome::Unavailable]);
        assert!(walk_target(&w, "T", &limits()).await.is_err());
        assert!(walk_target(&w, "T", &limits()).await.is_err());
        assert!(w.skipped.borrow().is_empty());
        let r = walk_target(&w, "T", &limits()).await.unwrap();
        assert!(r.complete);
        assert_eq!(r.skipped, 1);
        assert_eq!(*w.skipped.borrow(), vec![sig(20)]);
        assert_eq!(w.decoded.borrow().iter().filter(|s| **s == sig(20)).count(), 3);
        assert_eq!(w.decoded.borrow().iter().filter(|s| **s == sig(19)).count(), 1);
    }

    #[tokio::test]
    async fn since_floor_stops_the_walk() {
        let w = FakeWalker::with_history(2500);
        let lim = Limits { since_ms: 3_000_000, ..limits() }; // block_time 3000 s = sig 2000
        assert!(walk_target(&w, "T", &lim).await.unwrap().complete);
        assert_eq!(*w.decoded.borrow(), expected(2000, 2500));
        assert_eq!(w.cursor.borrow().as_deref(), Some(sig(2499).as_str()));
        // a history entirely older than the floor still records a cursor (no re-reading next pass)
        let old = FakeWalker::with_history(10);
        assert!(walk_target(&old, "T", &lim).await.unwrap().complete);
        assert!(old.decoded.borrow().is_empty());
        assert_eq!(old.cursor.borrow().as_deref(), Some(sig(9).as_str()));
    }
}
