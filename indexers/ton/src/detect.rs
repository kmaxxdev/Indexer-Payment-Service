//! Deposit detection, kept free of Dragonfly and tonapi (behind the `Sink` / `Chain` / `State`
//! traits) so it is tested offline with fakes.
//!
//! * [`publish`]: the emission order. A deposit already marked seen is skipped; otherwise it is
//!   XADDed and only then marked seen. A failed XADD leaves no marker and returns an error, and the
//!   walk stays behind the event, so the deposit is retried instead of lost. A marker write that
//!   fails after a good XADD costs at most a duplicate stream entry, which payments dedupes durably
//!   on (network, txid, log_index, address).
//! * [`handle_event`]: parse an event and publish its deposits; a USDT transfer counts only when it
//!   arrived in the recipient's canonical USDT jetton wallet (the master's `get_wallet_address`).
//! * [`walk_account`]: the resumable walk over one account's events, shared by the webhook and
//!   the backfill.

use anyhow::{anyhow, Context};
use serde_json::Value;

use crate::store::Deposit;
use crate::tonapi::{self, EventsPage};

/// Where deposits go: the watched registry, the emitted markers and the output stream.
pub trait Sink {
    fn watched(&self, owner: &str) -> bool;
    async fn seen(&self, d: &Deposit) -> anyhow::Result<bool>;
    async fn emit(&self, d: &Deposit, source: &str) -> anyhow::Result<()>;
    async fn mark_seen(&self, d: &Deposit) -> anyhow::Result<()>;
}

/// The chain as tonapi shows it.
pub trait Chain {
    /// Events of `account` strictly older than `before_lt`, newest first.
    async fn events(&self, account: &str, before_lt: Option<u64>, limit: u32) -> anyhow::Result<EventsPage>;
    /// The canonical USDT jetton wallet of `owner`. `Ok(None)` = the master gave no usable answer.
    async fn usdt_wallet(&self, owner: &str) -> anyhow::Result<Option<String>>;
}

/// Per-account walk state.
pub trait State {
    async fn cursor(&self, account: &str) -> anyhow::Result<Option<u64>>;
    async fn set_cursor(&self, account: &str, lt: u64) -> anyhow::Result<()>;
    async fn walk(&self, account: &str) -> anyhow::Result<Option<Walk>>;
    async fn set_walk(&self, account: &str, w: &Walk) -> anyhow::Result<()>;
    async fn clear_walk(&self, account: &str) -> anyhow::Result<()>;
    async fn bump_failure(&self, event_id: &str) -> anyhow::Result<u32>;
    async fn record_skipped(&self, account: &str, event_id: &str, reason: &str) -> anyhow::Result<()>;
}

/// A walk under way: `top` = lt of the newest event when it started, `before` = lt of the oldest
/// event handled so far (the next page is `before_lt = before`), `hold` = the lowest lt of an event
/// still in progress seen by this walk (the cursor must stay below it).
#[derive(Debug, Clone, Copy, PartialEq)]
pub struct Walk {
    pub top: u64,
    pub before: u64,
    pub hold: Option<u64>,
}

#[derive(Debug, PartialEq)]
pub enum Handled {
    /// Every deposit in the event is in the stream (now or before), or it has none.
    Done { emitted: usize },
    /// The event cannot be handled completely now; counted against it and retried.
    Unavailable(String),
}

#[derive(Debug, Clone)]
pub struct Limits {
    /// Events per page (tonapi max 100).
    pub page: u32,
    /// Pages per account per walk; the walk resumes where it stopped.
    pub max_pages: usize,
    /// Tries before an event that cannot be handled is given up and recorded.
    pub max_failures: u32,
    /// Ignore events older than this (unix ms); 0 = the whole history.
    pub since_ms: i64,
    /// An event still `in_progress` this long after its timestamp is recorded and passed instead of
    /// holding the cursor forever.
    pub stuck_after_ms: i64,
}

#[derive(Debug, Default, PartialEq)]
pub struct Report {
    pub emitted: usize,
    pub handled: usize,
    pub skipped: usize,
    /// An event still in progress held the cursor back: walk again shortly.
    pub held: bool,
    /// The walk reached the cursor (or the start of history / the `since` floor).
    pub complete: bool,
}

/// Emit `d` unless it is not ours or already emitted. `Ok(true)` = XADDed now.
pub async fn publish<S: Sink>(sink: &S, d: &Deposit, source: &str) -> anyhow::Result<bool> {
    if !sink.watched(&d.to) {
        return Ok(false);
    }
    if sink.seen(d).await.context("dedup lookup")? {
        tracing::debug!(txid = %d.txid, log_index = d.log_index, source, "already emitted");
        return Ok(false);
    }
    sink.emit(d, source).await.context("XADD")?;
    if let Err(e) = sink.mark_seen(d).await {
        tracing::warn!(
            txid = %d.txid,
            log_index = d.log_index,
            "seen marker not written ({e:#}) — a re-scan may emit it again; payments dedupes on (network, txid, log_index, address)"
        );
    }
    Ok(true)
}

/// Parse one (complete) event and publish its deposits. `Err` = a transport or publish failure.
pub async fn handle_event<E: Chain + Sink>(env: &E, ev: &Value, source: &str) -> anyhow::Result<Handled> {
    let candidates = match tonapi::parse_event(ev, &|a| env.watched(a)) {
        Ok(c) => c,
        Err(why) => return Ok(Handled::Unavailable(why)),
    };
    let mut emitted = 0;
    for c in candidates {
        if let Some(named) = &c.jetton_wallet {
            let Some(canonical) = env.usdt_wallet(&c.deposit.to).await.context("USDT jetton wallet lookup")? else {
                return Ok(Handled::Unavailable(format!("the USDT master gave no jetton wallet for {}", c.deposit.to)));
            };
            if *named != canonical {
                tracing::warn!(
                    event_id = %c.deposit.txid,
                    action = c.deposit.log_index,
                    owner = %c.deposit.to,
                    named = %named,
                    canonical = %canonical,
                    amount_raw = %c.deposit.amount_raw,
                    "USDT transfer into a jetton wallet that is not the owner's canonical USDT wallet — ignored"
                );
                continue;
            }
        }
        if publish(env, &c.deposit, source).await? {
            emitted += 1;
        }
    }
    Ok(Handled::Done { emitted })
}

async fn save<E: State>(env: &E, account: &str, top: Option<u64>, before: Option<u64>, hold: Option<u64>) -> anyhow::Result<()> {
    if let (Some(top), Some(before)) = (top, before) {
        env.set_walk(account, &Walk { top, before, hold }).await?;
    }
    Ok(())
}

/// Save progress on the way out of a failed walk; the original error is the one returned.
async fn save_then<E: State>(env: &E, account: &str, top: Option<u64>, before: Option<u64>, hold: Option<u64>, err: anyhow::Error) -> anyhow::Error {
    if let Err(e) = save(env, account, top, before, hold).await {
        tracing::warn!(account, "walk progress not saved ({e:#}) — the next pass redoes part of it");
    }
    err
}

/// Walk `account`'s events newest-first (pages of `lim.page`, `before_lt` = the oldest lt handled)
/// down to its cursor — every event with lt ≤ cursor is processed — and handle each complete event
/// before moving past it. The walk state is saved after every page, so a walk cut short (page
/// budget, an error) resumes exactly where it stopped and a gap of any size is covered in bounded
/// steps; a new account is walked back to the start of its history. An event that cannot be
/// handled stops the walk just above it (retried next time); only one that fails
/// `lim.max_failures` times is given up, logged at error level and recorded. Events still in
/// progress are not handled and hold the new cursor below their lt, so they are read again once
/// complete (events above them are re-handled then; the seen markers and payments dedupe that).
pub async fn walk_account<E: Chain + Sink + State>(env: &E, account: &str, lim: &Limits, now_ms: i64, source: &str) -> anyhow::Result<Report> {
    let cursor = env.cursor(account).await?.unwrap_or(0);
    let resumed = env.walk(account).await?;
    let had_state = resumed.is_some();
    let (mut top, mut before, mut hold) = match resumed {
        Some(w) => (Some(w.top), Some(w.before), w.hold),
        None => (None, None, None),
    };
    let mut report = Report { held: hold.is_some(), ..Report::default() };
    let mut pages = 0;
    loop {
        let page = env.events(account, before, lim.page).await.context("events")?;
        if page.events.is_empty() {
            break;
        }
        pages += 1;
        let mut done = false;
        for ev in &page.events {
            let Some(m) = tonapi::event_meta(ev) else {
                return Err(save_then(env, account, top, before, hold, anyhow!("event without event_id / lt")).await);
            };
            if m.lt <= cursor {
                done = true;
                break;
            }
            if before.is_some_and(|b| m.lt >= b) {
                continue; // never walk back up (overlapping pages)
            }
            if top.is_none() {
                top = Some(m.lt);
            }
            if lim.since_ms > 0 && m.timestamp_ms > 0 && m.timestamp_ms < lim.since_ms {
                done = true;
                break;
            }
            let event_id = ev.get("event_id").and_then(Value::as_str).unwrap_or_default();
            if m.in_progress {
                if m.timestamp_ms > 0 && now_ms - m.timestamp_ms > lim.stuck_after_ms {
                    tracing::error!(account, event_id, lt = m.lt, "event still in progress long after its timestamp — recorded in ton:bf:skipped and passed");
                    if let Err(e) = env.record_skipped(account, event_id, "still in progress").await {
                        return Err(save_then(env, account, top, before, hold, e).await);
                    }
                    report.skipped += 1;
                } else {
                    hold = Some(hold.map_or(m.lt, |h| h.min(m.lt)));
                    report.held = true;
                }
            } else {
                report.handled += 1;
                match handle_event(env, ev, source).await {
                    Ok(Handled::Done { emitted }) => report.emitted += emitted,
                    Ok(Handled::Unavailable(why)) => {
                        let tries = match env.bump_failure(event_id).await {
                            Ok(n) => n,
                            Err(e) => return Err(save_then(env, account, top, before, hold, e).await),
                        };
                        if tries < lim.max_failures {
                            let e = anyhow!("event {event_id} not handled ({why}), try {tries}/{} — the walk resumes here", lim.max_failures);
                            return Err(save_then(env, account, top, before, hold, e).await);
                        }
                        tracing::error!(account, event_id, tries, "giving up on an event ({why}) — recorded in ton:bf:skipped; any deposit in it was NOT emitted");
                        if let Err(e) = env.record_skipped(account, event_id, &why).await {
                            return Err(save_then(env, account, top, before, hold, e).await);
                        }
                        report.skipped += 1;
                    }
                    Err(e) => {
                        let e = e.context(format!("event {event_id} not processed — the walk resumes here"));
                        return Err(save_then(env, account, top, before, hold, e).await);
                    }
                }
            }
            before = Some(m.lt);
        }
        save(env, account, top, before, hold).await?;
        if done || page.next_from == 0 {
            break;
        }
        if pages >= lim.max_pages {
            return Ok(report);
        }
    }
    let new_cursor = match (top, hold) {
        (Some(_), Some(h)) => h.saturating_sub(1).max(cursor),
        (Some(t), None) => t,
        (None, _) => cursor,
    };
    if new_cursor != cursor {
        env.set_cursor(account, new_cursor).await?;
    }
    if had_state || before.is_some() {
        env.clear_walk(account).await?;
    }
    report.complete = true;
    Ok(report)
}

#[cfg(test)]
mod tests {
    use super::*;
    use serde_json::json;
    use std::cell::{Cell, RefCell};
    use std::collections::{HashMap, HashSet};

    const WATCHED: &str = "0:1111111111111111111111111111111111111111111111111111111111111111";
    const SENDER: &str = "0:2222222222222222222222222222222222222222222222222222222222222222";
    const CANONICAL_JW: &str = "0:bbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbb";
    const NOW: i64 = 1_800_000_000_000;

    fn lt(i: u64) -> u64 {
        1_000_000 + i * 10
    }

    fn eid(i: u64) -> String {
        format!("evt{i:05}")
    }

    /// Event `i`: 1 TON to the watched account, timestamp = 1000 + i seconds.
    fn ton_event(i: u64) -> Value {
        json!({
            "event_id": eid(i), "lt": lt(i), "timestamp": 1000 + i, "in_progress": false,
            "actions": [{"type": "TonTransfer", "status": "ok", "TonTransfer": {
                "sender": {"address": SENDER}, "recipient": {"address": WATCHED}, "amount": 1_000_000_000u64 }}]
        })
    }

    fn usdt_event(id: &str, lt: u64, recipients_wallet: &str) -> Value {
        json!({
            "event_id": id, "lt": lt, "timestamp": 2000, "in_progress": false,
            "actions": [{"type": "JettonTransfer", "status": "ok", "JettonTransfer": {
                "sender": {"address": SENDER}, "recipient": {"address": WATCHED},
                "senders_wallet": "0:aaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaa",
                "recipients_wallet": recipients_wallet, "amount": "25000000",
                "jetton": {"address": tonapi::USDT_MASTER_RAW, "symbol": "USD₮", "decimals": 6, "verification": "whitelist"} }}]
        })
    }

    #[derive(Default)]
    struct Fake {
        /// newest first
        events: RefCell<Vec<Value>>,
        stream: RefCell<Vec<Deposit>>,
        seen: RefCell<HashSet<(String, i64)>>,
        fail_emit: RefCell<HashSet<String>>,
        jw: RefCell<Option<String>>,
        jw_calls: Cell<usize>,
        cursor: RefCell<Option<u64>>,
        walk: RefCell<Option<Walk>>,
        failures: RefCell<HashMap<String, u32>>,
        skipped: RefCell<Vec<String>>,
        pages: Cell<usize>,
    }

    impl Fake {
        fn with_history(n: u64) -> Self {
            let f = Fake { jw: RefCell::new(Some(CANONICAL_JW.into())), ..Default::default() };
            for i in 0..n {
                f.events.borrow_mut().insert(0, ton_event(i));
            }
            f
        }
        fn emitted_ids(&self) -> Vec<String> {
            self.stream.borrow().iter().map(|d| d.txid.clone()).collect()
        }
    }

    impl Sink for Fake {
        fn watched(&self, owner: &str) -> bool {
            owner == WATCHED
        }
        async fn seen(&self, d: &Deposit) -> anyhow::Result<bool> {
            Ok(self.seen.borrow().contains(&(d.txid.clone(), d.log_index)))
        }
        async fn emit(&self, d: &Deposit, _source: &str) -> anyhow::Result<()> {
            if self.fail_emit.borrow_mut().remove(&d.txid) {
                return Err(anyhow!("XADD failed"));
            }
            self.stream.borrow_mut().push(d.clone());
            Ok(())
        }
        async fn mark_seen(&self, d: &Deposit) -> anyhow::Result<()> {
            self.seen.borrow_mut().insert((d.txid.clone(), d.log_index));
            Ok(())
        }
    }

    impl Chain for Fake {
        async fn events(&self, _a: &str, before_lt: Option<u64>, limit: u32) -> anyhow::Result<EventsPage> {
            self.pages.set(self.pages.get() + 1);
            let all = self.events.borrow();
            let events: Vec<Value> =
                all.iter().filter(|e| before_lt.is_none_or(|b| e["lt"].as_u64().unwrap() < b)).take(limit as usize).cloned().collect();
            let next_from = events.last().map(|e| e["lt"].as_u64().unwrap()).unwrap_or(0);
            Ok(EventsPage { events, next_from })
        }
        async fn usdt_wallet(&self, _owner: &str) -> anyhow::Result<Option<String>> {
            self.jw_calls.set(self.jw_calls.get() + 1);
            Ok(self.jw.borrow().clone())
        }
    }

    impl State for Fake {
        async fn cursor(&self, _a: &str) -> anyhow::Result<Option<u64>> {
            Ok(*self.cursor.borrow())
        }
        async fn set_cursor(&self, _a: &str, lt: u64) -> anyhow::Result<()> {
            *self.cursor.borrow_mut() = Some(lt);
            Ok(())
        }
        async fn walk(&self, _a: &str) -> anyhow::Result<Option<Walk>> {
            Ok(*self.walk.borrow())
        }
        async fn set_walk(&self, _a: &str, w: &Walk) -> anyhow::Result<()> {
            *self.walk.borrow_mut() = Some(*w);
            Ok(())
        }
        async fn clear_walk(&self, _a: &str) -> anyhow::Result<()> {
            *self.walk.borrow_mut() = None;
            Ok(())
        }
        async fn bump_failure(&self, id: &str) -> anyhow::Result<u32> {
            let mut f = self.failures.borrow_mut();
            let n = f.entry(id.to_string()).or_default();
            *n += 1;
            Ok(*n)
        }
        async fn record_skipped(&self, _a: &str, id: &str, _why: &str) -> anyhow::Result<()> {
            self.skipped.borrow_mut().push(id.to_string());
            Ok(())
        }
    }

    fn limits() -> Limits {
        Limits { page: 100, max_pages: 1000, max_failures: 3, since_ms: 0, stuck_after_ms: 3_600_000 }
    }

    fn ids(range: std::ops::Range<u64>) -> Vec<String> {
        range.rev().map(eid).collect()
    }

    #[tokio::test]
    async fn pages_past_twenty_events_down_to_the_cursor() {
        // the old code read one page of 20 and a 7-day window: 230 new events lost 210
        let f = Fake::with_history(250);
        *f.cursor.borrow_mut() = Some(lt(19));
        let r = walk_account(&f, WATCHED, &limits(), NOW, "backfill").await.unwrap();
        assert!(r.complete);
        assert_eq!(f.emitted_ids(), ids(20..250));
        assert_eq!(*f.cursor.borrow(), Some(lt(249)));
        assert!(f.walk.borrow().is_none());
        // nothing new: one page, nothing emitted
        f.pages.set(0);
        let r = walk_account(&f, WATCHED, &limits(), NOW, "backfill").await.unwrap();
        assert!(r.complete && r.handled == 0);
        assert_eq!(f.pages.get(), 1);
    }

    #[tokio::test]
    async fn a_new_account_is_walked_to_its_first_event_regardless_of_age() {
        let f = Fake::with_history(345);
        assert!(walk_account(&f, WATCHED, &limits(), NOW, "backfill").await.unwrap().complete);
        assert_eq!(f.emitted_ids(), ids(0..345));
    }

    #[tokio::test]
    async fn a_publish_failure_keeps_the_walk_behind_the_event() {
        let f = Fake::with_history(250);
        f.fail_emit.borrow_mut().insert(eid(120));
        assert!(walk_account(&f, WATCHED, &limits(), NOW, "backfill").await.is_err());
        assert_eq!(*f.cursor.borrow(), None);
        assert_eq!(*f.walk.borrow(), Some(Walk { top: lt(249), before: lt(121), hold: None }));
        assert!(walk_account(&f, WATCHED, &limits(), NOW, "backfill").await.unwrap().complete);
        assert_eq!(f.emitted_ids(), ids(0..250));
        assert_eq!(*f.cursor.borrow(), Some(lt(249)));
    }

    #[tokio::test]
    async fn page_budget_resumes_and_new_events_wait_for_the_next_walk() {
        let f = Fake::with_history(250);
        let lim = Limits { page: 30, max_pages: 2, ..limits() };
        let mut passes = 0;
        while !walk_account(&f, WATCHED, &lim, NOW, "backfill").await.unwrap().complete {
            passes += 1;
            if passes == 1 {
                for i in 250..260 {
                    f.events.borrow_mut().insert(0, ton_event(i));
                }
            }
            assert!(passes < 50);
        }
        assert_eq!(*f.cursor.borrow(), Some(lt(249)));
        assert!(walk_account(&f, WATCHED, &lim, NOW, "backfill").await.unwrap().complete);
        let mut want = ids(0..250);
        want.extend(ids(250..260));
        assert_eq!(f.emitted_ids(), want);
    }

    #[tokio::test]
    async fn an_event_in_progress_holds_the_cursor_below_it() {
        let f = Fake::with_history(10);
        // event 5 is still in progress (recent)
        f.events.borrow_mut()[4]["in_progress"] = json!(true);
        f.events.borrow_mut()[4]["timestamp"] = json!(NOW / 1000 - 10);
        let r = walk_account(&f, WATCHED, &limits(), NOW, "webhook").await.unwrap();
        assert!(r.complete && r.held);
        assert_eq!(*f.cursor.borrow(), Some(lt(5) - 1));
        assert!(!f.emitted_ids().contains(&eid(5)));
        // it completes: the next walk emits it; the ones above it are not emitted twice
        f.events.borrow_mut()[4]["in_progress"] = json!(false);
        let r = walk_account(&f, WATCHED, &limits(), NOW, "webhook").await.unwrap();
        assert!(r.complete && !r.held);
        assert_eq!(r.emitted, 1);
        assert_eq!(*f.cursor.borrow(), Some(lt(9)));
        assert_eq!(f.emitted_ids().len(), 10);
        // one stuck for hours is recorded and passed instead of holding the cursor forever
        let g = Fake::with_history(3);
        g.events.borrow_mut()[0]["in_progress"] = json!(true);
        let r = walk_account(&g, WATCHED, &limits(), NOW, "backfill").await.unwrap();
        assert!(r.complete && !r.held);
        assert_eq!(*g.skipped.borrow(), vec![eid(2)]);
        assert_eq!(*g.cursor.borrow(), Some(lt(2)));
    }

    #[tokio::test]
    async fn usdt_counts_only_through_the_canonical_jetton_wallet() {
        let f = Fake::with_history(0);
        f.events.borrow_mut().push(usdt_event("forged", lt(2), "0:dddddddddddddddddddddddddddddddddddddddddddddddddddddddddddddddd"));
        f.events.borrow_mut().push(usdt_event("real", lt(1), CANONICAL_JW));
        assert!(walk_account(&f, WATCHED, &limits(), NOW, "backfill").await.unwrap().complete);
        assert_eq!(f.emitted_ids(), vec!["real".to_string()]);
        assert_eq!(f.stream.borrow()[0].asset, "USDT");
        assert_eq!(f.stream.borrow()[0].amount_raw, "25000000");
        // the fixture's look-alike (right master claimed, wrong wallet) is ignored too
        let v: Value = serde_json::from_str(include_str!("../tests/fixtures/tonapi_events.json")).unwrap();
        let g = Fake::with_history(0);
        assert_eq!(handle_event(&g, &v["events"][3], "backfill").await.unwrap(), Handled::Done { emitted: 0 });
        assert_eq!(handle_event(&g, &v["events"][0], "backfill").await.unwrap(), Handled::Done { emitted: 2 });
    }

    #[tokio::test]
    async fn no_wallet_answer_is_retried_then_recorded() {
        let f = Fake::with_history(0);
        *f.jw.borrow_mut() = None;
        f.events.borrow_mut().push(usdt_event("e1", lt(3), CANONICAL_JW));
        f.events.borrow_mut().push(ton_event(1));
        assert!(walk_account(&f, WATCHED, &limits(), NOW, "backfill").await.is_err());
        assert!(walk_account(&f, WATCHED, &limits(), NOW, "backfill").await.is_err());
        assert!(f.emitted_ids().is_empty());
        let r = walk_account(&f, WATCHED, &limits(), NOW, "backfill").await.unwrap();
        assert!(r.complete);
        assert_eq!(*f.skipped.borrow(), vec!["e1".to_string()]);
        assert_eq!(f.emitted_ids(), vec![eid(1)]);
    }

    #[tokio::test]
    async fn since_floor_stops_the_walk() {
        let f = Fake::with_history(300);
        let lim = Limits { since_ms: 1_200_000, ..limits() }; // timestamp 1200 s = event 200
        assert!(walk_account(&f, WATCHED, &lim, NOW, "backfill").await.unwrap().complete);
        assert_eq!(f.emitted_ids(), ids(200..300));
        assert_eq!(*f.cursor.borrow(), Some(lt(299)));
    }
}
