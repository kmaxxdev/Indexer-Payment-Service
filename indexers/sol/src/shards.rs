//! Helius webhook sharding: the watched set spread over up to `max` enhanced webhooks of at most
//! `size` addresses each (Helius caps a webhook at 100,000 `accountAddresses`; Business allows 50
//! webhooks per account).
//!
//! * Shard `n` is the webhook whose `webhookURL` is `HELIUS_WEBHOOK_URL` (n = 0, the former single
//!   webhook) or `HELIUS_WEBHOOK_URL/<n>` (see `helius::shard_url`); the receiver accepts them all.
//! * Assignment is stable: an address, once in shard `n` (`solana:provider:shard:<n>` in
//!   Dragonfly), stays there. New addresses fill the lowest shard with room.
//! * Every create / edit costs 100 credits whatever it changes (PUT replaces the whole list), so
//!   new addresses are batched: at most one batch per `min_interval`, and a batch PUTs only the
//!   shards whose list changed (normally one). Until its shard is pushed an address is
//!   "unconfirmed" and the backfill walks it every pass, so nothing is missed meanwhile.
//! * Addresses that stop being watched stay on their shard's list (harmless: a deposit to an
//!   unwatched address is dropped at emit time) and keep their slot.
//! * Restart: the assignment comes back from Dragonfly, the provider state from one `GET
//!   /v0/webhooks` (free); a shard whose list differs, whose settings are stale or that is missing
//!   on the provider is pushed (or created) in the next batch. A PUT answered 404 re-lists and
//!   recreates that shard at once. The provider list is re-read every `VERIFY_EVERY`.

use std::collections::BTreeMap;
use std::sync::atomic::{AtomicBool, Ordering};
use std::sync::Mutex;

use anyhow::anyhow;
use serde_json::{json, Value};

use crate::registry::{parse, Registry};

/// Helius hard limit on `accountAddresses` per webhook.
pub const MAX_WEBHOOK_ADDRESSES: usize = 100_000;
/// Re-read the provider list (free) this often to notice a webhook deleted by hand.
pub const VERIFY_EVERY_MS: i64 = 6 * 3600 * 1000;
/// Helius bills every webhook create / edit / delete this much.
pub const CREDITS_PER_EDIT: u64 = 100;

/// One of our webhooks as the provider lists it.
#[derive(Clone, Debug, PartialEq)]
pub struct Remote {
    pub id: String,
    pub shard: usize,
    pub addresses: Vec<String>,
    /// Its settings are ours (types, kind, auth header): no push needed for them.
    pub current: bool,
}

#[derive(Debug, PartialEq)]
pub enum PutOutcome {
    Updated,
    /// 404: the webhook was deleted on the provider side.
    Gone,
}

/// The Helius webhook API (mocked in tests).
pub trait Provider {
    /// Our webhooks (by URL), with their shard index.
    async fn list(&self) -> anyhow::Result<Vec<Remote>>;
    async fn create(&self, shard: usize, addresses: &[String]) -> anyhow::Result<String>;
    async fn put(&self, id: &str, shard: usize, addresses: &[String]) -> anyhow::Result<PutOutcome>;
}

/// The persisted assignment (Dragonfly in production, mocked in tests).
pub trait Store {
    async fn members(&self, shard: usize) -> anyhow::Result<Vec<String>>;
    async fn assign(&self, shard: usize, addresses: &[String]) -> anyhow::Result<()>;
    async fn last_batch_at(&self) -> anyhow::Result<Option<i64>>;
    async fn set_last_batch_at(&self, ms: i64) -> anyhow::Result<()>;
    /// Drop the pre-sharding state (`solana:provider:subscribed`).
    async fn forget_legacy(&self) -> anyhow::Result<()>;
}

#[derive(Clone, Debug)]
pub struct Config {
    /// Addresses per shard (≤ MAX_WEBHOOK_ADDRESSES).
    pub size: usize,
    /// Shards (webhooks) at most.
    pub max: usize,
    /// Least time between two batches of edits.
    pub min_interval_ms: i64,
}

#[derive(Clone, Debug, Default, PartialEq)]
pub struct ShardInfo {
    pub id: Option<String>,
    /// Its provider list (or settings) differs from ours: push it in the next batch.
    pub dirty: bool,
    pub last_put_ms: Option<i64>,
    /// Creates + edits by this process.
    pub edits: u64,
}

#[derive(Clone, Debug, Default)]
pub struct State {
    pub resolved_at: Option<i64>,
    pub shards: BTreeMap<usize, ShardInfo>,
    pub last_batch_ms: Option<i64>,
    pub edits: u64,
    pub creates: u64,
    pub failed: u64,
    /// Watched addresses with no room in any shard (backfill only).
    pub overflow: usize,
}

#[derive(Debug, PartialEq)]
pub enum Outcome {
    /// Nothing to push.
    Idle,
    /// Changes wait for the next edit window.
    Waiting { unassigned: usize, dirty: Vec<usize>, wait_ms: i64 },
    /// One batch: `pushed` shards were created / edited, `failed` stay dirty.
    Pushed { assigned: usize, pushed: Vec<usize>, failed: Vec<usize> },
}

pub struct Sharder {
    pub cfg: Config,
    state: Mutex<State>,
    resolved: AtomicBool,
    /// One sync at a time; `state` itself is never held across an await.
    run: tokio::sync::Mutex<()>,
}

impl Sharder {
    pub fn new(mut cfg: Config) -> Self {
        cfg.size = cfg.size.clamp(1, MAX_WEBHOOK_ADDRESSES);
        cfg.max = cfg.max.max(1);
        Self { cfg, state: Mutex::default(), resolved: AtomicBool::new(false), run: tokio::sync::Mutex::new(()) }
    }

    /// The confirmation flags mean something (the provider list was read at least once).
    pub fn resolved(&self) -> bool {
        self.resolved.load(Ordering::Relaxed)
    }

    pub fn state(&self) -> State {
        self.state.lock().unwrap().clone()
    }

    fn shard_mut<R>(&self, n: usize, f: impl FnOnce(&mut ShardInfo) -> R) -> R {
        f(self.state.lock().unwrap().shards.entry(n).or_default())
    }

    /// Rebuild from Dragonfly (first time only) and the provider list; decide which shards are
    /// dirty. Addresses the provider holds on shard `n` that are assigned nowhere are adopted into
    /// `n` (the pre-sharding webhook becomes shard 0 this way, and a lost Dragonfly is refilled).
    pub async fn resolve(&self, reg: &Registry, p: &impl Provider, s: &impl Store, now_ms: i64) -> anyhow::Result<()> {
        let remote = p.list().await?;
        let first = !self.resolved();
        if first {
            let top = remote.iter().map(|r| r.shard + 1).max().unwrap_or(0).max(self.cfg.max);
            for n in 0..top {
                let keys: Vec<_> = s.members(n).await?.iter().filter_map(|a| parse(a)).collect();
                if !keys.is_empty() {
                    reg.set_shard(n, &keys);
                }
            }
        }
        let mut by_shard: BTreeMap<usize, &Remote> = BTreeMap::new();
        for r in &remote {
            if let Some(prev) = by_shard.get(&r.shard) {
                tracing::warn!(shard = r.shard, kept = %prev.id, extra = %r.id, "two Helius webhooks for one shard URL — delete the extra one (it doubles event credits)");
                continue;
            }
            by_shard.insert(r.shard, r);
        }
        for (n, r) in &by_shard {
            let adopt: Vec<String> = {
                let keys: Vec<_> = r.addresses.iter().filter_map(|a| parse(a)).collect();
                let before = reg.shard_len(*n);
                reg.set_shard(*n, &keys);
                if reg.shard_len(*n) == before {
                    Vec::new()
                } else {
                    // persist what was adopted (the whole remote list: SADD ignores the known ones)
                    r.addresses.clone()
                }
            };
            if !adopt.is_empty() {
                tracing::info!(shard = n, provider_addresses = r.addresses.len(), "helius: adopting the provider's list into the shard assignment");
                s.assign(*n, &adopt).await?;
            }
        }
        reg.reset_confirmed();
        let mut strays: BTreeMap<usize, usize> = BTreeMap::new();
        for (n, r) in &by_shard {
            let (_, stray) = reg.confirm_listed(*n, &r.addresses);
            strays.insert(*n, stray);
        }
        let counts = reg.shard_counts();
        {
            let mut st = self.state.lock().unwrap();
            let known: Vec<usize> = st.shards.keys().copied().collect();
            for n in known {
                if !by_shard.contains_key(&n) {
                    st.shards.get_mut(&n).unwrap().id = None;
                }
            }
            for n in 0..counts.len().max(by_shard.keys().last().map_or(0, |n| n + 1)) {
                let c = counts.get(n).copied().unwrap_or_default();
                let r = by_shard.get(&n);
                if c.assigned == 0 && r.is_none() {
                    continue;
                }
                let info = st.shards.entry(n).or_default();
                info.id = r.map(|r| r.id.clone());
                info.dirty = c.assigned > 0
                    && (r.is_none() || c.confirmed < c.assigned || strays.get(&n).copied().unwrap_or(0) > 0 || !r.is_some_and(|r| r.current));
            }
            st.resolved_at = Some(now_ms);
        }
        if first {
            let last = s.last_batch_at().await?;
            self.state.lock().unwrap().last_batch_ms = last;
            if let Err(e) = s.forget_legacy().await {
                tracing::warn!("helius: legacy subscribed set not dropped: {e:#}");
            }
        }
        self.resolved.store(true, Ordering::Relaxed);
        let st = self.state();
        tracing::info!(
            webhooks = by_shard.len(),
            dirty = ?st.shards.iter().filter(|(_, i)| i.dirty).map(|(n, _)| *n).collect::<Vec<_>>(),
            assigned = counts.iter().map(|c| c.assigned).sum::<usize>(),
            confirmed = counts.iter().map(|c| c.confirmed).sum::<usize>(),
            "helius webhooks resolved"
        );
        Ok(())
    }

    /// One provider sync: resolve if needed, then — at most once per `min_interval` — assign the
    /// new addresses and create / PUT every shard whose list changed.
    pub async fn sync(&self, reg: &Registry, p: &impl Provider, s: &impl Store, now_ms: i64) -> anyhow::Result<Outcome> {
        let _run = self.run.lock().await;
        let verify = self.state.lock().unwrap().resolved_at.is_none_or(|t| now_ms - t >= VERIFY_EVERY_MS);
        if verify {
            match self.resolve(reg, p, s, now_ms).await {
                Ok(()) => {}
                // a periodic re-check that fails keeps the known state and is retried next sync
                Err(e) if self.resolved() => tracing::warn!("helius: webhook list not re-read ({e:#}) — keeping the known state"),
                Err(e) => return Err(e),
            }
        }
        // cheap checks first: this runs on every /watch
        let unassigned = reg.unassigned_count();
        let dirty: Vec<usize> = self.state.lock().unwrap().shards.iter().filter(|(_, i)| i.dirty).map(|(n, _)| *n).collect();
        if unassigned == 0 && dirty.is_empty() {
            return Ok(Outcome::Idle);
        }
        let last = self.state.lock().unwrap().last_batch_ms;
        if let Some(t) = last {
            let wait_ms = self.cfg.min_interval_ms - (now_ms - t);
            if wait_ms > 0 {
                tracing::debug!(unassigned, ?dirty, wait_s = wait_ms / 1000, "helius: batching changes until the next edit window");
                return Ok(Outcome::Waiting { unassigned, dirty, wait_ms });
            }
        }
        let (plan, overflow) = reg.plan(self.cfg.size, self.cfg.max);
        let unassigned: usize = plan.iter().map(|(_, v)| v.len()).sum();
        let before = std::mem::replace(&mut self.state.lock().unwrap().overflow, overflow);
        if overflow > 0 && overflow != before {
            tracing::error!(
                overflow,
                shards = self.cfg.max,
                size = self.cfg.size,
                "every Helius webhook shard is full — these addresses rely on the backfill only; raise HELIUS_WEBHOOK_MAX"
            );
        }
        if unassigned == 0 && dirty.is_empty() {
            return Ok(Outcome::Idle);
        }
        // the window is taken before anything is sent: a failing provider is retried next window
        self.state.lock().unwrap().last_batch_ms = Some(now_ms);
        if let Err(e) = s.set_last_batch_at(now_ms).await {
            tracing::warn!("helius: batch time not persisted: {e:#}");
        }
        let mut touched: Vec<usize> = dirty;
        for (n, keys) in &plan {
            let strs: Vec<String> = keys.iter().map(|k| k.to_string()).collect();
            // persisted first: the assignment must survive a crash between here and the PUT
            s.assign(*n, &strs).await?;
            reg.set_shard(*n, keys);
            self.shard_mut(*n, |i| i.dirty = true);
            touched.push(*n);
        }
        touched.sort_unstable();
        touched.dedup();
        let (mut pushed, mut failed) = (Vec::new(), Vec::new());
        for n in touched {
            match self.push(reg, p, n, now_ms).await {
                Ok(()) => pushed.push(n),
                Err(e) => {
                    tracing::warn!(shard = n, "helius: shard push failed ({e:#}) — retried next window; the backfill covers its new addresses");
                    self.state.lock().unwrap().failed += 1;
                    failed.push(n);
                }
            }
        }
        tracing::info!(assigned = unassigned, ?pushed, ?failed, "helius: webhook batch");
        Ok(Outcome::Pushed { assigned: unassigned, pushed, failed })
    }

    /// Create or PUT shard `n` with its full member list. A 404 re-lists (another instance may
    /// have recreated it) and otherwise creates it again.
    async fn push(&self, reg: &Registry, p: &impl Provider, n: usize, now_ms: i64) -> anyhow::Result<()> {
        let members = reg.members(n);
        if members.is_empty() {
            self.shard_mut(n, |i| i.dirty = false);
            return Ok(());
        }
        if members.len() > MAX_WEBHOOK_ADDRESSES {
            return Err(anyhow!("shard {n} holds {} addresses, over the Helius cap {MAX_WEBHOOK_ADDRESSES}", members.len()));
        }
        let mut id = self.shard_mut(n, |i| i.id.clone());
        let mut edits = 0u64;
        let mut created = false;
        if let Some(cur) = id.clone() {
            edits += 1;
            if p.put(&cur, n, &members).await? == PutOutcome::Gone {
                tracing::warn!(shard = n, webhook_id = %cur, "helius webhook no longer exists (404) — recreating it");
                reg.unconfirm_shard(n);
                self.shard_mut(n, |i| i.id = None);
                id = None;
                if let Some(other) = p.list().await?.into_iter().find(|r| r.shard == n && r.id != cur) {
                    edits += 1;
                    if p.put(&other.id, n, &members).await? == PutOutcome::Updated {
                        id = Some(other.id);
                    }
                }
            }
        }
        let id = match id {
            Some(id) => id,
            None => {
                edits += 1;
                created = true;
                p.create(n, &members).await?
            }
        };
        reg.confirm_shard(n);
        let mut st = self.state.lock().unwrap();
        st.edits += edits;
        st.creates += created as u64;
        let i = st.shards.entry(n).or_default();
        i.id = Some(id);
        i.dirty = false;
        i.last_put_ms = Some(now_ms);
        i.edits += edits;
        Ok(())
    }

    /// The /status view: per shard counts and ids, edits and their credit cost.
    pub fn status(&self, reg: &Registry) -> Value {
        let st = self.state();
        let counts = reg.shard_counts();
        let top = counts.len().max(st.shards.keys().last().map_or(0, |n| n + 1));
        let shards: Vec<Value> = (0..top)
            .filter_map(|n| {
                let c = counts.get(n).copied().unwrap_or_default();
                let i = st.shards.get(&n).cloned().unwrap_or_default();
                (c.assigned > 0 || i.id.is_some()).then(|| {
                    json!({
                        "shard": n,
                        "webhook_id": i.id,
                        "addresses": c.assigned,
                        "confirmed": c.confirmed,
                        "unwatched": c.unwatched,
                        "room": self.cfg.size.saturating_sub(c.assigned),
                        "dirty": i.dirty,
                        "last_put_at": i.last_put_ms,
                        "edits": i.edits,
                    })
                })
            })
            .collect();
        json!({
            "max": self.cfg.max,
            "shard_size": self.cfg.size,
            "min_interval_ms": self.cfg.min_interval_ms,
            "resolved_at": st.resolved_at,
            "last_batch_at": st.last_batch_ms,
            "next_batch_after": st.last_batch_ms.map(|t| t + self.cfg.min_interval_ms),
            "unassigned": reg.unassigned_count(),
            "overflow": st.overflow,
            "edits_this_process": st.edits,
            "creates_this_process": st.creates,
            "failed_pushes_this_process": st.failed,
            "edit_credits_this_process": st.edits * CREDITS_PER_EDIT,
            "shards": shards,
        })
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::registry::tests::addrs;
    use std::collections::{HashMap, HashSet};

    /// A Helius stand-in: webhooks by id, a call log, and a switch to delete one.
    #[derive(Default)]
    struct FakeHelius {
        hooks: Mutex<BTreeMap<String, Remote>>,
        calls: Mutex<Vec<String>>,
        next: Mutex<u32>,
    }

    impl FakeHelius {
        fn calls(&self) -> Vec<String> {
            std::mem::take(&mut *self.calls.lock().unwrap())
        }
        fn list_of(&self, shard: usize) -> HashSet<String> {
            self.hooks.lock().unwrap().values().find(|r| r.shard == shard).map(|r| r.addresses.iter().cloned().collect()).unwrap_or_default()
        }
        fn delete_shard(&self, shard: usize) {
            self.hooks.lock().unwrap().retain(|_, r| r.shard != shard);
        }
    }

    impl Provider for FakeHelius {
        async fn list(&self) -> anyhow::Result<Vec<Remote>> {
            self.calls.lock().unwrap().push("GET".into());
            Ok(self.hooks.lock().unwrap().values().cloned().collect())
        }
        async fn create(&self, shard: usize, addresses: &[String]) -> anyhow::Result<String> {
            self.calls.lock().unwrap().push(format!("POST {shard} {}", addresses.len()));
            let mut n = self.next.lock().unwrap();
            *n += 1;
            let id = format!("wh-{n}");
            self.hooks.lock().unwrap().insert(id.clone(), Remote { id: id.clone(), shard, addresses: addresses.to_vec(), current: true });
            Ok(id)
        }
        async fn put(&self, id: &str, shard: usize, addresses: &[String]) -> anyhow::Result<PutOutcome> {
            self.calls.lock().unwrap().push(format!("PUT {shard} {}", addresses.len()));
            match self.hooks.lock().unwrap().get_mut(id) {
                Some(r) => {
                    r.addresses = addresses.to_vec();
                    r.current = true;
                    Ok(PutOutcome::Updated)
                }
                None => Ok(PutOutcome::Gone),
            }
        }
    }

    #[derive(Default)]
    struct FakeStore {
        sets: Mutex<HashMap<usize, HashSet<String>>>,
        last: Mutex<Option<i64>>,
    }

    impl Store for FakeStore {
        async fn members(&self, shard: usize) -> anyhow::Result<Vec<String>> {
            Ok(self.sets.lock().unwrap().get(&shard).map(|s| s.iter().cloned().collect()).unwrap_or_default())
        }
        async fn assign(&self, shard: usize, addresses: &[String]) -> anyhow::Result<()> {
            self.sets.lock().unwrap().entry(shard).or_default().extend(addresses.iter().cloned());
            Ok(())
        }
        async fn last_batch_at(&self) -> anyhow::Result<Option<i64>> {
            Ok(*self.last.lock().unwrap())
        }
        async fn set_last_batch_at(&self, ms: i64) -> anyhow::Result<()> {
            *self.last.lock().unwrap() = Some(ms);
            Ok(())
        }
        async fn forget_legacy(&self) -> anyhow::Result<()> {
            Ok(())
        }
    }

    const MIN: i64 = 300_000;

    fn sharder(size: usize, max: usize) -> Sharder {
        Sharder::new(Config { size, max, min_interval_ms: MIN })
    }

    fn shard_of(s: &FakeStore, a: &str) -> Option<usize> {
        s.sets.lock().unwrap().iter().find(|(_, v)| v.contains(a)).map(|(n, _)| *n)
    }

    #[tokio::test]
    async fn fills_the_lowest_shard_rolls_over_and_puts_only_touched_shards() {
        let (reg, p, s, sh) = (Registry::default(), FakeHelius::default(), FakeStore::default(), sharder(3, 4));
        let a = addrs(12);
        reg.add_many(a[..5].iter().map(String::as_str));
        // first sync: no webhook yet → shard 0 gets 3, shard 1 the other 2; two creates
        let out = sh.sync(&reg, &p, &s, 0).await.unwrap();
        assert_eq!(out, Outcome::Pushed { assigned: 5, pushed: vec![0, 1], failed: vec![] });
        assert_eq!(p.calls(), vec!["GET", "POST 0 3", "POST 1 2"]);
        assert_eq!(p.list_of(0).len() + p.list_of(1).len(), 5);
        assert_eq!(reg.unconfirmed_count(), 0);

        // one new address inside the window: waits (no PUT), and is unconfirmed meanwhile
        reg.add(&a[5]);
        let out = sh.sync(&reg, &p, &s, 60_000).await.unwrap();
        assert_eq!(out, Outcome::Waiting { unassigned: 1, dirty: vec![], wait_ms: MIN - 60_000 });
        assert!(p.calls().is_empty());
        assert_eq!(reg.unconfirmed(None, 10), vec![a[5].clone()]);

        // more arrive; the window opens: one batch, only shard 1 (room 1) and shard 2 are PUT/created
        reg.add_many(a[6..9].iter().map(String::as_str));
        let out = sh.sync(&reg, &p, &s, MIN).await.unwrap();
        assert_eq!(out, Outcome::Pushed { assigned: 4, pushed: vec![1, 2], failed: vec![] });
        assert_eq!(p.calls(), vec!["PUT 1 3", "POST 2 3"]);
        assert_eq!(reg.unconfirmed_count(), 0);
        assert_eq!(p.list_of(0).len(), 3, "shard 0 was not touched");

        // nothing new: idle, no calls at all
        assert_eq!(sh.sync(&reg, &p, &s, 2 * MIN).await.unwrap(), Outcome::Idle);
        assert!(p.calls().is_empty());

        // assignments are stable: every address is on exactly the shard it was first given
        for x in &a[..9] {
            let n = shard_of(&s, x).unwrap();
            assert!(p.list_of(n).contains(x));
        }
        // an unwatched address keeps its slot; a new one goes to the lowest shard with room (3)
        let before0 = shard_of(&s, &a[0]);
        reg.remove(&a[0]);
        reg.add_many(a[9..11].iter().map(String::as_str));
        let out = sh.sync(&reg, &p, &s, 3 * MIN).await.unwrap();
        assert_eq!(out, Outcome::Pushed { assigned: 2, pushed: vec![3], failed: vec![] });
        assert_eq!(p.calls(), vec!["POST 3 2"]);
        assert_eq!(shard_of(&s, &a[0]), before0);
        assert!(p.list_of(before0.unwrap()).contains(&a[0]), "removed addresses are not pruned");

        // every shard full (4 × 3 = 12 slots, 11 used): one fits, the rest overflow to backfill only
        let more = addrs(14);
        reg.add_many(more[11..].iter().map(String::as_str));
        let out = sh.sync(&reg, &p, &s, 4 * MIN).await.unwrap();
        assert_eq!(out, Outcome::Pushed { assigned: 1, pushed: vec![3], failed: vec![] });
        assert_eq!(sh.state().overflow, 2);
        assert_eq!(reg.unconfirmed_count(), 2);
    }

    #[tokio::test]
    async fn a_restart_rebuilds_from_dragonfly_and_the_provider_list() {
        let (p, s) = (FakeHelius::default(), FakeStore::default());
        let a = addrs(7);
        {
            let (reg, sh) = (Registry::default(), sharder(3, 5));
            reg.add_many(a[..5].iter().map(String::as_str));
            sh.sync(&reg, &p, &s, 0).await.unwrap();
            p.calls();
        }
        let placed: Vec<Option<usize>> = a[..5].iter().map(|x| shard_of(&s, x)).collect();

        // new process: the same registry comes back from SQL in another order, plus two new ones
        let (reg, sh) = (Registry::default(), sharder(3, 5));
        reg.add_many(a.iter().rev().map(String::as_str));
        // within the window persisted by the previous process: nothing is sent
        let out = sh.sync(&reg, &p, &s, 1_000).await.unwrap();
        assert_eq!(out, Outcome::Waiting { unassigned: 2, dirty: vec![], wait_ms: MIN - 1_000 });
        assert_eq!(p.calls(), vec!["GET"]);
        assert!(sh.resolved());
        // what the provider already holds is confirmed; only the two new ones are not
        assert_eq!(reg.unconfirmed_count(), 2);
        let out = sh.sync(&reg, &p, &s, MIN).await.unwrap();
        // shard 1 had room for one, shard 2 takes the other
        assert_eq!(out, Outcome::Pushed { assigned: 2, pushed: vec![1, 2], failed: vec![] });
        assert_eq!(p.calls(), vec!["PUT 1 3", "POST 2 1"]);
        let again: Vec<Option<usize>> = a[..5].iter().map(|x| shard_of(&s, x)).collect();
        assert_eq!(placed, again, "stable across a restart");
    }

    #[tokio::test]
    async fn the_single_legacy_webhook_becomes_shard_0() {
        let (reg, p, s, sh) = (Registry::default(), FakeHelius::default(), FakeStore::default(), sharder(3, 5));
        let a = addrs(4);
        // pre-sharding: one webhook with the whole registry, still TRANSFER-only (stale); no shard sets
        p.hooks.lock().unwrap().insert("old".into(), Remote { id: "old".into(), shard: 0, addresses: a[..2].to_vec(), current: false });
        reg.add_many(a.iter().map(String::as_str));
        let out = sh.sync(&reg, &p, &s, 0).await.unwrap();
        // adopted into shard 0 (persisted), stale settings → PUT it with one more; the 4th rolls over
        assert_eq!(out, Outcome::Pushed { assigned: 2, pushed: vec![0, 1], failed: vec![] });
        assert_eq!(p.calls(), vec!["GET", "PUT 0 3", "POST 1 1"]);
        assert_eq!(shard_of(&s, &a[0]), Some(0));
        assert_eq!(shard_of(&s, &a[1]), Some(0));
        assert_eq!(sh.state().shards[&0].id.as_deref(), Some("old"));
    }

    #[tokio::test]
    async fn a_deleted_or_missing_shard_is_recreated() {
        let (reg, p, s, sh) = (Registry::default(), FakeHelius::default(), FakeStore::default(), sharder(2, 5));
        let a = addrs(5);
        reg.add_many(a[..4].iter().map(String::as_str));
        sh.sync(&reg, &p, &s, 0).await.unwrap();
        p.calls();

        // shard 1 deleted by hand; the next batch touches it → 404 → re-list → create
        p.delete_shard(1);
        reg.add(&a[4]); // goes to shard 2, so shard 1 is not even touched ...
        sh.sync(&reg, &p, &s, MIN).await.unwrap();
        assert_eq!(p.calls(), vec!["POST 2 1"]);
        // ... until the periodic verification sees it missing: unconfirmed, then recreated
        let t = VERIFY_EVERY_MS;
        let out = sh.sync(&reg, &p, &s, t).await.unwrap();
        assert_eq!(out, Outcome::Pushed { assigned: 0, pushed: vec![1], failed: vec![] });
        assert_eq!(p.calls(), vec!["GET", "POST 1 2"]);
        assert_eq!(reg.unconfirmed_count(), 0);

        // a PUT answered 404: re-list, create, confirm — within the same batch
        p.delete_shard(2);
        let b = addrs(6);
        reg.add(&b[5]);
        let out = sh.sync(&reg, &p, &s, t + MIN).await.unwrap();
        assert_eq!(out, Outcome::Pushed { assigned: 1, pushed: vec![2], failed: vec![] });
        assert_eq!(p.calls(), vec!["PUT 2 2", "GET", "POST 2 2"]);
        assert_eq!(reg.unconfirmed_count(), 0);
        assert_eq!(p.list_of(2).len(), 2);
    }

    #[tokio::test]
    async fn status_counts_edits_and_credits() {
        let (reg, p, s, sh) = (Registry::default(), FakeHelius::default(), FakeStore::default(), sharder(2, 5));
        reg.add_many(addrs(3).iter().map(String::as_str));
        sh.sync(&reg, &p, &s, 0).await.unwrap();
        let v = sh.status(&reg);
        assert_eq!(v["edits_this_process"], 2);
        assert_eq!(v["edit_credits_this_process"], 200);
        assert_eq!(v["shards"][0]["addresses"], 2);
        assert_eq!(v["shards"][1]["confirmed"], 1);
        assert_eq!(v["shards"][1]["room"], 1);
        assert_eq!(v["next_batch_after"], MIN);
    }
}
