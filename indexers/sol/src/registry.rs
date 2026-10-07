//! The watched set of every tenant, kept compact for a million addresses, plus each address's
//! Helius shard.
//!
//! One ordered map `pubkey (32 bytes) → Slot` for ALL tenants: an entry is either watched (owned by
//! at least one tenant) or only assigned to a webhook shard (unwatched since, still on the provider
//! list — harmless), or both. The ordered map doubles as the sweep order, so a backfill pass never
//! clones or sorts the set. Measured (`registry_memory_at_1m`, ignored test, random keys): ~82 MB
//! RSS for 1,000,000 entries with the tenant owner mask (~66 MB with the single-tenant slot before
//! it), against ~101 MB for the former `HashSet<String>` — which was also cloned whole on every
//! provider sync (60 s) and cloned + sorted on every backfill pass.
//!
//! Ownership is a bitmask per address, bit `k` ↔ `tenants[k]` (the tenant's position in the
//! config list), exactly as in `services/tron-indexer` (`matcher.rs`); at most `MAX_TENANTS` (64).
//! A detected deposit is emitted to the stream of every owner. Deposit addresses belong to ONE
//! tenant: `/watch` refuses a deposits claim on an address another tenant owns; an overlap coming
//! from two tenants' SQL is trusted but counted and warned (`collisions`). The service groups
//! (treasury / hotwallet / gaswallet) may be shared across tenants; they are few, so their
//! membership lives in a side map and the slot only carries a flag.
//!
//! Base58 is bijective for 32-byte keys (a leading `1` is a leading zero byte, and the length is
//! checked), so `Pubkey::to_string` gives back exactly the string that was issued.

use std::collections::{BTreeMap, HashMap, HashSet};
use std::ops::Bound::{Excluded, Unbounded};
use std::str::FromStr;
use std::sync::RwLock;

use solana_pubkey::Pubkey;

pub fn parse(a: &str) -> Option<Pubkey> {
    Pubkey::from_str(a).ok()
}

/// The tenant indices set in `mask`, lowest first.
pub fn bits(mask: u64) -> impl Iterator<Item = usize> {
    (0..64usize).filter(move |k| mask & (1u64 << k) != 0)
}

/// The address kind within a tenant (same names as the tron-indexer `/watch` groups).
#[derive(Clone, Copy, PartialEq, Eq, Hash, Debug)]
pub enum Group {
    Deposits,
    Treasury,
    Hotwallet,
    Gaswallet,
}

impl Group {
    pub const ALL: [Group; 4] = [Group::Deposits, Group::Treasury, Group::Hotwallet, Group::Gaswallet];

    pub fn as_str(self) -> &'static str {
        match self {
            Self::Deposits => "deposits",
            Self::Treasury => "treasury",
            Self::Hotwallet => "hotwallet",
            Self::Gaswallet => "gaswallet",
        }
    }
}

/// Outcome of adding one address to a (tenant, group).
#[derive(Clone, Copy, Debug, PartialEq)]
pub enum Watch {
    /// Newly recorded for this tenant + group.
    Added,
    /// Already there.
    Duplicate,
    /// A deposits address another tenant (this index) already owns.
    RejectedCrossTenant(usize),
    /// Not a base58 pubkey.
    Invalid,
}

#[derive(Clone, Copy, Debug, Default, PartialEq)]
pub struct Slot {
    /// Tenants that own it as a deposit address (normally one bit; more only when two tenants' SQL
    /// overlap, a counted collision).
    pub deposits: u64,
    /// The webhook shard it was assigned to; stable once set (persisted in Dragonfly).
    pub shard: Option<u16>,
    /// The provider holds it in that shard's webhook (last PUT / create succeeded, or the list said so).
    pub confirmed: bool,
    /// Some tenant watches it as a service wallet (owners in `Book::services`).
    pub service: bool,
}

impl Slot {
    pub fn watched(&self) -> bool {
        self.deposits != 0 || self.service
    }
}

#[derive(Default)]
struct Book {
    map: BTreeMap<Pubkey, Slot>,
    watched: usize,
    /// Watched and in no shard yet (kept current, so a sync with nothing new costs no scan).
    unassigned: usize,
    /// Addresses assigned per shard (watched or not: every one of them is on the provider list).
    counts: Vec<usize>,
    /// Deposit addresses per tenant index.
    deposits: Vec<usize>,
    /// Service wallets: address → union mask of the tenants watching it in any service group.
    services: HashMap<Pubkey, u64>,
    /// (tenant, service group) → its addresses (per-group counts and removal).
    groups: HashMap<(usize, Group), HashSet<Pubkey>>,
    /// Addresses that ended up owned by more than one tenant through a deposits claim.
    collisions: u64,
}

impl Book {
    fn count_mut(&mut self, n: usize) -> &mut usize {
        if self.counts.len() <= n {
            self.counts.resize(n + 1, 0);
        }
        &mut self.counts[n]
    }

    fn deposits_mut(&mut self, idx: usize) -> &mut usize {
        if self.deposits.len() <= idx {
            self.deposits.resize(idx + 1, 0);
        }
        &mut self.deposits[idx]
    }

    fn owners_of(&self, k: &Pubkey, s: &Slot) -> u64 {
        s.deposits | if s.service { self.services.get(k).copied().unwrap_or(0) } else { 0 }
    }

    /// Keep `watched` / `unassigned` current across a change of `k`'s slot from `before`.
    fn account(&mut self, before: Slot, after: Slot) {
        match (before.watched(), after.watched()) {
            (false, true) => {
                self.watched += 1;
                self.unassigned += after.shard.is_none() as usize;
            }
            (true, false) => {
                self.watched -= 1;
                self.unassigned -= before.shard.is_none() as usize;
            }
            _ => {}
        }
    }

    /// Log a bounded sample of cross-tenant overlaps (a misconfiguration is the only realistic cause).
    fn note_collision(&mut self, k: &Pubkey, prev: u64, bit: u64) {
        self.collisions += 1;
        if self.collisions <= 20 {
            tracing::warn!(
                address = %k,
                existing_owner_bits = format!("{prev:b}"),
                new_owner_bit = format!("{bit:b}"),
                "watched address claimed by more than one tenant — its deposits go to EVERY owner (check the TENANT_*_SQL overlap)"
            );
        }
    }

    /// Set `idx`'s deposits bit on `k`. Returns whether it was newly set. `trusted` (the tenant's
    /// own SQL) lets an overlap in with a collision warning; otherwise a deposits address owned by
    /// another tenant is refused.
    fn set_deposit(&mut self, k: Pubkey, idx: usize, trusted: bool) -> Result<bool, usize> {
        let bit = 1u64 << idx;
        let before = self.map.get(&k).copied().unwrap_or_default();
        if before.deposits & bit != 0 {
            return Ok(false);
        }
        let others = self.owners_of(&k, &before) & !bit;
        if others != 0 {
            if !trusted && before.deposits & !bit != 0 {
                return Err(bits(before.deposits & !bit).next().unwrap_or(0));
            }
            self.note_collision(&k, others, bit);
        }
        let s = self.map.entry(k).or_default();
        s.deposits |= bit;
        let after = *s;
        self.account(before, after);
        *self.deposits_mut(idx) += 1;
        Ok(true)
    }
}

/// Per-shard figures for /status.
#[derive(Clone, Copy, Debug, Default, PartialEq)]
pub struct ShardCount {
    pub assigned: usize,
    pub confirmed: usize,
    /// Assigned here but no longer watched (kept on the provider list, see docs/payments.md).
    pub unwatched: usize,
}

#[derive(Default)]
pub struct Registry(RwLock<Book>);

impl Registry {
    /// Load DEPOSIT addresses of tenant `idx` from its own SQL (cold-load and reload) under one
    /// lock. Returns the ones this tenant did not own before, as given. Trusts the source: an
    /// address another tenant already owns is shared with a collision warning, not refused.
    pub fn load_deposits<'a>(&self, addrs: impl IntoIterator<Item = &'a str>, idx: usize) -> Vec<String> {
        let parsed: Vec<(Pubkey, &str)> = addrs.into_iter().filter_map(|a| parse(a).map(|k| (k, a))).collect();
        let mut b = self.0.write().unwrap();
        let mut fresh = Vec::new();
        for (k, a) in parsed {
            if b.set_deposit(k, idx, true) == Ok(true) {
                fresh.push(a.to_string());
            }
        }
        fresh
    }

    /// Add `a` to tenant `idx`'s `group` (the `/watch` path). A deposits address may belong to one
    /// tenant only; the service groups are shareable.
    pub fn watch(&self, a: &str, idx: usize, group: Group) -> Watch {
        let Some(k) = parse(a) else { return Watch::Invalid };
        let mut b = self.0.write().unwrap();
        if group == Group::Deposits {
            return match b.set_deposit(k, idx, false) {
                Ok(true) => Watch::Added,
                Ok(false) => Watch::Duplicate,
                Err(owner) => Watch::RejectedCrossTenant(owner),
            };
        }
        if !b.groups.entry((idx, group)).or_default().insert(k) {
            return Watch::Duplicate;
        }
        let bit = 1u64 << idx;
        let before = b.map.get(&k).copied().unwrap_or_default();
        // sharing a service wallet is intended; a service claim on another tenant's deposit address is not
        if before.deposits & !bit != 0 {
            let prev = b.owners_of(&k, &before);
            b.note_collision(&k, prev, bit);
        }
        *b.services.entry(k).or_default() |= bit;
        let s = b.map.entry(k).or_default();
        s.service = true;
        let after = *s;
        b.account(before, after);
        Watch::Added
    }

    /// Tenant `idx` stops watching `a` (every group). An address still owned by another tenant, or
    /// already assigned to a shard, keeps its entry: the provider still lists it (removed addresses
    /// are not pruned from the webhooks). Returns whether this tenant watched it.
    pub fn unwatch(&self, a: &str, idx: usize) -> bool {
        let Some(k) = parse(a) else { return false };
        let bit = 1u64 << idx;
        let mut b = self.0.write().unwrap();
        let Some(before) = b.map.get(&k).copied() else { return false };
        let mut had = before.deposits & bit != 0;
        if had {
            b.deposits[idx] -= 1;
        }
        let mut in_service = false;
        for g in &Group::ALL[1..] {
            if let Some(set) = b.groups.get_mut(&(idx, *g)) {
                in_service |= set.remove(&k);
            }
        }
        let mut service = before.service;
        if in_service {
            had = true;
            let still = Group::ALL[1..].iter().any(|g| b.groups.get(&(idx, *g)).is_some_and(|s| s.contains(&k)));
            if !still {
                let left = b.services.get(&k).copied().unwrap_or(0) & !bit;
                if left == 0 {
                    b.services.remove(&k);
                    service = false;
                } else {
                    b.services.insert(k, left);
                }
            }
        }
        if !had {
            return false;
        }
        let after = Slot { deposits: before.deposits & !bit, service, ..before };
        b.account(before, after);
        if !after.watched() && after.shard.is_none() {
            b.map.remove(&k);
        } else {
            b.map.insert(k, after);
        }
        true
    }

    /// The owner bitmask of `a` (0 = watched by no tenant).
    pub fn owners(&self, a: &str) -> u64 {
        let Some(k) = parse(a) else { return 0 };
        let b = self.0.read().unwrap();
        b.map.get(&k).map_or(0, |s| b.owners_of(&k, s))
    }

    pub fn contains(&self, a: &str) -> bool {
        parse(a).is_some_and(|k| self.0.read().unwrap().map.get(&k).is_some_and(Slot::watched))
    }

    /// Distinct watched addresses (union over tenants).
    pub fn len(&self) -> usize {
        self.0.read().unwrap().watched
    }

    /// Addresses tenant `idx` has in `group`.
    pub fn count(&self, idx: usize, group: Group) -> usize {
        let b = self.0.read().unwrap();
        match group {
            Group::Deposits => b.deposits.get(idx).copied().unwrap_or(0),
            g => b.groups.get(&(idx, g)).map_or(0, HashSet::len),
        }
    }

    /// Cross-tenant overlaps seen since start.
    pub fn collisions(&self) -> u64 {
        self.0.read().unwrap().collisions
    }

    /// The next `n` watched addresses after `after` in key order, wrapping around once, that pass
    /// `keep`. The last one returned is the new position.
    fn round_robin(&self, after: Option<&str>, n: usize, keep: impl Fn(&Pubkey, &Slot) -> bool) -> Vec<String> {
        if n == 0 {
            return Vec::new();
        }
        let b = self.0.read().unwrap();
        let start = after.and_then(parse);
        let (tail, head) = match start {
            Some(k) => (b.map.range((Excluded(k), Unbounded)), Some(b.map.range(..=k))),
            None => (b.map.range(..), None),
        };
        tail.chain(head.into_iter().flatten()).filter(|(k, s)| s.watched() && keep(k, s)).take(n).map(|(k, _)| k.to_string()).collect()
    }

    /// The round-robin sweep share of a backfill pass: the next `n` watched addresses after
    /// `after`, skipping `skip` (scanned as recent this pass anyway).
    pub fn sweep(&self, after: Option<&str>, n: usize, skip: &HashSet<String>) -> Vec<String> {
        let skip: HashSet<Pubkey> = skip.iter().filter_map(|a| parse(a)).collect();
        self.round_robin(after, n, |k, _| !skip.contains(k))
    }

    /// Watched addresses the provider does not hold yet (new, or their shard is being (re)pushed):
    /// no webhook covers them, so the backfill walks them as recent. Round-robin from `after`.
    pub fn unconfirmed(&self, after: Option<&str>, n: usize) -> Vec<String> {
        self.round_robin(after, n, |_, s| !s.confirmed)
    }

    pub fn unconfirmed_count(&self) -> usize {
        self.0.read().unwrap().map.values().filter(|s| s.watched() && !s.confirmed).count()
    }

    /// Watched and not assigned to any shard yet (O(1)).
    pub fn unassigned_count(&self) -> usize {
        self.0.read().unwrap().unassigned
    }

    pub fn shard_len(&self, n: usize) -> usize {
        self.0.read().unwrap().counts.get(n).copied().unwrap_or(0)
    }

    /// Where the unassigned watched addresses go: the lowest shard (< `max`) with room under
    /// `size`, rolling over to the next one when it fills. Returns (shard, keys) groups in shard
    /// order, and how many found no room at all. Nothing is changed: see [`Registry::set_shard`].
    pub fn plan(&self, size: usize, max: usize) -> (Vec<(usize, Vec<Pubkey>)>, usize) {
        let b = self.0.read().unwrap();
        let mut counts = b.counts.clone();
        counts.resize(counts.len().max(max), 0);
        let mut out: Vec<(usize, Vec<Pubkey>)> = Vec::new();
        let (mut n, mut left) = (0usize, 0usize);
        for (k, _) in b.map.iter().filter(|(_, s)| s.watched() && s.shard.is_none()) {
            while n < max && counts[n] >= size {
                n += 1;
            }
            if n >= max {
                left += 1;
                continue;
            }
            counts[n] += 1;
            match out.last_mut() {
                Some((m, v)) if *m == n => v.push(*k),
                _ => out.push((n, vec![*k])),
            }
        }
        (out, left)
    }

    /// Record `keys` as members of shard `n` (not yet confirmed). A key already assigned elsewhere
    /// keeps its shard; a key not in the map is added unwatched. Returns how many were assigned now.
    pub fn set_shard(&self, n: usize, keys: &[Pubkey]) -> usize {
        let mut b = self.0.write().unwrap();
        let (mut added, mut was_unassigned) = (0, 0);
        for k in keys {
            let s = b.map.entry(*k).or_default();
            if s.shard.is_none() {
                s.shard = Some(n as u16);
                s.confirmed = false;
                added += 1;
                was_unassigned += s.watched() as usize;
            }
        }
        *b.count_mut(n) += added;
        b.unassigned -= was_unassigned;
        added
    }

    /// Every address of shard `n`: the full `accountAddresses` of its webhook.
    pub fn members(&self, n: usize) -> Vec<String> {
        let n = Some(n as u16);
        self.0.read().unwrap().map.iter().filter(|(_, s)| s.shard == n).map(|(k, _)| k.to_string()).collect()
    }

    /// The provider now holds exactly shard `n`'s members (after a successful PUT or create).
    pub fn confirm_shard(&self, n: usize) {
        self.set_confirmed(n, true);
    }

    /// Shard `n`'s webhook is gone: none of its members is covered until it is recreated.
    pub fn unconfirm_shard(&self, n: usize) {
        self.set_confirmed(n, false);
    }

    fn set_confirmed(&self, n: usize, v: bool) {
        let n = Some(n as u16);
        for s in self.0.write().unwrap().map.values_mut().filter(|s| s.shard == n) {
            s.confirmed = v;
        }
    }

    /// Forget every confirmation (before reconciling with a fresh provider list).
    pub fn reset_confirmed(&self) {
        for s in self.0.write().unwrap().map.values_mut() {
            s.confirmed = false;
        }
    }

    /// The provider lists `listed` on shard `n`'s webhook: confirm those assigned to `n`.
    /// Returns (confirmed, strays = listed but assigned to another shard or unknown).
    pub fn confirm_listed(&self, n: usize, listed: &[String]) -> (usize, usize) {
        let want = Some(n as u16);
        let mut b = self.0.write().unwrap();
        let (mut ok, mut stray) = (0, 0);
        for a in listed {
            match parse(a).and_then(|k| b.map.get_mut(&k)) {
                Some(s) if s.shard == want => {
                    s.confirmed = true;
                    ok += 1;
                }
                _ => stray += 1,
            }
        }
        (ok, stray)
    }

    /// Per-shard figures, indexed by shard (one scan).
    pub fn shard_counts(&self) -> Vec<ShardCount> {
        let b = self.0.read().unwrap();
        let mut out = vec![ShardCount::default(); b.counts.len()];
        for s in b.map.values() {
            if let Some(n) = s.shard {
                let c = &mut out[n as usize];
                c.assigned += 1;
                c.confirmed += s.confirmed as usize;
                c.unwatched += !s.watched() as usize;
            }
        }
        out
    }
}

#[cfg(test)]
pub mod tests {
    use super::*;

    /// Single-tenant shorthands (tenant 0, deposits) for the tests written before tenants.
    impl Registry {
        pub fn add(&self, a: &str) -> bool {
            self.watch(a, 0, Group::Deposits) == Watch::Added
        }
        pub fn add_many<'a>(&self, addrs: impl IntoIterator<Item = &'a str>) -> Vec<String> {
            self.load_deposits(addrs, 0)
        }
        pub fn remove(&self, a: &str) -> bool {
            self.unwatch(a, 0)
        }
    }

    #[test]
    fn owner_mask_is_per_tenant_and_sql_overlap_is_a_collision() {
        let r = Registry::default();
        let a = addrs(4);
        assert_eq!(r.load_deposits([a[0].as_str(), a[1].as_str()], 0), vec![a[0].clone(), a[1].clone()]);
        // tenant 1's SQL overlaps on a[1]: trusted, shared, counted
        assert_eq!(r.load_deposits([a[1].as_str(), a[2].as_str()], 1), vec![a[1].clone(), a[2].clone()]);
        assert_eq!(r.owners(&a[0]), 0b01);
        assert_eq!(r.owners(&a[1]), 0b11);
        assert_eq!(r.owners(&a[2]), 0b10);
        assert_eq!(r.owners(&a[3]), 0);
        assert_eq!(r.collisions(), 1);
        assert_eq!(r.len(), 3, "the union, not the sum");
        assert_eq!((r.count(0, Group::Deposits), r.count(1, Group::Deposits)), (2, 2));
        // a reload returns only what is new for that tenant
        assert_eq!(r.load_deposits([a[1].as_str(), a[3].as_str()], 1), vec![a[3].clone()]);
        assert_eq!(r.unassigned_count(), 4);
    }

    #[test]
    fn a_deposit_address_belongs_to_one_tenant_service_wallets_are_shared() {
        let r = Registry::default();
        let a = addrs(3);
        assert_eq!(r.watch(&a[0], 0, Group::Deposits), Watch::Added);
        assert_eq!(r.watch(&a[0], 0, Group::Deposits), Watch::Duplicate);
        assert_eq!(r.watch(&a[0], 2, Group::Deposits), Watch::RejectedCrossTenant(0));
        assert_eq!(r.owners(&a[0]), 0b001, "the other tenant's bit is not set");
        assert_eq!(r.count(2, Group::Deposits), 0);
        assert_eq!(r.watch("nope", 0, Group::Deposits), Watch::Invalid);
        // one gas wallet funding two projects
        assert_eq!(r.watch(&a[1], 0, Group::Gaswallet), Watch::Added);
        assert_eq!(r.watch(&a[1], 1, Group::Gaswallet), Watch::Added);
        assert_eq!(r.watch(&a[1], 1, Group::Gaswallet), Watch::Duplicate);
        assert_eq!(r.watch(&a[1], 1, Group::Treasury), Watch::Added);
        assert_eq!(r.owners(&a[1]), 0b011);
        assert_eq!((r.count(0, Group::Gaswallet), r.count(1, Group::Gaswallet), r.count(1, Group::Treasury)), (1, 1, 1));
        assert_eq!(r.collisions(), 0, "sharing a service wallet is not a collision");
        assert_eq!(r.len(), 2);
        // tenant 1 leaves the service wallet: tenant 0 still watches it
        assert!(r.unwatch(&a[1], 1));
        assert!(!r.unwatch(&a[1], 1));
        assert_eq!(r.owners(&a[1]), 0b001);
        assert_eq!((r.count(1, Group::Gaswallet), r.count(1, Group::Treasury)), (0, 0));
        assert!(r.unwatch(&a[1], 0));
        assert_eq!(r.owners(&a[1]), 0);
        assert!(!r.contains(&a[1]));
        // the deposit owner releases it, then another tenant may claim it
        assert!(r.unwatch(&a[0], 0));
        assert_eq!(r.watch(&a[0], 2, Group::Deposits), Watch::Added);
        assert_eq!(r.owners(&a[0]), 0b100);
        assert_eq!(r.len(), 1);
        assert_eq!(r.unassigned_count(), 1);
    }

    #[test]
    fn a_shared_address_keeps_its_entry_until_the_last_owner_leaves() {
        let r = Registry::default();
        let a = addrs(1);
        r.load_deposits([a[0].as_str()], 0);
        r.load_deposits([a[0].as_str()], 3);
        r.set_shard(0, &[parse(&a[0]).unwrap()]);
        assert!(r.unwatch(&a[0], 0));
        assert!(r.contains(&a[0]));
        assert_eq!(r.shard_counts()[0].unwatched, 0);
        assert!(r.unwatch(&a[0], 3));
        assert!(!r.contains(&a[0]));
        // assigned to a shard: the entry (and the slot on the provider list) stays
        assert_eq!(r.members(0), vec![a[0].clone()]);
        assert_eq!(r.shard_counts()[0].unwatched, 1);
        assert_eq!((r.len(), r.unassigned_count()), (0, 0));
    }

    #[test]
    fn bits_lists_owner_indices() {
        assert_eq!(bits(0).count(), 0);
        assert_eq!(bits(0b1010).collect::<Vec<_>>(), vec![1, 3]);
        assert_eq!(bits(1 << 63).collect::<Vec<_>>(), vec![63]);
    }

    /// `n` distinct valid addresses, deterministic.
    pub fn addrs(n: usize) -> Vec<String> {
        (0..n)
            .map(|i| {
                let mut b = [7u8; 32];
                b[..8].copy_from_slice(&(i as u64).to_be_bytes());
                Pubkey::new_from_array(b).to_string()
            })
            .collect()
    }

    #[test]
    fn watch_unwatch_and_exact_strings() {
        let r = Registry::default();
        let a = addrs(3);
        assert!(r.add(&a[0]));
        assert!(!r.add(&a[0]));
        assert!(!r.add("not-a-pubkey"));
        assert_eq!(r.add_many(a.iter().map(String::as_str)), vec![a[1].clone(), a[2].clone()]);
        assert_eq!(r.len(), 3);
        assert!(r.contains(&a[1]));
        // the string comes back exactly as issued
        assert_eq!(r.sweep(None, 10, &HashSet::new()).into_iter().collect::<HashSet<_>>(), a.iter().cloned().collect());
        assert!(r.remove(&a[1]));
        assert!(!r.remove(&a[1]));
        assert!(!r.contains(&a[1]));
        assert_eq!(r.len(), 2);
        // an assigned address keeps its entry (and its shard) when unwatched, and on re-watch
        r.set_shard(0, &[parse(&a[2]).unwrap()]);
        assert!(r.remove(&a[2]));
        assert_eq!(r.members(0), vec![a[2].clone()]);
        assert_eq!(r.shard_counts()[0], ShardCount { assigned: 1, confirmed: 0, unwatched: 1 });
        assert!(r.add(&a[2]));
        assert_eq!(r.shard_counts()[0].unwatched, 0);
        // the unassigned counter follows every path
        assert_eq!(r.unassigned_count(), 1); // a[0]
        let fresh = addrs(5);
        r.add_many(fresh[3..].iter().map(String::as_str));
        assert_eq!(r.unassigned_count(), 3);
        r.remove(&fresh[4]);
        assert_eq!(r.unassigned_count(), 2);
        r.set_shard(1, &[parse(&fresh[3]).unwrap(), parse(&fresh[4]).unwrap()]);
        assert_eq!(r.unassigned_count(), 1);
        let (plan, _) = r.plan(10, 2);
        assert_eq!(plan, vec![(0, vec![parse(&a[0]).unwrap()])]);
    }

    #[test]
    fn sweep_covers_every_address_round_robin() {
        let r = Registry::default();
        let mut a = addrs(5);
        r.add_many(a.iter().map(String::as_str));
        a.sort_by_key(|s| parse(s).unwrap()); // key order
        let none = HashSet::new();
        assert_eq!(r.sweep(None, 2, &none), a[0..2]);
        assert_eq!(r.sweep(Some(&a[1]), 2, &none), a[2..4]);
        assert_eq!(r.sweep(Some(&a[3]), 3, &none), vec![a[4].clone(), a[0].clone(), a[1].clone()]);
        // position of an address that was since removed
        r.remove(&a[2]);
        assert_eq!(r.sweep(Some(&a[1]), 1, &none), vec![a[3].clone()]);
        r.add(&a[2]);
        // an unparsable position starts over
        assert_eq!(r.sweep(Some("zz"), 1, &none), vec![a[0].clone()]);
        // recent ones are scanned anyway this pass
        let recent: HashSet<String> = [a[2].clone()].into();
        assert_eq!(r.sweep(Some(&a[1]), 2, &recent), a[3..5]);
        // never more than one full round, never forever
        assert_eq!(r.sweep(None, 99, &none).len(), 5);
        let all: HashSet<String> = a.iter().cloned().collect();
        assert!(r.sweep(None, 3, &all).is_empty());
        assert!(Registry::default().sweep(None, 3, &none).is_empty());
        // following the returned position visits everyone within ceil(n / k) passes
        let mut pos: Option<String> = None;
        let mut visited = HashSet::new();
        for _ in 0..3 {
            let s = r.sweep(pos.as_deref(), 2, &none);
            pos = s.last().cloned();
            visited.extend(s);
        }
        assert_eq!(visited.len(), 5);
    }

    /// Memory of the registry at 1M addresses (Linux RSS delta). Run alone:
    /// `cargo test --release registry_memory_at_1m -- --ignored --nocapture`
    #[test]
    #[ignore]
    fn registry_memory_at_1m() {
        fn rss_kb() -> usize {
            let s = std::fs::read_to_string("/proc/self/status").unwrap();
            s.lines().find(|l| l.starts_with("VmRSS:")).and_then(|l| l.split_whitespace().nth(1)).unwrap().parse().unwrap()
        }
        // random keys, like real pubkeys (sequential ones leave the B-tree nodes half full)
        let mut x: u64 = 0x9E37_79B9_7F4A_7C15;
        let a: Vec<String> = (0..1_000_000)
            .map(|_| {
                let mut b = [0u8; 32];
                for c in b.chunks_mut(8) {
                    x ^= x << 13;
                    x ^= x >> 7;
                    x ^= x << 17;
                    c.copy_from_slice(&x.to_le_bytes());
                }
                Pubkey::new_from_array(b).to_string()
            })
            .collect();
        let before = rss_kb();
        let r = Registry::default();
        for chunk in a.chunks(10_000) {
            r.add_many(chunk.iter().map(String::as_str));
        }
        let after = rss_kb();
        let old: HashSet<String> = a.iter().cloned().collect();
        let after_old = rss_kb();
        println!(
            "registry (BTreeMap<Pubkey, Slot>): {} MB; former HashSet<String>: {} MB",
            (after - before) / 1024,
            (after_old - after) / 1024
        );
        assert_eq!(r.len(), 1_000_000);
        assert_eq!(old.len(), 1_000_000);
        // the per-sync / per-pass scans at 1M
        let t = std::time::Instant::now();
        let (plan, left) = r.plan(95_000, 45);
        let t_plan = t.elapsed();
        assert_eq!((plan.len(), left), (11, 0));
        for (n, keys) in &plan {
            r.set_shard(*n, keys);
        }
        let t = std::time::Instant::now();
        let m = r.members(3);
        let t_members = t.elapsed();
        assert_eq!(m.len(), 95_000);
        let t = std::time::Instant::now();
        let u = r.unconfirmed(None, 500);
        let s = r.sweep(u.last().map(String::as_str), 100, &u.iter().cloned().collect());
        let t_pass = t.elapsed();
        assert_eq!((u.len(), s.len()), (500, 100));
        println!("at 1M: plan {t_plan:?}, members of one shard {t_members:?}, pass selection {t_pass:?}");
    }
}
