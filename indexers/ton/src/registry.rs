//! The watched set, sized for a million addresses, shared by every tenant, and the pure scheduling
//! rules around it.
//!
//! * [`Registry`]: every watched deposit address packed into 33 bytes (workchain + 32-byte hash) in
//!   one ordered map, with a 9-byte slot: the bitmask of the tenants that own it (bit k ↔ tenant k,
//!   the tenant's position in the config list; see [`MAX_TENANTS`]) and a "subscribed at tonapi"
//!   flag (~42 bytes of payload an address, no padding). One map serves every project: tonapi
//!   subscriptions, walks and the sweep are per address and shared, and a detected deposit is
//!   emitted to the stream of every owner in the mask. The order gives the sweep and the
//!   not-yet-subscribed scan a stable round-robin position without sorting a snapshot every pass.
//! * [`Services`]: each tenant's service wallets (treasury / hotwallet / gaswallet), counted for
//!   the payments reconciler; they may be shared across tenants.
//! * [`Gate`]: new addresses are pushed to tonapi at most once every
//!   `TONAPI_SUBSCRIBE_MIN_INTERVAL_MS`, all pending ones in one flush.
//! * [`select_hot`]: the addresses every backfill pass looks at — issued / active in the recent
//!   window, then those tonapi is not yet confirmed to watch.
//! * [`needs_walk`]: the bulk `last_transaction_lt` pre-check that decides whether an account's
//!   events have to be read at all.

use std::collections::{BTreeMap, HashMap, HashSet};
use std::ops::Bound;
use std::sync::RwLock;

/// Workchain byte + 32-byte account hash.
pub type Addr = [u8; 33];

/// Owners are packed into a `u64` bitmask (one bit per tenant), so at most 64 tenants share one
/// indexer — the same cap as tron-indexer.
pub const MAX_TENANTS: usize = 64;

/// Raw `wc:<64 hex>` (as `tonapi::normalize` returns it) → packed.
pub fn pack(raw: &str) -> Option<Addr> {
    let (wc, hex) = raw.split_once(':')?;
    let wc: i8 = wc.parse().ok()?;
    let mut out = [0u8; 33];
    out[0] = wc as u8;
    hex::decode_to_slice(hex, &mut out[1..]).ok()?;
    Some(out)
}

/// Packed → raw lowercase `wc:<64 hex>`.
pub fn unpack(a: &Addr) -> String {
    format!("{}:{}", a[0] as i8, hex::encode(&a[1..]))
}

/// The tenant indices set in `mask`, lowest first.
pub fn bits(mask: u64) -> impl Iterator<Item = usize> {
    (0..MAX_TENANTS).filter(move |k| mask & (1u64 << k) != 0)
}

const SUBSCRIBED: u8 = 1;

/// Owner bitmask (little-endian u64) + flags byte, unaligned so an entry carries no padding.
#[derive(Clone, Copy)]
struct Slot([u8; 9]);

impl Slot {
    fn new(owners: u64) -> Self {
        let mut s = [0u8; 9];
        s[..8].copy_from_slice(&owners.to_le_bytes());
        Slot(s)
    }
    fn owners(&self) -> u64 {
        u64::from_le_bytes(self.0[..8].try_into().unwrap())
    }
    fn set_owners(&mut self, m: u64) {
        self.0[..8].copy_from_slice(&m.to_le_bytes());
    }
    fn subscribed(&self) -> bool {
        self.0[8] & SUBSCRIBED != 0
    }
    fn set_subscribed(&mut self, on: bool) {
        if on {
            self.0[8] |= SUBSCRIBED;
        } else {
            self.0[8] &= !SUBSCRIBED;
        }
    }
}

struct Inner {
    /// Every entry has at least one owner bit (an entry whose last owner leaves is dropped).
    map: BTreeMap<Addr, Slot>,
    /// Entries without the SUBSCRIBED flag.
    pending: usize,
    /// Deposit addresses per tenant (the bits set for tenant k).
    counts: [usize; MAX_TENANTS],
    /// Addresses loaded for a tenant while another tenant already owned them.
    collisions: u64,
}

impl Default for Inner {
    fn default() -> Self {
        Self { map: BTreeMap::new(), pending: 0, counts: [0; MAX_TENANTS], collisions: 0 }
    }
}

/// The watched deposit addresses of every tenant, with their owner bitmask and a per-address "tonapi
/// confirmed the subscription" flag.
#[derive(Default)]
pub struct Registry(RwLock<Inner>);

/// What a tenant's SQL load did with one address.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Default)]
pub struct Loaded {
    /// The address was not watched by any tenant before (it is pending a subscription now).
    pub new_address: bool,
    /// This tenant's bit was newly set.
    pub newly_owned: bool,
    /// Another tenant already owned it (both now own it — a misconfiguration surfaced, not refused).
    pub collision: bool,
}

/// Outcome of a `/watch` claim of one deposit address for a tenant.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum Claim {
    /// Newly recorded for this tenant; `new_address` = no tenant watched it before.
    Added { new_address: bool },
    /// This tenant already owns it.
    Duplicate,
    /// A deposit address already owned by a DIFFERENT tenant (the lowest such index).
    RejectedCrossTenant(usize),
}

/// `after` exclusive, wrapping around once; every entry is visited at most once.
fn ring<'a>(map: &'a BTreeMap<Addr, Slot>, after: Option<&Addr>) -> Box<dyn Iterator<Item = (&'a Addr, &'a Slot)> + 'a> {
    match after {
        None => Box::new(map.iter()),
        Some(a) => Box::new(map.range((Bound::Excluded(*a), Bound::Unbounded)).chain(map.range(..=*a))),
    }
}

impl Inner {
    /// Set `idx`'s bit on `a`, creating the entry if needed. Returns (new address, newly owned, previous owners).
    fn set_bit(&mut self, a: Addr, idx: usize) -> (bool, bool, u64) {
        let bit = 1u64 << idx;
        match self.map.get_mut(&a) {
            Some(slot) => {
                let prev = slot.owners();
                if prev & bit != 0 {
                    return (false, false, prev);
                }
                slot.set_owners(prev | bit);
                self.counts[idx] += 1;
                (false, true, prev)
            }
            None => {
                self.map.insert(a, Slot::new(bit));
                self.pending += 1;
                self.counts[idx] += 1;
                (true, true, 0)
            }
        }
    }
}

impl Registry {
    /// A tenant's SQL load (boot + reload): set its owner bit. The source (the tenant's own SQL) is
    /// trusted — an address another tenant already owns is shared and counted as a collision (the
    /// deposit is then emitted to both), with a bounded warning, like tron-indexer.
    pub fn load(&self, a: Addr, idx: usize) -> Loaded {
        assert!(idx < MAX_TENANTS);
        let mut g = self.0.write().unwrap();
        let (new_address, newly_owned, prev) = g.set_bit(a, idx);
        let collision = newly_owned && prev != 0;
        if collision {
            g.collisions += 1;
            if g.collisions <= 20 {
                tracing::warn!(
                    address = %unpack(&a),
                    existing_owner_bits = format!("{prev:b}"),
                    new_owner_bit = format!("{:b}", 1u64 << idx),
                    "watched address claimed by more than one tenant — deposits will emit to ALL owners (check TENANT_*_SQL overlap)"
                );
            }
        }
        Loaded { new_address, newly_owned, collision }
    }

    /// A `/watch` claim of a deposit address for tenant `idx`. A deposit address belongs to one
    /// tenant: a claim of one another tenant owns is refused.
    pub fn claim(&self, a: Addr, idx: usize) -> Claim {
        assert!(idx < MAX_TENANTS);
        let mut g = self.0.write().unwrap();
        let bit = 1u64 << idx;
        if let Some(slot) = g.map.get(&a) {
            let others = slot.owners() & !bit;
            if others != 0 {
                return Claim::RejectedCrossTenant(others.trailing_zeros() as usize);
            }
        }
        match g.set_bit(a, idx) {
            (new_address, true, _) => Claim::Added { new_address },
            _ => Claim::Duplicate,
        }
    }

    /// Drop tenant `idx`'s ownership of `a`; the entry goes once no tenant owns it. Returns whether
    /// this tenant owned it.
    pub fn remove(&self, a: &Addr, idx: usize) -> bool {
        let bit = 1u64 << idx;
        let mut g = self.0.write().unwrap();
        let Some(slot) = g.map.get_mut(a) else { return false };
        let prev = slot.owners();
        if prev & bit == 0 {
            return false;
        }
        slot.set_owners(prev & !bit);
        let (left, subscribed) = (slot.owners(), slot.subscribed());
        g.counts[idx] -= 1;
        if left == 0 {
            g.map.remove(a);
            if !subscribed {
                g.pending -= 1;
            }
        }
        true
    }

    /// The owner bitmask of `a` (0 = not watched).
    pub fn owners(&self, a: &Addr) -> u64 {
        self.0.read().unwrap().map.get(a).map_or(0, Slot::owners)
    }

    /// For raw strings (detection asks with what the event names).
    pub fn owners_raw(&self, raw: &str) -> u64 {
        pack(raw).map_or(0, |a| self.owners(&a))
    }

    pub fn contains(&self, a: &Addr) -> bool {
        self.0.read().unwrap().map.contains_key(a)
    }

    pub fn contains_raw(&self, raw: &str) -> bool {
        pack(raw).is_some_and(|a| self.contains(&a))
    }

    /// Distinct watched addresses (the union across tenants).
    pub fn len(&self) -> usize {
        self.0.read().unwrap().map.len()
    }

    /// Deposit addresses tenant `idx` owns.
    pub fn count(&self, idx: usize) -> usize {
        self.0.read().unwrap().counts.get(idx).copied().unwrap_or(0)
    }

    /// Addresses a tenant's SQL loaded while another tenant owned them.
    pub fn collisions(&self) -> u64 {
        self.0.read().unwrap().collisions
    }

    /// Watched addresses tonapi is not (yet) confirmed to watch.
    pub fn pending_len(&self) -> usize {
        self.0.read().unwrap().pending
    }

    pub fn is_subscribed(&self, a: &Addr) -> bool {
        self.0.read().unwrap().map.get(a).is_some_and(Slot::subscribed)
    }

    /// Flag `addrs` as subscribed; returns how many watched ones changed.
    pub fn mark_subscribed(&self, addrs: &[Addr]) -> usize {
        let mut g = self.0.write().unwrap();
        let mut n = 0;
        for a in addrs {
            if let Some(s) = g.map.get_mut(a) {
                if !s.subscribed() {
                    s.set_subscribed(true);
                    n += 1;
                }
            }
        }
        g.pending -= n;
        n
    }

    /// Forget every subscription (the webhook was replaced): everything is pending again.
    pub fn clear_subscribed(&self) {
        let mut g = self.0.write().unwrap();
        for s in g.map.values_mut() {
            s.set_subscribed(false);
        }
        g.pending = g.map.len();
    }

    /// Every pending address, in map order (one subscription flush).
    pub fn pending(&self) -> Vec<Addr> {
        let g = self.0.read().unwrap();
        if g.pending == 0 {
            return Vec::new();
        }
        let mut out = Vec::with_capacity(g.pending);
        out.extend(g.map.iter().filter(|(_, s)| !s.subscribed()).map(|(a, _)| *a));
        out
    }

    /// Up to `n` pending addresses after `after`, wrapping, skipping `skip`.
    pub fn pending_after(&self, after: Option<&Addr>, n: usize, skip: &HashSet<Addr>) -> Vec<Addr> {
        let g = self.0.read().unwrap();
        if n == 0 || g.pending == 0 {
            return Vec::new();
        }
        ring(&g.map, after).filter(|(a, s)| !s.subscribed() && !skip.contains(*a)).map(|(a, _)| *a).take(n).collect()
    }

    /// The sweep: up to `n` addresses after `after`, wrapping, skipping `skip`. `wrapped` = the
    /// slice passed the end of the set (a full round of the sweep completed).
    pub fn sweep_after(&self, after: Option<&Addr>, n: usize, skip: &HashSet<Addr>) -> Sweep {
        let g = self.0.read().unwrap();
        let mut out = Sweep::default();
        if n == 0 || g.map.is_empty() {
            return out;
        }
        let last = *g.map.keys().next_back().unwrap();
        for (a, _) in ring(&g.map, after) {
            if out.addrs.len() >= n {
                break;
            }
            if !skip.contains(a) {
                out.addrs.push(*a);
            }
            if *a == last {
                out.wrap_index = Some(out.addrs.len());
            }
        }
        out
    }
}

/// A service-wallet group (payments pushes them with the deposits). Deposits live in [`Registry`].
#[derive(Clone, Copy, PartialEq, Eq, Hash, Debug)]
pub enum Group {
    Treasury,
    Hotwallet,
    Gaswallet,
}

impl Group {
    pub const ALL: [Group; 3] = [Group::Treasury, Group::Hotwallet, Group::Gaswallet];
}

/// Each tenant's service wallets, per group. They may be shared across tenants (one gas wallet
/// funding several projects). They are recorded and counted (`/watch/count`, so the payments
/// reconciler sees no drift) but not watched for deposits: a TON service wallet's own traffic
/// (sweeps in, withdrawals and top-ups out) would only spend tonapi requests, and payments ignores
/// a deposit to an address without a `deposit_address` row anyway.
#[derive(Default)]
pub struct Services(RwLock<HashMap<(usize, Group), HashSet<Addr>>>);

impl Services {
    /// `true` = newly recorded for this tenant + group.
    pub fn add(&self, a: Addr, idx: usize, group: Group) -> bool {
        self.0.write().unwrap().entry((idx, group)).or_default().insert(a)
    }

    /// Drop `a` from every group of tenant `idx`; `true` if it was in one.
    pub fn remove(&self, a: &Addr, idx: usize) -> bool {
        let mut g = self.0.write().unwrap();
        let mut any = false;
        for group in Group::ALL {
            if let Some(s) = g.get_mut(&(idx, group)) {
                any |= s.remove(a);
            }
        }
        any
    }

    pub fn count(&self, idx: usize, group: Group) -> usize {
        self.0.read().unwrap().get(&(idx, group)).map_or(0, HashSet::len)
    }
}

#[derive(Debug, Default, PartialEq)]
pub struct Sweep {
    pub addrs: Vec<Addr>,
    /// The end of the set lies after the first `wrap_index` entries of `addrs` (a round is
    /// complete once those are processed).
    pub wrap_index: Option<usize>,
}

/// Subscription pushes at most once per `min_interval_ms` (wall clock, persisted so a restart
/// keeps the spacing).
#[derive(Debug, Clone, Copy)]
pub struct Gate {
    pub min_interval_ms: i64,
    pub last_push_ms: Option<i64>,
}

impl Gate {
    /// A flush is due when something is pending and the last push is old enough (or the clock
    /// went backwards).
    pub fn due(&self, now_ms: i64, pending: usize) -> bool {
        pending > 0 && self.last_push_ms.is_none_or(|t| now_ms < t || now_ms - t >= self.min_interval_ms)
    }

    /// When the next flush may run (`None` = now).
    pub fn next_at(&self) -> Option<i64> {
        self.last_push_ms.map(|t| t + self.min_interval_ms)
    }
}

/// The hot list of one backfill pass: first the addresses touched inside the recent window
/// (`recent` = (raw, last touch ms), newest first; older or unwatched entries are dropped), then
/// not-yet-subscribed ones, deduplicated, at most `max`.
pub fn select_hot(recent: &[(String, i64)], now_ms: i64, window_ms: i64, unsubscribed: &[Addr], max: usize, watched: impl Fn(&Addr) -> bool) -> Vec<Addr> {
    let floor = now_ms - window_ms;
    let mut seen = HashSet::new();
    let mut out = Vec::new();
    let recent = recent.iter().filter(|(_, ms)| *ms >= floor).filter_map(|(raw, _)| pack(raw));
    for a in recent.chain(unsubscribed.iter().copied()) {
        if out.len() >= max {
            break;
        }
        if watched(&a) && seen.insert(a) {
            out.push(a);
        }
    }
    out
}

/// What the bulk raw-account pre-check saw for one deposit address: its own
/// `last_transaction_lt` and that of its canonical USDT jetton wallet (`None` = the jetton wallet
/// is not resolved yet, so it was not asked). `0` = no transaction ever (`nonexist`).
///
/// The jetton wallet is part of the stamp because a USDT transfer sent with
/// `forward_ton_amount = 0` leaves no transaction at the owner at all — only the jetton wallet
/// changes (it is deployed by the very first one). The deposit itself is still read from the
/// **owner's** events (tonapi lists the transfer there with the same action index as always), so
/// the emitted `(txid, log_index)` stays the one payments already dedupes on.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub struct Stamp {
    pub owner: u64,
    pub jw: Option<u64>,
}

/// A walk that completed after the pre-check saw `stamp` (`<net>:bf:seen:<addr>`). `first_ms` =
/// when that stamp was first walked; `verified` = a later complete walk, at least [`SETTLE_MS`]
/// after `first_ms`, saw the same stamp — only then is the stamp trusted to mean "nothing new"
/// (tonapi's event index may lag the raw account state a little, so one walk right after the
/// transaction could miss an event that is not indexed yet).
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub struct Seen {
    pub stamp: Stamp,
    pub first_ms: i64,
    pub verified: bool,
}

/// How long after a stamp is first walked a second complete walk may confirm it (see [`Seen`]).
pub const SETTLE_MS: i64 = 120_000;

impl Seen {
    /// `<owner_lt>:<jw_lt or ->:<first_ms>:<0|1>`.
    pub fn encode(&self) -> String {
        let jw = self.stamp.jw.map_or_else(|| "-".to_string(), |v| v.to_string());
        format!("{}:{jw}:{}:{}", self.stamp.owner, self.first_ms, u8::from(self.verified))
    }

    /// `None` on anything unexpected (the account is then walked and the record rewritten).
    pub fn decode(s: &str) -> Option<Seen> {
        let mut it = s.split(':');
        let owner = it.next()?.parse().ok()?;
        let jw = match it.next()? {
            "-" => None,
            v => Some(v.parse().ok()?),
        };
        let first_ms = it.next()?.parse().ok()?;
        let verified = match it.next()? {
            "0" => false,
            "1" => true,
            _ => return None,
        };
        if it.next().is_some() {
            return None;
        }
        Some(Seen { stamp: Stamp { owner, jw }, first_ms, verified })
    }

    /// The record to store after a complete walk that followed a pre-check which saw `stamp` at
    /// `now_ms`: the same stamp walked again at least [`SETTLE_MS`] after it was first walked is
    /// verified; a new stamp starts over.
    pub fn after_walk(prev: Option<&Seen>, stamp: Stamp, now_ms: i64) -> Seen {
        match prev {
            Some(p) if p.stamp == stamp => Seen { stamp, first_ms: p.first_ms, verified: p.verified || now_ms - p.first_ms >= SETTLE_MS },
            _ => Seen { stamp, first_ms: now_ms, verified: false },
        }
    }
}

/// Whether an account's events must be read, from the bulk raw-account answer.
/// `now`: what the pre-check saw (`None` = the owner, or its resolved jetton wallet, is missing
/// from the answer, or the pre-check failed); `cursor`: every event with lt ≤ it is processed;
/// `unfinished`: a walk stopped half-way; `seen`: the stamp of the last complete backfill walk.
/// Only "nothing happened since" is skipped — when in doubt, walk.
///
/// The owner's `last_transaction_lt` is never compared with the cursor directly: the cursor holds
/// event lts (the lt of a trace's first transaction, e.g. the sender's), which are below the
/// owner's own transaction in that trace, so such a comparison would walk every used account on
/// every pass. The cursor only short-cuts the legacy case (no jetton wallet activity, nothing
/// above the cursor).
pub fn needs_walk(now: Option<Stamp>, cursor: Option<u64>, unfinished: bool, seen: Option<&Seen>) -> bool {
    if unfinished {
        return true;
    }
    let Some(now) = now else { return true };
    if seen.is_some_and(|s| s.verified && s.stamp == now) {
        return false;
    }
    let jw_quiet = now.jw.is_none_or(|lt| lt == 0);
    if now.owner == 0 && jw_quiet {
        return false; // never used (or the jetton wallet not resolved yet: owner-only, as before)
    }
    !(jw_quiet && cursor.is_some_and(|c| now.owner <= c))
}

#[cfg(test)]
mod tests {
    use super::*;

    fn raw(i: u8) -> String {
        format!("0:{}", hex::encode([i; 32]))
    }

    fn a(i: u8) -> Addr {
        pack(&raw(i)).unwrap()
    }

    fn reg(ids: impl IntoIterator<Item = u8>) -> Registry {
        let r = Registry::default();
        for i in ids {
            r.load(a(i), 0);
        }
        r
    }

    #[test]
    fn packs_and_unpacks_raw_addresses() {
        let m = "-1:3333333333333333333333333333333333333333333333333333333333333333";
        assert_eq!(unpack(&pack(m).unwrap()), m);
        assert_eq!(unpack(&a(0xab)), raw(0xab));
        assert!(pack("0:abc").is_none());
        assert!(pack("300:1111111111111111111111111111111111111111111111111111111111111111").is_none());
        assert!(pack("nonsense").is_none());
    }

    #[test]
    fn subscription_flags_and_pending_count() {
        let r = reg(1..=5);
        assert_eq!((r.len(), r.pending_len()), (5, 5));
        assert!(!r.load(a(3), 0).new_address);
        assert_eq!(r.mark_subscribed(&[a(1), a(2), a(9)]), 2);
        assert_eq!(r.mark_subscribed(&[a(1)]), 0);
        assert_eq!(r.pending_len(), 3);
        assert_eq!(r.pending(), vec![a(3), a(4), a(5)]);
        assert!(r.is_subscribed(&a(1)) && !r.is_subscribed(&a(3)));
        // removing a pending one and a subscribed one keeps the count right
        assert!(r.remove(&a(3), 0) && r.remove(&a(1), 0));
        assert!(!r.remove(&a(1), 0));
        assert_eq!((r.len(), r.pending_len()), (3, 2));
        r.clear_subscribed();
        assert_eq!(r.pending_len(), 3);
        assert!(r.contains_raw(&raw(2)) && !r.contains_raw(&raw(3)) && !r.contains_raw("junk"));
    }

    #[test]
    fn restart_restores_flags_from_the_persisted_set() {
        // what `ton:provider:subscribed` holds after a crash between two batches
        let persisted: HashSet<String> = [raw(1), raw(2), raw(3), raw(99)].into();
        // the cold load after the restart (99 was unwatched meanwhile, 7 is new)
        let r = reg([1, 2, 3, 4, 7]);
        let fresh: Vec<Addr> = (1..=7).filter(|i| ![5, 6].contains(i)).map(a).collect();
        let flags: Vec<Addr> = fresh.iter().filter(|x| persisted.contains(&unpack(x))).copied().collect();
        assert_eq!(r.mark_subscribed(&flags), 3);
        // only what was never confirmed is pushed again
        assert_eq!(r.pending(), vec![a(4), a(7)]);
    }

    #[test]
    fn the_gate_spaces_pushes_and_waits_for_something_to_push() {
        let mut g = Gate { min_interval_ms: 300_000, last_push_ms: None };
        assert!(!g.due(1_000, 0));
        assert!(g.due(1_000, 1)); // never pushed: at once
        g.last_push_ms = Some(1_000);
        assert!(!g.due(1_000 + 299_999, 50_000));
        assert!(g.due(1_000 + 300_000, 1));
        assert_eq!(g.next_at(), Some(301_000));
        assert!(g.due(500, 1), "a clock that went backwards must not stall the pushes");
    }

    #[test]
    fn sweep_goes_round_robin_and_reports_the_wrap() {
        let r = reg(1..=5);
        let none = HashSet::new();
        let s = r.sweep_after(None, 2, &none);
        assert_eq!((s.addrs, s.wrap_index), (vec![a(1), a(2)], None));
        let s = r.sweep_after(Some(&a(4)), 3, &none);
        assert_eq!((s.addrs, s.wrap_index), (vec![a(5), a(1), a(2)], Some(1)));
        // a position that is no longer watched still works
        r.remove(&a(3), 0);
        assert_eq!(r.sweep_after(Some(&a(3)), 1, &none).addrs, vec![a(4)]);
        // hot addresses are skipped, the whole set at most once
        let hot: HashSet<Addr> = [a(4)].into();
        let s = r.sweep_after(Some(&a(2)), 99, &hot);
        assert_eq!(s.addrs, vec![a(5), a(1), a(2)]);
        assert_eq!(s.wrap_index, Some(1));
        assert!(Registry::default().sweep_after(None, 3, &none).addrs.is_empty());
        // the not-yet-subscribed scan rotates the same way
        r.mark_subscribed(&[a(1)]);
        assert_eq!(r.pending_after(Some(&a(4)), 2, &none), vec![a(5), a(2)]);
        assert_eq!(r.pending_after(None, 9, &[a(2)].into()), vec![a(4), a(5)]);
    }

    #[test]
    fn hot_list_is_the_recent_window_then_the_unsubscribed() {
        let now = 10 * 3_600_000;
        let window = 24 * 3_600_000;
        let recent = vec![
            (raw(1), now - 1_000),
            (raw(2), now - window + 1),
            (raw(3), now - window - 1), // older than the window
            (raw(8), now - 5),          // not watched any more
            ("garbage".to_string(), now),
        ];
        let watched = |x: &Addr| *x != a(8);
        let hot = select_hot(&recent, now, window, &[a(2), a(4), a(5)], 10, watched);
        assert_eq!(hot, vec![a(1), a(2), a(4), a(5)]);
        // the cap keeps the recent ones first
        assert_eq!(select_hot(&recent, now, window, &[a(4), a(5)], 3, watched), vec![a(1), a(2), a(4)]);
        // a 1-hour window drops the day-old one
        assert_eq!(select_hot(&recent, now, 3_600_000, &[], 10, watched), vec![a(1)]);
    }

    fn st(owner: u64, jw: Option<u64>) -> Option<Stamp> {
        Some(Stamp { owner, jw })
    }

    #[test]
    fn precheck_skips_only_accounts_with_nothing_new() {
        assert!(!needs_walk(st(0, None), None, false, None), "never used, jetton wallet not resolved: owner-only as before");
        assert!(!needs_walk(st(0, Some(0)), None, false, None), "never used, jetton wallet never deployed: nothing to read");
        assert!(needs_walk(st(5, Some(0)), None, false, None), "used, never walked");
        assert!(needs_walk(st(9, None), Some(5), false, None), "owner lt above the cursor");
        assert!(!needs_walk(st(5, None), Some(5), false, None));
        assert!(!needs_walk(st(4, Some(0)), Some(5), false, None));
        assert!(needs_walk(st(5, None), Some(5), true, None), "a walk stopped half-way resumes");
        assert!(needs_walk(None, Some(5), false, None), "missing from the answer: walk");
    }

    #[test]
    fn a_usdt_transfer_without_forward_ton_to_a_never_used_address_is_walked() {
        // H2: forward_ton_amount = 0 leaves the owner without any transaction (lt 0); only the
        // jetton wallet is deployed. The old owner-only check skipped it forever.
        assert!(needs_walk(st(0, Some(42)), None, false, None));
        // the same on a used address whose own lt is at/below the cursor
        assert!(needs_walk(st(5, Some(42)), Some(5), false, None));
        // once walked twice SETTLE_MS apart with the same stamp, it is quiet again
        let first = Seen::after_walk(None, Stamp { owner: 0, jw: Some(42) }, 1_000);
        assert!(needs_walk(st(0, Some(42)), Some(7), false, Some(&first)), "first walk not trusted yet");
        let second = Seen::after_walk(Some(&first), Stamp { owner: 0, jw: Some(42) }, 1_000 + SETTLE_MS);
        assert!(!needs_walk(st(0, Some(42)), Some(7), false, Some(&second)));
        // another USDT deposit moves the jetton wallet: walked again
        assert!(needs_walk(st(0, Some(43)), Some(7), false, Some(&second)));
    }

    #[test]
    fn a_used_account_is_not_walked_every_pass() {
        // Item 16: the cursor (trace lt 100) is always below the owner's own lt (105) for an
        // incoming transfer; the stored stamp, not the cursor, decides.
        let s = Stamp { owner: 105, jw: Some(0) };
        assert!(needs_walk(Some(s), Some(100), false, None), "no record yet");
        let first = Seen::after_walk(None, s, 10_000);
        assert!(!first.verified);
        assert!(needs_walk(Some(s), Some(100), false, Some(&first)), "walked once: confirm after the settle time");
        let early = Seen::after_walk(Some(&first), s, 10_000 + SETTLE_MS - 1);
        assert!(!early.verified, "a second walk too soon does not verify");
        let later = Seen::after_walk(Some(&early), s, 10_000 + SETTLE_MS);
        assert!(later.verified && later.first_ms == 10_000);
        assert!(!needs_walk(Some(s), Some(100), false, Some(&later)), "verified: skipped");
        assert!(needs_walk(Some(Stamp { owner: 110, jw: Some(0) }), Some(100), false, Some(&later)), "a new transaction: walked");
        assert!(needs_walk(Some(s), Some(100), true, Some(&later)), "unfinished walk still resumes");
        assert!(needs_walk(None, Some(100), false, Some(&later)), "pre-check failed: walk");
        // a newly resolved jetton wallet changes the stamp: one more confirming round
        assert!(needs_walk(Some(Stamp { owner: 105, jw: None }), Some(100), false, Some(&later)));
        // a new stamp starts over
        let reset = Seen::after_walk(Some(&later), Stamp { owner: 110, jw: Some(0) }, 999_999);
        assert_eq!((reset.first_ms, reset.verified), (999_999, false));
    }

    #[test]
    fn seen_records_round_trip() {
        for s in [
            Seen { stamp: Stamp { owner: 0, jw: None }, first_ms: 0, verified: false },
            Seen { stamp: Stamp { owner: 51_234_567_000_001, jw: Some(49_000_000_000_003) }, first_ms: 1_800_000_000_000, verified: true },
        ] {
            assert_eq!(Seen::decode(&s.encode()), Some(s));
        }
        for bad in ["", "1", "1:2:3", "1:2:3:2", "x:-:3:0", "1:-:3:0:9"] {
            assert_eq!(Seen::decode(bad), None, "{bad}");
        }
    }

    #[test]
    fn the_owner_mask_is_per_tenant_and_sql_overlap_is_a_collision() {
        let r = Registry::default();
        assert_eq!(r.load(a(1), 0), Loaded { new_address: true, newly_owned: true, collision: false });
        r.load(a(2), 0);
        // tenant 1's SQL lists a(2) too: shared (emitted to both), counted, not refused
        assert_eq!(r.load(a(2), 1), Loaded { new_address: false, newly_owned: true, collision: true });
        r.load(a(3), 1);
        assert_eq!(r.load(a(3), 1), Loaded::default(), "a reload of the same row changes nothing");
        assert_eq!((r.owners(&a(1)), r.owners(&a(2)), r.owners(&a(3)), r.owners(&a(9))), (0b01, 0b11, 0b10, 0));
        assert_eq!(r.owners_raw(&raw(2)), 0b11);
        assert_eq!((r.len(), r.count(0), r.count(1), r.count(2)), (3, 2, 2, 0));
        assert_eq!(r.collisions(), 1);
        // one subscription per address, whatever the number of owners
        assert_eq!(r.pending_len(), 3);
        assert_eq!(bits(0b1010_0001).collect::<Vec<_>>(), vec![0, 5, 7]);
        assert_eq!(bits(1u64 << 63).collect::<Vec<_>>(), vec![63]);
    }

    #[test]
    fn a_deposit_address_is_claimed_by_one_tenant_only() {
        let r = Registry::default();
        assert_eq!(r.claim(a(5), 0), Claim::Added { new_address: true });
        assert_eq!(r.claim(a(5), 0), Claim::Duplicate);
        assert_eq!(r.claim(a(5), 1), Claim::RejectedCrossTenant(0));
        assert_eq!(r.owners(&a(5)), 0b01, "the refused tenant's bit is not set");
        assert_eq!((r.count(0), r.count(1)), (1, 0));
        // an address the SQL shared by mistake stays refused for a new claim by a third tenant
        r.load(a(6), 1);
        r.load(a(6), 2);
        assert_eq!(r.claim(a(6), 3), Claim::RejectedCrossTenant(1));
        // a claim of an address already watched for nobody else re-uses the entry
        r.mark_subscribed(&[a(5)]);
        assert!(r.remove(&a(5), 0));
        assert_eq!(r.claim(a(5), 1), Claim::Added { new_address: true });
    }

    #[test]
    fn removing_the_last_owner_drops_the_entry_and_keeps_the_counts() {
        let r = Registry::default();
        r.load(a(1), 0);
        r.load(a(1), 1);
        r.mark_subscribed(&[a(1)]);
        assert!(r.remove(&a(1), 0));
        assert!(!r.remove(&a(1), 0));
        assert_eq!((r.owners(&a(1)), r.count(0), r.count(1), r.len()), (0b10, 0, 1, 1));
        assert!(r.is_subscribed(&a(1)), "still watched by tenant 1: the flag stays");
        assert!(r.remove(&a(1), 1));
        assert_eq!((r.len(), r.pending_len(), r.count(1)), (0, 0, 0));
        // a pending entry dropped keeps the pending count right
        r.load(a(2), 3);
        assert_eq!(r.pending_len(), 1);
        assert!(r.remove(&a(2), 3));
        assert_eq!(r.pending_len(), 0);
    }

    #[test]
    fn service_wallets_are_per_tenant_and_shareable() {
        let s = Services::default();
        assert!(s.add(a(7), 0, Group::Gaswallet));
        assert!(!s.add(a(7), 0, Group::Gaswallet));
        assert!(s.add(a(7), 1, Group::Gaswallet), "one gas wallet may fund several projects");
        assert!(s.add(a(8), 1, Group::Treasury));
        assert_eq!((s.count(0, Group::Gaswallet), s.count(1, Group::Gaswallet), s.count(1, Group::Treasury)), (1, 1, 1));
        assert!(s.remove(&a(7), 0));
        assert!(!s.remove(&a(7), 0));
        assert_eq!((s.count(0, Group::Gaswallet), s.count(1, Group::Gaswallet)), (0, 1));
    }
}
