//! The watched-address set, held in memory for O(1) matching, tenant-aware.
//!
//! Each address maps to a `u64` bitmask of the tenants that watch it — bit `k` ↔
//! `tenants[k]` (the tenant's index in the config list). One `HashMap<[u8;20], u64>`
//! serves every project: the block scan stays O(1) per block regardless of how many
//! addresses or tenants are watched, and a match yields the owner mask so the follower
//! can emit the deposit to each owning tenant's stream.
//!
//! The authoritative copy of each tenant's addresses lives in that tenant's own Postgres
//! (cold-loaded via its `TENANT_<N>_SQL`); this in-memory map is loaded from there on boot
//! and kept in sync by the reload backstop + the registry `/watch` API. At 64 tenants the
//! mask is full — see `MAX_TENANTS`. (Copied from services/tron-indexer, keyed by the EVM
//! 20-byte address.)

use std::collections::HashMap;
use std::sync::atomic::{AtomicU64, Ordering};
use std::sync::RwLock;

use crate::evm::{self, Addr20};

/// The address kind within a tenant. Deposits are unique per tenant AND across tenants (a deposit
/// address belongs to exactly one project); the service groups (treasury/hotwallet/gaswallet) may be
/// SHARED across tenants (e.g. one gas wallet funding several projects).
#[derive(Clone, Copy, PartialEq, Eq, Hash, Debug)]
pub enum Group {
    Deposits,
    Treasury,
    Hotwallet,
    Gaswallet,
}

impl Group {
    pub fn parse(s: &str) -> Option<Self> {
        match s.trim().to_ascii_lowercase().as_str() {
            "deposits" | "deposit" => Some(Self::Deposits),
            "treasury" => Some(Self::Treasury),
            "hotwallet" => Some(Self::Hotwallet),
            "gaswallet" => Some(Self::Gaswallet),
            _ => None,
        }
    }
    pub fn as_str(self) -> &'static str {
        match self {
            Self::Deposits => "deposits",
            Self::Treasury => "treasury",
            Self::Hotwallet => "hotwallet",
            Self::Gaswallet => "gaswallet",
        }
    }
    pub const ALL: [Group; 4] = [Group::Deposits, Group::Treasury, Group::Hotwallet, Group::Gaswallet];
}

/// Outcome of adding one address to a (tenant, group).
pub enum GroupAdd {
    Added,                      // newly recorded for this tenant+group
    Duplicate,                  // already present
    RejectedCrossTenant(usize), // a deposits address already owned by a DIFFERENT tenant
}

pub struct Matcher {
    /// addr → bitmask of owning tenant indices (bit k ↔ tenants[k]) — the detection hot path.
    set: RwLock<HashMap<Addr20, u64>>,
    /// (tenant idx, group) → its addresses, for per-group counts + deposit uniqueness. Loaded
    /// alongside the detection set; the block-scan detection path never consults it.
    groups: RwLock<HashMap<(usize, Group), std::collections::HashSet<Addr20>>>,
    /// Count of cross-tenant collisions seen (an address ending up owned by >1 tenant).
    /// Realistically only a misconfig (overlapping `TENANT_*_SQL`); surfaced, not fatal.
    collisions: AtomicU64,
}

impl Default for Matcher {
    fn default() -> Self {
        Self::new()
    }
}

impl Matcher {
    pub fn new() -> Self {
        Self {
            set: RwLock::new(HashMap::new()),
            groups: RwLock::new(HashMap::new()),
            collisions: AtomicU64::new(0),
        }
    }

    #[inline]
    fn bit(idx: usize) -> u64 {
        1u64 << idx
    }

    /// Record a cross-tenant collision, logging a bounded sample (misconfig is the only
    /// realistic cause — never spam, even if two tenants ship identical queries).
    fn note_collision(&self, addr: &Addr20, prev: u64, bit: u64) {
        let n = self.collisions.fetch_add(1, Ordering::Relaxed);
        if n < 20 {
            tracing::warn!(
                address = %evm::to_checksum(addr),
                existing_owner_bits = format!("{prev:b}"),
                new_owner_bit = format!("{bit:b}"),
                "watched address claimed by more than one tenant — deposits will emit to ALL owners (check TENANT_*_SQL overlap)"
            );
        }
    }

    /// Load a batch of DEPOSIT addresses for tenant `idx` (cold-load + reload). Sets the detection bit
    /// AND records the deposits group; returns those for which this tenant's bit was NEWLY set (so the
    /// caller can backfill just the fresh history). Trusts the source (the tenant's own SQL) — a
    /// cross-tenant overlap surfaces as a collision warning, not a rejection.
    pub fn load_deposits(&self, addrs: impl Iterator<Item = Addr20>, idx: usize) -> Vec<Addr20> {
        let bit = Self::bit(idx);
        let mut set = self.set.write().unwrap();
        let mut groups = self.groups.write().unwrap();
        let gset = groups.entry((idx, Group::Deposits)).or_default();
        let mut fresh = Vec::new();
        for a in addrs {
            let entry = set.entry(a).or_insert(0);
            let prev = *entry;
            if prev & bit == 0 {
                if prev != 0 {
                    self.note_collision(&a, prev, bit);
                }
                *entry = prev | bit;
                fresh.push(a);
            }
            gset.insert(a);
        }
        fresh
    }

    /// Add a single address to tenant `idx`'s `group` (the /watch registry path). Enforces deposit
    /// cross-tenant uniqueness (a deposits address may belong to only ONE tenant); service groups are
    /// shareable. Sets the detection bit for anything accepted.
    pub fn add_grouped(&self, addr: Addr20, idx: usize, group: Group) -> GroupAdd {
        let mut set = self.set.write().unwrap();
        let mut groups = self.groups.write().unwrap();
        if group == Group::Deposits {
            for ((oidx, g), s) in groups.iter() {
                if *g == Group::Deposits && *oidx != idx && s.contains(&addr) {
                    return GroupAdd::RejectedCrossTenant(*oidx);
                }
            }
        }
        // detection bit (idempotent)
        let bit = Self::bit(idx);
        let entry = set.entry(addr).or_insert(0);
        let prev = *entry;
        if prev != 0 && prev & bit == 0 {
            self.note_collision(&addr, prev, bit);
        }
        *entry = prev | bit;
        // group membership
        let newly = groups.entry((idx, group)).or_default().insert(addr);
        if newly {
            GroupAdd::Added
        } else {
            GroupAdd::Duplicate
        }
    }

    /// Number of addresses tenant `idx` has in `group`.
    pub fn count_group(&self, idx: usize, group: Group) -> usize {
        self.groups.read().unwrap().get(&(idx, group)).map(|s| s.len()).unwrap_or(0)
    }

    /// Remove tenant `idx`'s ownership of `addr` (from the detection set AND every group). Returns
    /// whether this tenant had watched it. The detection entry is dropped once no tenant owns it.
    pub fn remove(&self, addr: &Addr20, idx: usize) -> bool {
        let bit = Self::bit(idx);
        let mut set = self.set.write().unwrap();
        let mut groups = self.groups.write().unwrap();
        for g in Group::ALL {
            if let Some(s) = groups.get_mut(&(idx, g)) {
                s.remove(addr);
            }
        }
        match set.get_mut(addr) {
            Some(mask) => {
                let had = *mask & bit != 0;
                *mask &= !bit;
                if *mask == 0 {
                    set.remove(addr);
                }
                had
            }
            None => false,
        }
    }

    /// The owner bitmask for `addr` (0 = watched by no tenant).
    pub fn owners(&self, addr: &Addr20) -> u64 {
        self.set.read().unwrap().get(addr).copied().unwrap_or(0)
    }

    /// The owner bitmasks of many addresses under one read lock (a block's candidates).
    pub fn owners_of<'a>(&self, addrs: impl Iterator<Item = &'a Addr20>) -> Vec<u64> {
        let set = self.set.read().unwrap();
        addrs.map(|a| set.get(a).copied().unwrap_or(0)).collect()
    }

    /// Every tenant's deposit addresses (the deposits group, not the service wallets), sorted and
    /// without duplicates: what balances mode reads each round. Service wallets are left out: a
    /// native transfer to one reaches payments as "no owner" and is ignored, while their balances
    /// move with every payout, top-up and swap (bisection for nothing).
    pub fn deposit_addresses(&self) -> Vec<Addr20> {
        let groups = self.groups.read().unwrap();
        let mut out: Vec<Addr20> = groups.iter().filter(|((_, g), _)| *g == Group::Deposits).flat_map(|(_, s)| s.iter().copied()).collect();
        out.sort_unstable();
        out.dedup();
        out
    }

    /// Number of distinct watched addresses (union across tenants).
    pub fn len(&self) -> usize {
        self.set.read().unwrap().len()
    }

    pub fn is_empty(&self) -> bool {
        self.len() == 0
    }

    pub fn collisions(&self) -> u64 {
        self.collisions.load(Ordering::Relaxed)
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    fn a(byte: u8) -> Addr20 {
        [byte; 20]
    }

    #[test]
    fn owner_mask_is_per_tenant() {
        let m = Matcher::new();
        m.load_deposits([a(1), a(2)].into_iter(), 0);
        m.load_deposits([a(2), a(3)].into_iter(), 1);
        assert_eq!(m.owners(&a(1)), 0b01); // only tenant 0
        assert_eq!(m.owners(&a(2)), 0b11); // both (collision — cold-load trusts each tenant's SQL)
        assert_eq!(m.owners(&a(3)), 0b10); // only tenant 1
        assert_eq!(m.owners(&a(9)), 0); // unwatched
        assert_eq!(m.len(), 3);
        assert_eq!(m.collisions(), 1); // a(2) was claimed by a second tenant
    }

    #[test]
    fn load_deposits_returns_only_fresh_and_counts_group() {
        let m = Matcher::new();
        m.load_deposits([a(1)].into_iter(), 0);
        let fresh = m.load_deposits([a(1), a(2)].into_iter(), 0);
        assert_eq!(fresh, vec![a(2)]); // a(1) already owned by tenant 0
        assert_eq!(m.count_group(0, Group::Deposits), 2);
    }

    #[test]
    fn add_grouped_enforces_deposit_cross_tenant_uniqueness_but_shares_service() {
        let m = Matcher::new();
        assert!(matches!(m.add_grouped(a(5), 0, Group::Deposits), GroupAdd::Added));
        assert!(matches!(m.add_grouped(a(5), 0, Group::Deposits), GroupAdd::Duplicate));
        // same deposit address for a DIFFERENT tenant is rejected
        assert!(matches!(m.add_grouped(a(5), 1, Group::Deposits), GroupAdd::RejectedCrossTenant(0)));
        assert_eq!(m.owners(&a(5)), 0b01); // tenant 1's bit was NOT set
        assert_eq!(m.count_group(1, Group::Deposits), 0);
        // a gas wallet CAN be shared across tenants
        assert!(matches!(m.add_grouped(a(7), 0, Group::Gaswallet), GroupAdd::Added));
        assert!(matches!(m.add_grouped(a(7), 1, Group::Gaswallet), GroupAdd::Added));
        assert_eq!(m.owners(&a(7)), 0b11);
        assert_eq!(m.count_group(0, Group::Gaswallet), 1);
        assert_eq!(m.count_group(1, Group::Gaswallet), 1);
    }

    #[test]
    fn deposit_addresses_are_the_deposit_groups_of_every_tenant() {
        let m = Matcher::new();
        m.load_deposits([a(3), a(1)].into_iter(), 0);
        m.load_deposits([a(1), a(2)].into_iter(), 1);
        m.add_grouped(a(9), 0, Group::Treasury);
        m.add_grouped(a(4), 0, Group::Deposits);
        assert_eq!(m.deposit_addresses(), vec![a(1), a(2), a(3), a(4)], "sorted, once each, no service wallet");
        m.remove(&a(3), 0);
        assert_eq!(m.deposit_addresses(), vec![a(1), a(2), a(4)]);
    }

    #[test]
    fn remove_clears_bit_group_and_drops_when_empty() {
        let m = Matcher::new();
        m.load_deposits([a(1)].into_iter(), 0);
        m.load_deposits([a(1)].into_iter(), 1);
        assert!(m.remove(&a(1), 0));
        assert_eq!(m.owners(&a(1)), 0b10); // tenant 1 still owns it
        assert_eq!(m.count_group(0, Group::Deposits), 0); // dropped from tenant 0's group
        assert!(!m.remove(&a(1), 0)); // tenant 0 no longer owns it
        assert!(m.remove(&a(1), 1));
        assert_eq!(m.owners(&a(1)), 0);
        assert_eq!(m.len(), 0); // entry dropped
    }
}
