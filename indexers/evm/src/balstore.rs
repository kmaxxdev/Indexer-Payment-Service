//! Where balances mode keeps its baselines between restarts (the indexer's own Dragonfly), so a
//! restart neither re-alerts nor re-searches every address.
//!
//! Compact by construction: one key with the block of the last round (`evm:<chain>:bal:block`) and
//! one hash (`evm:<chain>:bal`) holding only the addresses whose baseline is not "zero at the round
//! block": a balance above zero (`<hex balance>`), or a baseline still at an older block because
//! its deposits were not delivered yet (`<hex balance>@<block>`). Every other watched address read
//! zero at the round block. Most deposit addresses are empty after their sweep, so at 200 000
//! addresses the hash is the ones holding dust or an unswept deposit. A round writes only what it
//! changed, in one MULTI/EXEC together with the round block, so the key and the hash never
//! disagree after a crash.

use futures::future::BoxFuture;
use redis::aio::ConnectionManager;

use crate::evm::{self, Addr20, U256};

/// One stored baseline: the balance, and its block when it is not the round block.
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct Stored {
    pub addr: Addr20,
    pub bal: U256,
    pub at: Option<u64>,
}

/// What a round changes: the new round block, the baselines to write and the addresses to drop
/// (zero at the round block, or no longer watched).
#[derive(Clone, Debug, Default, PartialEq, Eq)]
pub struct Delta {
    pub round: u64,
    pub upsert: Vec<Stored>,
    pub delete: Vec<Addr20>,
}

/// The persisted state: the round block and the stored baselines.
#[derive(Clone, Debug, Default, PartialEq, Eq)]
pub struct Snapshot {
    pub round: u64,
    pub entries: Vec<Stored>,
}

pub trait BalanceStore: Send + Sync {
    /// None before the first round ever saved.
    fn load(&self) -> BoxFuture<'_, anyhow::Result<Option<Snapshot>>>;
    fn save<'a>(&'a self, d: &'a Delta) -> BoxFuture<'a, anyhow::Result<()>>;
}

/// The hash field: 40 lower-case hex digits.
pub fn field(a: &Addr20) -> String {
    hex::encode(a)
}

/// The hash value: the balance in hex without leading zeros (`0` for zero), `@<block>` when the
/// baseline lags the round.
pub fn value(bal: &U256, at: Option<u64>) -> String {
    let h = hex::encode(bal);
    let h = h.trim_start_matches('0');
    let h = if h.is_empty() { "0" } else { h };
    match at {
        Some(b) => format!("{h}@{b}"),
        None => h.to_string(),
    }
}

/// Parse one hash entry back.
pub fn parse(field: &str, value: &str) -> anyhow::Result<Stored> {
    let addr = evm::parse_addr(field).ok_or_else(|| anyhow::anyhow!("balance store: bad address field `{field}`"))?;
    let (b, at) = match value.split_once('@') {
        Some((b, at)) => (b, Some(at.parse::<u64>().map_err(|_| anyhow::anyhow!("balance store: bad block in `{value}`"))?)),
        None => (value, None),
    };
    let bal = evm::parse_u256_quantity(&format!("0x{b}")).ok_or_else(|| anyhow::anyhow!("balance store: bad balance in `{value}`"))?;
    Ok(Stored { addr, bal, at })
}

/// The indexer's Dragonfly.
pub struct RedisBalanceStore {
    redis: ConnectionManager,
    block_key: String,
    hash_key: String,
}

impl RedisBalanceStore {
    pub fn new(redis: ConnectionManager, (block_key, hash_key): (String, String)) -> Self {
        Self { redis, block_key, hash_key }
    }
}

/// Fields per HSET / HDEL command inside the transaction.
const CMD_CHUNK: usize = 5_000;

impl BalanceStore for RedisBalanceStore {
    fn load(&self) -> BoxFuture<'_, anyhow::Result<Option<Snapshot>>> {
        Box::pin(async move {
            let mut con = self.redis.clone();
            let round: Option<u64> = redis::cmd("GET").arg(&self.block_key).query_async(&mut con).await?;
            let Some(round) = round else { return Ok(None) };
            let mut entries = Vec::new();
            let mut cursor: u64 = 0;
            loop {
                let (next, kv): (u64, Vec<(String, String)>) =
                    redis::cmd("HSCAN").arg(&self.hash_key).arg(cursor).arg("COUNT").arg(10_000).query_async(&mut con).await?;
                for (f, v) in kv {
                    entries.push(parse(&f, &v)?);
                }
                if next == 0 {
                    break;
                }
                cursor = next;
            }
            // HSCAN may return a field twice; the last value is as good as the first
            entries.sort_by_key(|e| e.addr);
            entries.dedup_by_key(|e| e.addr);
            Ok(Some(Snapshot { round, entries }))
        })
    }

    fn save<'a>(&'a self, d: &'a Delta) -> BoxFuture<'a, anyhow::Result<()>> {
        Box::pin(async move {
            let mut con = self.redis.clone();
            let mut pipe = redis::pipe();
            pipe.atomic();
            for chunk in d.upsert.chunks(CMD_CHUNK) {
                let mut cmd = redis::cmd("HSET");
                cmd.arg(&self.hash_key);
                for e in chunk {
                    cmd.arg(field(&e.addr)).arg(value(&e.bal, e.at));
                }
                pipe.add_command(cmd).ignore();
            }
            for chunk in d.delete.chunks(CMD_CHUNK) {
                let mut cmd = redis::cmd("HDEL");
                cmd.arg(&self.hash_key);
                for a in chunk {
                    cmd.arg(field(a));
                }
                pipe.add_command(cmd).ignore();
            }
            pipe.cmd("SET").arg(&self.block_key).arg(d.round).ignore();
            let _: () = pipe.query_async(&mut con).await?;
            Ok(())
        })
    }
}

/// In memory (tests, and an App built without Dragonfly).
#[derive(Default)]
pub struct MemBalanceStore {
    pub state: std::sync::Mutex<Option<(u64, std::collections::BTreeMap<Addr20, String>)>>,
    /// Saves to fail (tests).
    pub fail_next: std::sync::atomic::AtomicU64,
}

impl BalanceStore for MemBalanceStore {
    fn load(&self) -> BoxFuture<'_, anyhow::Result<Option<Snapshot>>> {
        Box::pin(async move {
            let g = self.state.lock().unwrap_or_else(|p| p.into_inner());
            let Some((round, m)) = g.as_ref() else { return Ok(None) };
            let entries = m.iter().map(|(a, v)| parse(&field(a), v)).collect::<anyhow::Result<Vec<_>>>()?;
            Ok(Some(Snapshot { round: *round, entries }))
        })
    }

    fn save<'a>(&'a self, d: &'a Delta) -> BoxFuture<'a, anyhow::Result<()>> {
        Box::pin(async move {
            use std::sync::atomic::Ordering;
            if self.fail_next.load(Ordering::Relaxed) > 0 {
                self.fail_next.fetch_sub(1, Ordering::Relaxed);
                anyhow::bail!("dragonfly down (fake)");
            }
            let mut g = self.state.lock().unwrap_or_else(|p| p.into_inner());
            let (round, m) = g.get_or_insert_with(Default::default);
            for e in &d.upsert {
                m.insert(e.addr, value(&e.bal, e.at));
            }
            for a in &d.delete {
                m.remove(a);
            }
            *round = d.round;
            Ok(())
        })
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    fn u(n: u128) -> U256 {
        let mut w = [0u8; 32];
        w[16..].copy_from_slice(&n.to_be_bytes());
        w
    }

    #[test]
    fn entries_round_trip_compactly() {
        let a = [0xab; 20];
        assert_eq!(field(&a), "ab".repeat(20));
        assert_eq!(value(&u(0), None), "0");
        assert_eq!(value(&u(255), None), "ff");
        assert_eq!(value(&u(1_000_000_000_000_000_000), Some(41_000_000)), "de0b6b3a7640000@41000000");
        for (bal, at) in [(u(0), None), (u(1), Some(7)), (u(u128::MAX), None), ([0xff; 32], Some(u64::MAX))] {
            assert_eq!(parse(&field(&a), &value(&bal, at)).unwrap(), Stored { addr: a, bal, at });
        }
        assert!(parse("zz", "1").is_err());
        assert!(parse(&field(&a), "1@x").is_err());
        assert!(parse(&field(&a), "g").is_err());
    }

    #[tokio::test]
    async fn the_memory_store_applies_a_delta() {
        let s = MemBalanceStore::default();
        assert_eq!(s.load().await.unwrap(), None);
        let d = Delta { round: 10, upsert: vec![Stored { addr: [1; 20], bal: u(5), at: None }, Stored { addr: [2; 20], bal: u(0), at: Some(8) }], delete: vec![] };
        s.save(&d).await.unwrap();
        let d = Delta { round: 11, upsert: vec![], delete: vec![[2; 20]] };
        s.save(&d).await.unwrap();
        assert_eq!(s.load().await.unwrap(), Some(Snapshot { round: 11, entries: vec![Stored { addr: [1; 20], bal: u(5), at: None }] }));
    }
}
