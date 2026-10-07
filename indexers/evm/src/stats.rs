//! Counters for the once-a-minute summary line and `/status`: what the follower read and matched,
//! and how many RPC calls each method cost (QuickNode bills per call, so the calls ARE the bill).

use std::sync::atomic::{AtomicU64, Ordering};

/// The RPC methods the indexer uses (anything else lands in `Other`).
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum Method {
    ChainId,
    GetBlockByNumber,
    GetLogs,
    GetReceipt,
    /// `eth_call`: the balance reads of balances mode.
    Call,
    /// `eth_getBalance`: the bisection of balances mode.
    GetBalance,
    Other,
}

impl Method {
    pub const ALL: [Method; 7] = [
        Method::ChainId,
        Method::GetBlockByNumber,
        Method::GetLogs,
        Method::GetReceipt,
        Method::Call,
        Method::GetBalance,
        Method::Other,
    ];

    pub fn of(name: &str) -> Self {
        match name {
            "eth_chainId" => Self::ChainId,
            "eth_getBlockByNumber" => Self::GetBlockByNumber,
            "eth_getLogs" => Self::GetLogs,
            "eth_getTransactionReceipt" => Self::GetReceipt,
            "eth_call" => Self::Call,
            "eth_getBalance" => Self::GetBalance,
            _ => Self::Other,
        }
    }
    pub fn key(self) -> &'static str {
        match self {
            Self::ChainId => "eth_chainId",
            Self::GetBlockByNumber => "eth_getBlockByNumber",
            Self::GetLogs => "eth_getLogs",
            Self::GetReceipt => "eth_getTransactionReceipt",
            Self::Call => "eth_call",
            Self::GetBalance => "eth_getBalance",
            Self::Other => "other",
        }
    }
    /// QuickNode's credit weight per call at the time of writing (20, eth_getLogs 80). Only an
    /// estimate for the summary line; the provider's dashboard is the bill.
    pub fn credits(self) -> u64 {
        match self {
            Self::GetLogs => 80,
            _ => 20,
        }
    }
    fn idx(self) -> usize {
        self as usize
    }
}

#[derive(Default)]
pub struct Stats {
    /// Blocks the follower completed, token Transfer logs it read, watched-recipient matches,
    /// deposits emitted (follower and back-fill), native matches refused by a reverted receipt.
    pub blocks: AtomicU64,
    pub logs: AtomicU64,
    pub matches: AtomicU64,
    pub emitted: AtomicU64,
    pub reverted: AtomicU64,
    /// Balances mode: rounds completed, and alerts raised (an increase no top-level transaction
    /// explains, or one that could not be located) — the alerts also count in `bal_alerts_total`.
    pub rounds: AtomicU64,
    pub bal_alerts: AtomicU64,
    pub bal_alerts_total: AtomicU64,
    calls: [AtomicU64; 7],
    calls_total: [AtomicU64; 7],
}

/// One summary period, taken (and reset) by `Stats::take`.
#[derive(Clone, Copy, Debug, Default, PartialEq, Eq)]
pub struct Snapshot {
    pub blocks: u64,
    pub logs: u64,
    pub matches: u64,
    pub emitted: u64,
    pub reverted: u64,
    pub rounds: u64,
    pub bal_alerts: u64,
    pub calls: [u64; 7],
}

impl Snapshot {
    pub fn calls_of(&self, m: Method) -> u64 {
        self.calls[m.idx()]
    }
    pub fn credits(&self) -> u64 {
        Method::ALL.iter().map(|m| self.calls[m.idx()] * m.credits()).sum()
    }
}

impl Stats {
    /// One HTTP request (each attempt is billed, so retries and failovers count too).
    pub fn count_call(&self, m: Method) {
        self.calls[m.idx()].fetch_add(1, Ordering::Relaxed);
        self.calls_total[m.idx()].fetch_add(1, Ordering::Relaxed);
    }

    /// The counters since the last take, reset to zero.
    pub fn take(&self) -> Snapshot {
        let t = |a: &AtomicU64| a.swap(0, Ordering::Relaxed);
        Snapshot {
            blocks: t(&self.blocks),
            logs: t(&self.logs),
            matches: t(&self.matches),
            emitted: t(&self.emitted),
            reverted: t(&self.reverted),
            rounds: t(&self.rounds),
            bal_alerts: t(&self.bal_alerts),
            calls: std::array::from_fn(|i| t(&self.calls[i])),
        }
    }

    /// One balances-mode alert (counted for the minute and since boot).
    pub fn alert(&self) {
        self.bal_alerts.fetch_add(1, Ordering::Relaxed);
        self.bal_alerts_total.fetch_add(1, Ordering::Relaxed);
    }

    /// Calls per method since boot (for `/status`).
    pub fn calls_total(&self) -> Vec<(&'static str, u64)> {
        Method::ALL.iter().map(|m| (m.key(), self.calls_total[m.idx()].load(Ordering::Relaxed))).collect()
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn take_resets_and_credits_weigh_get_logs() {
        let s = Stats::default();
        s.count_call(Method::of("eth_getBlockByNumber"));
        s.count_call(Method::of("eth_getBlockByNumber"));
        s.count_call(Method::of("eth_getLogs"));
        s.count_call(Method::of("eth_foo"));
        s.count_call(Method::of("eth_call"));
        s.count_call(Method::of("eth_getBalance"));
        s.blocks.fetch_add(2, Ordering::Relaxed);
        let snap = s.take();
        assert_eq!(snap.calls_of(Method::GetBlockByNumber), 2);
        assert_eq!(snap.calls_of(Method::Other), 1);
        assert_eq!((snap.calls_of(Method::Call), snap.calls_of(Method::GetBalance)), (1, 1));
        assert_eq!(snap.credits(), 20 * 2 + 80 + 20 + 20 + 20);
        assert_eq!(snap.blocks, 2);
        assert_eq!(s.take(), Snapshot::default());
        assert_eq!(s.calls_total()[1], ("eth_getBlockByNumber", 2));
    }
}
