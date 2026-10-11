//! Clean, decoded domain types shared across the indexer (the provider hides the
//! messy TRON JSON behind these).

use crate::tron::Addr20;

#[derive(Clone, Debug)]
pub struct BlockHead {
    pub number: u64,
    pub timestamp_ms: i64,
}

/// A native TRX transfer (`TransferContract`) extracted from a block body.
#[derive(Clone, Debug)]
pub struct RawTransfer {
    pub txid: String,
    pub from: Addr20,
    pub to: Addr20,
    pub amount_sun: i64,
    pub success: bool,
}

/// A block's native TRX transfers + metadata.
#[derive(Clone, Debug)]
pub struct Block {
    pub number: u64,
    pub timestamp_ms: i64,
    /// How many transactions the block holds (all kinds); its receipts must number the same.
    pub tx_count: usize,
    pub transfers: Vec<RawTransfer>,
}

/// One smart-contract event log (used to decode TRC-20 Transfers).
#[derive(Clone, Debug)]
pub struct TxLog {
    pub contract: Addr20,
    pub topics: Vec<String>, // hex, no 0x
    pub data: String,        // hex, no 0x
}

/// A transaction receipt with its logs (from gettransactioninfobyblocknum).
#[derive(Clone, Debug)]
pub struct TxInfo {
    pub txid: String,
    pub block_number: u64,
    pub block_ts_ms: i64,
    pub success: bool,
    pub logs: Vec<TxLog>,
}
