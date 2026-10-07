//! The deposit record the indexer detects and emits to the stream.

use num_bigint::BigUint;

use crate::config::TokenSpec;
use crate::model::RawTransfer;
use crate::tron::{self, Addr20};

/// TRX has 6 decimals (1 TRX = 1_000_000 sun).
const TRX_DECIMALS: i16 = 6;

#[derive(Clone, Debug)]
pub struct Deposit {
    pub network: String,
    pub asset: String,             // "TRX" or token symbol
    pub contract: Option<String>,  // token contract base58 (None for native TRX)
    pub txid: String,
    pub log_index: i32,            // -1 for native TRX; the log array index for TRC-20
    pub block_num: i64,
    pub to_addr: String,           // base58
    pub from_addr: Option<String>, // base58
    pub amount_raw: String,        // base units as a decimal string (sun for TRX; token base units)
    pub decimals: i16,
    pub confirmations: i32,
    pub block_ts_ms: i64,
}

impl Deposit {
    pub fn native(
        network: String,
        t: &RawTransfer,
        block_num: i64,
        confirmations: i32,
        block_ts_ms: i64,
    ) -> Self {
        Deposit {
            network,
            asset: "TRX".into(),
            contract: None,
            txid: t.txid.clone(),
            log_index: -1,
            block_num,
            to_addr: tron::h20_to_base58(&t.to),
            from_addr: Some(tron::h20_to_base58(&t.from)),
            amount_raw: t.amount_sun.to_string(),
            decimals: TRX_DECIMALS,
            confirmations,
            block_ts_ms,
        }
    }

    #[allow(clippy::too_many_arguments)]
    pub fn trc20(
        network: String,
        token: &TokenSpec,
        txid: String,
        log_index: i32,
        from: Option<Addr20>,
        to: Addr20,
        value: BigUint,
        block_num: i64,
        confirmations: i32,
        block_ts_ms: i64,
    ) -> Self {
        Deposit {
            network,
            asset: token.symbol.clone(),
            contract: Some(token.contract_base58.clone()),
            txid,
            log_index,
            block_num,
            to_addr: tron::h20_to_base58(&to),
            from_addr: from.map(|f| tron::h20_to_base58(&f)),
            amount_raw: value.to_str_radix(10),
            decimals: token.decimals,
            confirmations,
            block_ts_ms,
        }
    }
}

/// Parse a uint256 from a TRC-20 log `data` hex (big-endian, first 32-byte word).
pub fn parse_u256_hex(data: &str) -> BigUint {
    let s = data.strip_prefix("0x").unwrap_or(data);
    // Slice on bytes, not the &str, so a malformed multibyte body can't panic on a
    // non-char boundary. A Transfer value is the first 32-byte (64-hex-char) word.
    let bytes = s.as_bytes();
    let word = &bytes[..bytes.len().min(64)];
    BigUint::parse_bytes(word, 16).unwrap_or_default()
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn parses_uint256() {
        let data = format!("{:0>64}", "f4240"); // 1_000_000
        assert_eq!(parse_u256_hex(&data).to_str_radix(10), "1000000");
        assert_eq!(parse_u256_hex("0x00").to_str_radix(10), "0");
    }
}
