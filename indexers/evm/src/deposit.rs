//! The deposit record the indexer detects and emits to the stream.

use crate::config::{Config, NATIVE_DECIMALS};
use crate::evm;
use crate::window::Hit;

#[derive(Clone, Debug, PartialEq)]
pub struct Deposit {
    pub network: String,
    /// "ETH" / "BNB" or the token symbol.
    pub asset: String,
    /// The token contract, EIP-55 (None for the native coin).
    pub contract: Option<String>,
    /// `0x` + 64 lower-case hex.
    pub txid: String,
    /// -1 for a native transfer; the log's index in its block for a token Transfer.
    pub log_index: i64,
    pub block_num: u64,
    /// EIP-55.
    pub to_addr: String,
    /// EIP-55.
    pub from_addr: Option<String>,
    /// Base units as a decimal string (wei, or token base units); a uint256, never truncated.
    pub amount_raw: String,
    pub decimals: u8,
    /// Blocks known on top of this one: its depth below the followed head, plus the configured
    /// confirmation count (0 for the finalized / safe tags). Informational.
    pub confirmations: u64,
    pub block_ts_ms: i64,
}

impl Deposit {
    /// Build the deposit of a matched candidate. `head` is the followed (final) head. A token
    /// index that is not configured is an error, never read as the native coin.
    pub fn from_hit(cfg: &Config, hit: &Hit, block_ts_ms: i64, head: u64) -> anyhow::Result<Self> {
        let c = &hit.cand;
        let (asset, contract, decimals) = match c.token {
            None => (cfg.chain.native_symbol().to_string(), None, NATIVE_DECIMALS),
            Some(i) => {
                let t = cfg.tokens.get(i as usize).ok_or_else(|| anyhow::anyhow!("candidate names token #{i}, which is not configured"))?;
                (t.symbol.clone(), Some(t.contract_checksum.clone()), t.decimals)
            }
        };
        Ok(Deposit {
            network: cfg.chain.name().to_string(),
            asset,
            contract,
            txid: evm::h256_hex(&c.txid),
            log_index: c.log_index,
            block_num: hit.block,
            to_addr: evm::to_checksum(&c.to),
            from_addr: Some(evm::to_checksum(&c.from)),
            amount_raw: evm::u256_to_dec(&c.value),
            decimals,
            confirmations: head.saturating_sub(hit.block) + cfg.finality.offset(),
            block_ts_ms,
        })
    }
}
