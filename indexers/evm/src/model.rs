//! Decoded JSON-RPC objects (the provider hides the raw JSON behind these). Decoding is strict: a
//! field the indexer relies on that is missing or malformed is an error, so the range is retried
//! instead of being read as "nothing there". An absent block is never an empty block.

use anyhow::{anyhow, Context};
use serde_json::Value;

use crate::config::TokenSpec;
use crate::evm::{self, Addr20, Bloom, H256, U256};

/// A block header (the head poll, the timestamp source for token matches, and the bloom that
/// proves an `eth_getLogs` answer complete).
#[derive(Clone, Debug, PartialEq)]
pub struct Header {
    pub number: u64,
    pub hash: H256,
    pub parent_hash: H256,
    pub timestamp_ms: i64,
    pub logs_bloom: Bloom,
}

/// A native-coin candidate: a transaction with a recipient and a value above zero, of any type.
/// Whether it succeeded is only asked (receipt) when its recipient is watched.
#[derive(Clone, Debug, PartialEq)]
pub struct NativeTx {
    pub hash: H256,
    pub tx_index: u32,
    pub from: Addr20,
    pub to: Addr20,
    pub value: U256,
}

/// A block with its native candidates.
#[derive(Clone, Debug)]
pub struct FullBlock {
    pub header: Header,
    pub candidates: Vec<NativeTx>,
    /// Transactions in the block (candidates or not), for the summary.
    pub tx_count: usize,
}

/// One event log from `eth_getLogs`.
#[derive(Clone, Debug)]
pub struct Log {
    pub address: Addr20,
    pub topics: Vec<String>,
    pub data: String,
    pub block_number: u64,
    pub block_hash: H256,
    pub tx_hash: H256,
    pub tx_index: u32,
    pub log_index: u32,
    pub removed: bool,
}

/// One transaction of a block, as balances mode reads a block where a watched balance changed:
/// every transaction (any value, any type), so that the address's own spending is accounted too.
#[derive(Clone, Debug, PartialEq)]
pub struct Tx {
    pub hash: H256,
    pub tx_index: u32,
    pub from: Addr20,
    /// None: a contract creation.
    pub to: Option<Addr20>,
    pub value: U256,
    /// The legacy / type-1 `gasPrice` (type-2 nodes also fill it with the effective price); the
    /// fee comes from the receipt's `effectiveGasPrice` when it has one.
    pub gas_price: Option<U256>,
}

/// A block with every transaction (balances mode).
#[derive(Clone, Debug)]
pub struct BlockTxs {
    pub header: Header,
    pub txs: Vec<Tx>,
}

/// The fields of a receipt the native check needs.
#[derive(Clone, Debug)]
pub struct Receipt {
    /// `status` 0x1 → true, 0x0 → false. Required: pre-Byzantium receipts (no status) are refused.
    pub success: bool,
    pub block_number: u64,
    pub block_hash: H256,
    pub tx_hash: H256,
    /// The fee the sender paid is `gas_used × effective_gas_price` (balances mode accounts the
    /// spending of a watched address with it).
    pub gas_used: Option<u64>,
    pub effective_gas_price: Option<U256>,
    /// The OP-stack chains (Base, Optimism) charge the sender an L1 data fee on top of the gas:
    /// the receipt's `l1Fee` (absent elsewhere; Arbitrum counts its L1 cost in `gasUsed`).
    pub l1_fee: Option<U256>,
}

/// A decoded token Transfer.
#[derive(Clone, Debug, PartialEq)]
pub struct TokenTransfer {
    pub token_idx: usize,
    pub from: Addr20,
    pub to: Addr20,
    pub value: U256,
}

fn field<'a>(v: &'a Value, key: &str) -> anyhow::Result<&'a str> {
    v.get(key).and_then(Value::as_str).ok_or_else(|| anyhow!("missing `{key}`"))
}

fn quantity(v: &Value, key: &str) -> anyhow::Result<u64> {
    let s = field(v, key)?;
    evm::parse_quantity(s).ok_or_else(|| anyhow!("bad `{key}` {s}"))
}

fn hash(v: &Value, key: &str) -> anyhow::Result<H256> {
    let s = field(v, key)?;
    evm::parse_h256(s).ok_or_else(|| anyhow!("bad `{key}` {s}"))
}

fn addr(v: &Value, key: &str) -> anyhow::Result<Addr20> {
    let s = field(v, key)?;
    evm::parse_addr(s).ok_or_else(|| anyhow!("bad `{key}` {s}"))
}

/// Decode a block header (`eth_getBlockByNumber`, either form). `expect` pins the number.
pub fn decode_header(v: &Value, expect: Option<u64>) -> anyhow::Result<Header> {
    if v.is_null() {
        return Err(anyhow!("block not available (null)"));
    }
    let number = quantity(v, "number")?;
    if let Some(n) = expect {
        anyhow::ensure!(number == n, "asked for block {n}, got block {number}");
    }
    let ts = quantity(v, "timestamp")?;
    let bloom = field(v, "logsBloom")?;
    Ok(Header {
        number,
        hash: hash(v, "hash")?,
        parent_hash: hash(v, "parentHash")?,
        timestamp_ms: i64::try_from(ts.saturating_mul(1000)).context("timestamp out of range")?,
        logs_bloom: evm::parse_bloom(bloom).ok_or_else(|| anyhow!("bad `logsBloom`"))?,
    })
}

/// Decode `eth_getBlockByNumber(n, true)`: the header and every native candidate (a non-null `to`
/// and a value above zero; the transaction type does not matter).
pub fn decode_full_block(v: &Value, n: u64) -> anyhow::Result<FullBlock> {
    let header = decode_header(v, Some(n)).with_context(|| format!("block {n}"))?;
    let txs = v
        .get("transactions")
        .and_then(Value::as_array)
        .ok_or_else(|| anyhow!("block {n}: no transactions array"))?;
    let mut candidates = Vec::new();
    for (i, tx) in txs.iter().enumerate() {
        anyhow::ensure!(tx.is_object(), "block {n}: transaction #{i} is not an object (asked for full transactions)");
        // contract creation: `to` is null (or absent) — it pays no existing account
        let to = match tx.get("to") {
            None | Some(Value::Null) => continue,
            Some(_) => addr(tx, "to").with_context(|| format!("block {n} tx #{i}"))?,
        };
        let value_s = field(tx, "value").with_context(|| format!("block {n} tx #{i}"))?;
        let value = evm::parse_u256_quantity(value_s).ok_or_else(|| anyhow!("block {n} tx #{i}: bad value {value_s}"))?;
        if evm::u256_is_zero(&value) {
            continue;
        }
        let tx_index = quantity(tx, "transactionIndex").with_context(|| format!("block {n} tx #{i}"))?;
        candidates.push(NativeTx {
            hash: hash(tx, "hash").with_context(|| format!("block {n} tx #{i}"))?,
            tx_index: u32::try_from(tx_index).context("transactionIndex out of range")?,
            from: addr(tx, "from").with_context(|| format!("block {n} tx #{i}"))?,
            to,
            value,
        });
    }
    Ok(FullBlock { header, candidates, tx_count: txs.len() })
}

/// Decode `eth_getBlockByNumber(n, true)` keeping every transaction (balances mode).
pub fn decode_block_txs(v: &Value, n: u64) -> anyhow::Result<BlockTxs> {
    let header = decode_header(v, Some(n)).with_context(|| format!("block {n}"))?;
    let arr = v
        .get("transactions")
        .and_then(Value::as_array)
        .ok_or_else(|| anyhow!("block {n}: no transactions array"))?;
    let mut txs = Vec::with_capacity(arr.len());
    for (i, tx) in arr.iter().enumerate() {
        anyhow::ensure!(tx.is_object(), "block {n}: transaction #{i} is not an object (asked for full transactions)");
        let ctx = || format!("block {n} tx #{i}");
        let to = match tx.get("to") {
            None | Some(Value::Null) => None,
            Some(_) => Some(addr(tx, "to").with_context(ctx)?),
        };
        let value_s = field(tx, "value").with_context(ctx)?;
        let value = evm::parse_u256_quantity(value_s).ok_or_else(|| anyhow!("{}: bad value {value_s}", ctx()))?;
        let gas_price = match tx.get("gasPrice").and_then(Value::as_str) {
            Some(g) => Some(evm::parse_u256_quantity(g).ok_or_else(|| anyhow!("{}: bad gasPrice {g}", ctx()))?),
            None => None,
        };
        let tx_index = quantity(tx, "transactionIndex").with_context(ctx)?;
        txs.push(Tx {
            hash: hash(tx, "hash").with_context(ctx)?,
            tx_index: u32::try_from(tx_index).context("transactionIndex out of range")?,
            from: addr(tx, "from").with_context(ctx)?,
            to,
            value,
            gas_price,
        });
    }
    Ok(BlockTxs { header, txs })
}

/// Decode one `eth_getLogs` entry.
pub fn decode_log(v: &Value) -> anyhow::Result<Log> {
    let topics = v
        .get("topics")
        .and_then(Value::as_array)
        .ok_or_else(|| anyhow!("log: missing topics"))?
        .iter()
        .map(|t| t.as_str().map(str::to_string).ok_or_else(|| anyhow!("log: a topic is not a string")))
        .collect::<anyhow::Result<Vec<_>>>()?;
    Ok(Log {
        address: addr(v, "address")?,
        topics,
        data: field(v, "data")?.to_string(),
        block_number: quantity(v, "blockNumber")?,
        block_hash: hash(v, "blockHash")?,
        tx_hash: hash(v, "transactionHash")?,
        tx_index: u32::try_from(quantity(v, "transactionIndex")?).context("transactionIndex out of range")?,
        log_index: u32::try_from(quantity(v, "logIndex")?).context("logIndex out of range")?,
        removed: v.get("removed").and_then(Value::as_bool).unwrap_or(false),
    })
}

/// Decode a receipt. `null` (unknown transaction) is an error, never "not successful".
pub fn decode_receipt(v: &Value) -> anyhow::Result<Receipt> {
    if v.is_null() {
        return Err(anyhow!("receipt not available (null)"));
    }
    let status = field(v, "status").context("receipt without status")?;
    let success = match evm::parse_quantity(status) {
        Some(1) => true,
        Some(0) => false,
        _ => return Err(anyhow!("receipt: bad status {status}")),
    };
    let gas_used = match v.get("gasUsed").and_then(Value::as_str) {
        Some(g) => Some(evm::parse_quantity(g).ok_or_else(|| anyhow!("receipt: bad gasUsed {g}"))?),
        None => None,
    };
    let effective_gas_price = match v.get("effectiveGasPrice").and_then(Value::as_str) {
        Some(g) => Some(evm::parse_u256_quantity(g).ok_or_else(|| anyhow!("receipt: bad effectiveGasPrice {g}"))?),
        None => None,
    };
    let l1_fee = match v.get("l1Fee").and_then(Value::as_str) {
        Some(g) => Some(evm::parse_u256_quantity(g).ok_or_else(|| anyhow!("receipt: bad l1Fee {g}"))?),
        None => None,
    };
    Ok(Receipt {
        success,
        block_number: quantity(v, "blockNumber")?,
        block_hash: hash(v, "blockHash")?,
        tx_hash: hash(v, "transactionHash")?,
        gas_used,
        effective_gas_price,
        l1_fee,
    })
}

/// Might a block with this `logsBloom` hold a Transfer log of one of `contracts`? `false` proves
/// it holds none (the bloom covers every log's address and topics); `true` may be a false positive.
pub fn bloom_may_hold_transfer(bloom: &Bloom, contracts: &[Addr20]) -> bool {
    evm::bloom_contains(bloom, &evm::TRANSFER_TOPIC0_BYTES) && contracts.iter().any(|c| evm::bloom_contains(bloom, c))
}

/// Decode a Transfer of one of `tokens`. `Ok(None)` for a log of another contract or event (the
/// node was asked to filter them out; they are ignored if it did not). A Transfer of one of OUR
/// tokens that is not the standard shape (3 topics, one 32-byte data word) is an error: those
/// contracts cannot emit it, so the node's answer is wrong and the range is retried.
pub fn decode_transfer(log: &Log, tokens: &[TokenSpec]) -> anyhow::Result<Option<TokenTransfer>> {
    let Some(token_idx) = tokens.iter().position(|t| t.contract == log.address) else {
        return Ok(None);
    };
    if !log.topics.first().is_some_and(|t| t.eq_ignore_ascii_case(evm::TRANSFER_TOPIC0)) {
        return Ok(None);
    }
    let bad = |what: &str| anyhow!("{} Transfer log {}#{}: {what}", tokens[token_idx].symbol, evm::h256_hex(&log.tx_hash), log.log_index);
    if log.topics.len() != 3 {
        return Err(bad("not 3 topics"));
    }
    let from = evm::topic_to_addr(&log.topics[1]).ok_or_else(|| bad("bad from topic"))?;
    let to = evm::topic_to_addr(&log.topics[2]).ok_or_else(|| bad("bad to topic"))?;
    let value = evm::parse_u256_word(&log.data).ok_or_else(|| bad("data is not one 32-byte word"))?;
    Ok(Some(TokenTransfer { token_idx, from, to, value }))
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::config::{parse_tokens, Chain};
    use serde_json::json;

    const A: &str = "0x5aaeb6053f3e94c9b9a09f33669435e7ef1beaed";
    const B: &str = "0xfb6916095ca1df60bb79ce92ce3ea74c37c5d359";

    fn h(n: u8) -> String {
        format!("0x{}", hex::encode([n; 32]))
    }

    fn header_json(n: u64) -> Value {
        let mut bloom = [0u8; 256];
        bloom[0] = 0x80;
        bloom[255] = 0x01;
        json!({"number": format!("0x{n:x}"), "hash": h(1), "parentHash": h(2), "timestamp": "0x65f0a0b0", "logsBloom": format!("0x{}", hex::encode(bloom))})
    }

    #[test]
    fn header_decodes_and_pins_the_number() {
        let hd = decode_header(&header_json(100), Some(100)).unwrap();
        assert_eq!(hd.number, 100);
        assert_eq!(hd.timestamp_ms, 0x65f0a0b0 * 1000);
        assert_eq!((hd.logs_bloom[0], hd.logs_bloom[1], hd.logs_bloom[255]), (0x80, 0, 0x01));
        assert!(decode_header(&header_json(101), Some(100)).is_err());
        assert!(decode_header(&Value::Null, None).is_err(), "a missing block is an error, never empty");
        // no bloom: the completeness proof of the logs needs it, so it is an error, never "empty"
        let mut b = header_json(100);
        b.as_object_mut().unwrap().remove("logsBloom");
        assert!(decode_header(&b, Some(100)).is_err());
        b["logsBloom"] = json!("0x00");
        assert!(decode_header(&b, Some(100)).is_err());
    }

    #[test]
    fn native_candidates_any_tx_type_value_zero_skipped() {
        let mut b = header_json(7);
        b["transactions"] = json!([
            // legacy transfer
            {"type": "0x0", "hash": h(10), "transactionIndex": "0x0", "from": A, "to": B, "value": "0xde0b6b3a7640000", "gasPrice": "0x1"},
            // type-2 (EIP-1559) transfer, value above 2^64
            {"type": "0x2", "hash": h(11), "transactionIndex": "0x1", "from": B, "to": A, "value": "0x1bc16d674ec800000",
             "maxFeePerGas": "0x2", "maxPriorityFeePerGas": "0x1", "accessList": [], "chainId": "0x1"},
            // value 0 (a token call): not a candidate
            {"type": "0x2", "hash": h(12), "transactionIndex": "0x2", "from": A, "to": B, "value": "0x0"},
            // contract creation with value: no recipient account
            {"type": "0x0", "hash": h(13), "transactionIndex": "0x3", "from": A, "to": null, "value": "0x5"},
            // blob tx with value
            {"type": "0x3", "hash": h(14), "transactionIndex": "0x4", "from": A, "to": B, "value": "0x7"}
        ]);
        let fb = decode_full_block(&b, 7).unwrap();
        assert_eq!(fb.tx_count, 5);
        assert_eq!(fb.candidates.len(), 3);
        assert_eq!(evm::u256_to_dec(&fb.candidates[0].value), "1000000000000000000");
        assert_eq!(fb.candidates[1].tx_index, 1);
        assert_eq!(evm::u256_to_dec(&fb.candidates[1].value), "32000000000000000000");
        assert_eq!(fb.candidates[1].to, evm::parse_addr(A).unwrap());
        assert_eq!(fb.candidates[2].tx_index, 4);
    }

    #[test]
    fn a_block_with_every_transaction_keeps_value_zero_and_creations() {
        let mut b = header_json(7);
        b["transactions"] = json!([
            {"type": "0x0", "hash": h(10), "transactionIndex": "0x0", "from": A, "to": B, "value": "0x5", "gasPrice": "0x3"},
            {"type": "0x2", "hash": h(11), "transactionIndex": "0x1", "from": B, "to": A, "value": "0x0"},
            {"type": "0x0", "hash": h(12), "transactionIndex": "0x2", "from": A, "to": null, "value": "0x9", "gasPrice": "0x1"}
        ]);
        let bt = decode_block_txs(&b, 7).unwrap();
        assert_eq!(bt.header.number, 7);
        assert_eq!(bt.txs.len(), 3);
        assert_eq!(bt.txs[0].gas_price.map(|g| evm::u256_to_dec(&g)), Some("3".to_string()));
        assert_eq!(bt.txs[1].gas_price, None);
        assert!(evm::u256_is_zero(&bt.txs[1].value));
        assert_eq!(bt.txs[2].to, None);
        let mut b = header_json(7);
        b["transactions"] = json!([h(10)]);
        assert!(decode_block_txs(&b, 7).is_err(), "hashes only");
    }

    #[test]
    fn a_hashes_only_block_or_a_broken_tx_is_an_error() {
        let mut b = header_json(7);
        b["transactions"] = json!([h(10)]);
        assert!(decode_full_block(&b, 7).is_err());
        let mut b = header_json(7);
        b["transactions"] = json!([{"hash": h(10), "transactionIndex": "0x0", "from": A, "to": B}]);
        assert!(decode_full_block(&b, 7).is_err(), "no value");
        let mut b = header_json(7);
        b.as_object_mut().unwrap().remove("transactions");
        assert!(decode_full_block(&b, 7).is_err());
    }

    fn usdt_log(topics: Vec<String>, data: &str) -> Log {
        decode_log(&json!({
            "address": "0xdac17f958d2ee523a2206206994597c13d831ec7",
            "topics": topics, "data": data,
            "blockNumber": "0x10", "blockHash": h(3), "transactionHash": h(4),
            "transactionIndex": "0x2", "logIndex": "0x9", "removed": false
        }))
        .unwrap()
    }

    fn topic(a: &str) -> String {
        format!("0x000000000000000000000000{}", &a[2..])
    }

    #[test]
    fn transfer_log_decode() {
        let tokens = parse_tokens(Chain::Ethereum, "USDT:0xdAC17F958D2ee523a2206206994597C13D831ec7:6").unwrap();
        let data = format!("0x{:0>64}", "f4240");
        let log = usdt_log(vec![evm::TRANSFER_TOPIC0.into(), topic(A), topic(B)], &data);
        assert_eq!((log.block_number, log.tx_index, log.log_index), (16, 2, 9));
        let t = decode_transfer(&log, &tokens).unwrap().unwrap();
        assert_eq!(t.from, evm::parse_addr(A).unwrap());
        assert_eq!(t.to, evm::parse_addr(B).unwrap());
        assert_eq!(evm::u256_to_dec(&t.value), "1000000");

        // upper-case topic0 is the same event
        let log = usdt_log(vec![evm::TRANSFER_TOPIC0.to_uppercase().replacen("0X", "0x", 1), topic(A), topic(B)], &data);
        assert!(decode_transfer(&log, &tokens).unwrap().is_some());
        // another event of the token: ignored
        let log = usdt_log(vec![h(9), topic(A), topic(B)], &data);
        assert!(decode_transfer(&log, &tokens).unwrap().is_none());
        // a malformed Transfer of our token: an error (retry), never a guess
        let log = usdt_log(vec![evm::TRANSFER_TOPIC0.into(), topic(A), topic(B), h(0)], "0x");
        assert!(decode_transfer(&log, &tokens).is_err());
        let log = usdt_log(vec![evm::TRANSFER_TOPIC0.into(), topic(A), topic(B)], "0x01");
        assert!(decode_transfer(&log, &tokens).is_err());
        // another contract: ignored
        let other = parse_tokens(Chain::Bsc, "USDT:0x55d398326f99059fF775485246999027B3197955:18").unwrap();
        let log = usdt_log(vec![evm::TRANSFER_TOPIC0.into(), topic(A), topic(B)], &data);
        assert!(decode_transfer(&log, &other).unwrap().is_none());
    }

    #[test]
    fn transfer_value_above_2_128_is_kept_whole() {
        let tokens = parse_tokens(Chain::Bsc, "USDT:0x55d398326f99059fF775485246999027B3197955:18").unwrap();
        let mut log = usdt_log(vec![evm::TRANSFER_TOPIC0.into(), topic(A), topic(B)], &format!("0x{:0>64}", "100000000000000000000000000000001"));
        log.address = tokens[0].contract;
        let t = decode_transfer(&log, &tokens).unwrap().unwrap();
        assert_eq!(evm::u256_to_dec(&t.value), "340282366920938463463374607431768211457");
    }

    #[test]
    fn receipts() {
        let r = decode_receipt(&json!({"status": "0x1", "blockNumber": "0x10", "blockHash": h(3), "transactionHash": h(4)})).unwrap();
        assert!(r.success);
        let r = decode_receipt(&json!({"status": "0x0", "blockNumber": "0x10", "blockHash": h(3), "transactionHash": h(4)})).unwrap();
        assert!(!r.success);
        assert!(decode_receipt(&Value::Null).is_err());
        assert_eq!((r.gas_used, r.effective_gas_price), (None, None));
        let r = decode_receipt(&json!({"status": "0x1", "blockNumber": "0x10", "blockHash": h(3), "transactionHash": h(4), "gasUsed": "0x5208", "effectiveGasPrice": "0x3b9aca00"})).unwrap();
        assert_eq!(r.gas_used, Some(21_000));
        assert_eq!(evm::u256_to_dec(&r.effective_gas_price.unwrap()), "1000000000");
        assert_eq!(r.l1_fee, None);
        let r = decode_receipt(&json!({"status": "0x1", "blockNumber": "0x10", "blockHash": h(3), "transactionHash": h(4), "gasUsed": "0x5208", "effectiveGasPrice": "0x1", "l1Fee": "0x2a"})).unwrap();
        assert_eq!(evm::u256_to_dec(&r.l1_fee.unwrap()), "42");
        assert!(decode_receipt(&json!({"status": "0x1", "blockNumber": "0x10", "blockHash": h(3), "transactionHash": h(4), "l1Fee": "nope"})).is_err());
        assert!(decode_receipt(&json!({"root": h(1), "blockNumber": "0x10", "blockHash": h(3), "transactionHash": h(4)})).is_err());
    }
}
