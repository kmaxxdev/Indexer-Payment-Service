//! TRON address codec + event constants.
//!
//! The matching key used throughout the indexer is the **20-byte address body as
//! lowercase hex** — the common form between native `TransferContract` addresses
//! (`0x41` + 20 bytes) and TRC-20 log topics (32-byte right-aligned).

/// keccak256("Transfer(address,address,uint256)") — the TRC-20/ERC-20 Transfer topic0.
pub const TRANSFER_TOPIC0: &str = "ddf252ad1be2c89b69c2b068fc378daa952ba7f163c4a11628f55a4df523b3ef";

/// Mainnet/network address prefix byte.
const TRON_PREFIX: u8 = 0x41;

/// 20-byte address body, lowercase hex (40 chars). The canonical matching key.
pub type Addr20 = [u8; 20];

/// Decode a base58check TRON address (`T...`) to its 20-byte body. None if invalid.
pub fn base58_to_h20(addr: &str) -> Option<Addr20> {
    let bytes = bs58::decode(addr).with_check(None).into_vec().ok()?;
    if bytes.len() != 21 || bytes[0] != TRON_PREFIX {
        return None;
    }
    let mut out = [0u8; 20];
    out.copy_from_slice(&bytes[1..21]);
    Some(out)
}

/// Encode a 20-byte body back to a base58check TRON address (`T...`).
pub fn h20_to_base58(h20: &Addr20) -> String {
    let mut payload = Vec::with_capacity(21);
    payload.push(TRON_PREFIX);
    payload.extend_from_slice(h20);
    bs58::encode(payload).with_check().into_string()
}

/// Parse a hex TRON address ("41…" 21 bytes, or a bare 20-byte hex, optional 0x) → body.
pub fn hex_to_h20(hex_addr: &str) -> Option<Addr20> {
    let s = hex_addr.strip_prefix("0x").unwrap_or(hex_addr);
    let bytes = hex::decode(s).ok()?;
    match bytes.len() {
        21 if bytes[0] == TRON_PREFIX => {
            let mut o = [0u8; 20];
            o.copy_from_slice(&bytes[1..21]);
            Some(o)
        }
        20 => {
            let mut o = [0u8; 20];
            o.copy_from_slice(&bytes);
            Some(o)
        }
        _ => None,
    }
}

/// Extract the address body from a 32-byte log topic (address params are right-aligned).
pub fn topic_to_h20(topic_hex: &str) -> Option<Addr20> {
    let s = topic_hex.strip_prefix("0x").unwrap_or(topic_hex);
    if s.len() != 64 {
        return None;
    }
    let bytes = hex::decode(s).ok()?;
    let mut o = [0u8; 20];
    o.copy_from_slice(&bytes[12..32]);
    Some(o)
}

/// Lowercase hex of a 20-byte body (the Redis/bloom key form).
pub fn h20_hex(h20: &Addr20) -> String {
    hex::encode(h20)
}

/// Validate a base58check TRON address.
pub fn is_valid_base58(addr: &str) -> bool {
    base58_to_h20(addr).is_some()
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn usdt_contract_roundtrips() {
        // TRON mainnet USDT (TRC-20).
        let usdt = "TR7NHqjeKQxGTCi8q8ZY4pL8otSzgjLj6t";
        let h20 = base58_to_h20(usdt).expect("decode");
        assert_eq!(h20_to_base58(&h20), usdt);
        // hex form (41-prefixed) and topic form (32-byte) resolve to the same body.
        let hex41 = format!("41{}", h20_hex(&h20));
        assert_eq!(hex_to_h20(&hex41), Some(h20));
        let topic = format!("000000000000000000000000{}", h20_hex(&h20));
        assert_eq!(topic_to_h20(&topic), Some(h20));
    }

    #[test]
    fn rejects_garbage() {
        assert!(base58_to_h20("not-an-address").is_none());
        assert!(!is_valid_base58("TXXXX"));
    }
}
