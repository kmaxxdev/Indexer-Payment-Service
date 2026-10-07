//! EVM codecs: the 20-byte address (any letter case in, EIP-55 out), Keccak-256, and the hex
//! forms JSON-RPC uses (quantities, 32-byte words, log topics).
//!
//! The matching key everywhere is the raw 20-byte address, so `0xabc…`, `0xABC…` and the EIP-55
//! spelling of one account are the same key. Amounts are uint256 and stay 32 big-endian bytes
//! until they are printed as a decimal string: nothing is ever narrowed to a machine integer.

use num_bigint::BigUint;
use sha3::{Digest, Keccak256};

/// A 20-byte account address.
pub type Addr20 = [u8; 20];
/// A 32-byte hash (block / transaction).
pub type H256 = [u8; 32];
/// A uint256, big-endian.
pub type U256 = [u8; 32];

/// keccak256("Transfer(address,address,uint256)"), the ERC-20 / BEP-20 Transfer topic0.
pub const TRANSFER_TOPIC0: &str = "0xddf252ad1be2c89b69c2b068fc378daa952ba7f163c4a11628f55a4df523b3ef";
/// The same topic as bytes (the bloom test hashes the raw 32 bytes).
pub const TRANSFER_TOPIC0_BYTES: H256 = [
    0xdd, 0xf2, 0x52, 0xad, 0x1b, 0xe2, 0xc8, 0x9b, 0x69, 0xc2, 0xb0, 0x68, 0xfc, 0x37, 0x8d, 0xaa, 0x95, 0x2b, 0xa7, 0xf1, 0x63, 0xc4, 0xa1, 0x16,
    0x28, 0xf5, 0x5a, 0x4d, 0xf5, 0x23, 0xb3, 0xef,
];

pub fn keccak256(data: &[u8]) -> H256 {
    Keccak256::digest(data).into()
}

fn strip_0x(s: &str) -> Option<&str> {
    s.strip_prefix("0x").or_else(|| s.strip_prefix("0X"))
}

/// Parse an address in any letter case, `0x` optional. The EIP-55 checksum is not enforced: the
/// stored addresses are EIP-55, but a lower- or upper-case spelling names the same account, and
/// refusing it would only leave that account unwatched.
pub fn parse_addr(s: &str) -> Option<Addr20> {
    let s = s.trim();
    let h = strip_0x(s).unwrap_or(s);
    if h.len() != 40 {
        return None;
    }
    let mut out = [0u8; 20];
    hex::decode_to_slice(h, &mut out).ok()?;
    Some(out)
}

/// The EIP-55 mixed-case checksum spelling (`0x…`): a letter is upper-case when the matching
/// nibble of keccak256(lower-case hex) is 8 or more.
pub fn to_checksum(a: &Addr20) -> String {
    let lower = hex::encode(a);
    let hash = keccak256(lower.as_bytes());
    let mut out = String::with_capacity(42);
    out.push_str("0x");
    for (i, c) in lower.chars().enumerate() {
        let nibble = if i % 2 == 0 { hash[i / 2] >> 4 } else { hash[i / 2] & 0x0f };
        if c.is_ascii_alphabetic() && nibble >= 8 {
            out.push(c.to_ascii_uppercase());
        } else {
            out.push(c);
        }
    }
    out
}

/// Is `s` a well-formed address whose mixed-case spelling (if any) carries a valid EIP-55 checksum?
/// All-lower and all-upper spellings carry none and pass.
pub fn checksum_ok(s: &str) -> bool {
    let Some(a) = parse_addr(s) else { return false };
    let h = strip_0x(s.trim()).unwrap_or(s.trim());
    let has_lower = h.bytes().any(|c| c.is_ascii_lowercase());
    let has_upper = h.bytes().any(|c| c.is_ascii_uppercase());
    if !(has_lower && has_upper) {
        return true;
    }
    to_checksum(&a)[2..] == *h
}

/// `0x` + 64 hex digits → 32 bytes.
pub fn parse_h256(s: &str) -> Option<H256> {
    let h = strip_0x(s)?;
    if h.len() != 64 {
        return None;
    }
    let mut out = [0u8; 32];
    hex::decode_to_slice(h, &mut out).ok()?;
    Some(out)
}

/// `0x` + lower-case hex (the txid form on the stream).
pub fn h256_hex(h: &H256) -> String {
    format!("0x{}", hex::encode(h))
}

/// A JSON-RPC quantity (`0x1b4`) that must fit a u64 (block numbers, indexes, timestamps).
pub fn parse_quantity(s: &str) -> Option<u64> {
    let h = strip_0x(s)?;
    if h.is_empty() || h.len() > 16 {
        return None;
    }
    u64::from_str_radix(h, 16).ok()
}

/// A JSON-RPC quantity as a uint256 (a transaction `value`): up to 64 hex digits, never truncated.
pub fn parse_u256_quantity(s: &str) -> Option<U256> {
    let h = strip_0x(s)?;
    if h.is_empty() {
        return None;
    }
    let digits = h.trim_start_matches('0');
    if digits.len() > 64 || !h.bytes().all(|c| c.is_ascii_hexdigit()) {
        return None;
    }
    let padded = format!("{digits:0>64}");
    let mut out = [0u8; 32];
    hex::decode_to_slice(padded, &mut out).ok()?;
    Some(out)
}

/// One ABI word of log `data` (`0x` + exactly 64 hex digits) as a uint256. A Transfer's data is
/// exactly this word; anything else is not a standard Transfer and is refused, not truncated.
pub fn parse_u256_word(data: &str) -> Option<U256> {
    parse_h256(data)
}

/// The address in an indexed-address log topic: 32 bytes, the top 12 of them zero (ABI padding).
pub fn topic_to_addr(topic: &str) -> Option<Addr20> {
    let w = parse_h256(topic)?;
    if w[..12].iter().any(|b| *b != 0) {
        return None;
    }
    let mut out = [0u8; 20];
    out.copy_from_slice(&w[12..]);
    Some(out)
}

pub fn u256_is_zero(v: &U256) -> bool {
    v.iter().all(|b| *b == 0)
}

/// The decimal string of a uint256 (the stream's `amount_raw`).
pub fn u256_to_dec(v: &U256) -> String {
    BigUint::from_bytes_be(v).to_str_radix(10)
}

/// A block's `logsBloom`: 2048 bits, big-endian, over the address and every topic of every log in
/// the block. Part of the header, so it is as final as the block: a `false` from
/// `bloom_contains` proves that no log of the block has that address (or topic).
pub type Bloom = [u8; 256];

/// `0x` + 512 hex digits → the bloom.
pub fn parse_bloom(s: &str) -> Option<Bloom> {
    let h = strip_0x(s)?;
    if h.len() != 512 {
        return None;
    }
    let mut out = [0u8; 256];
    hex::decode_to_slice(h, &mut out).ok()?;
    Some(out)
}

/// The three (byte, bit) positions an item sets, as go-ethereum's `bloomValues`: each of the first
/// three byte pairs of keccak256(item) gives an 11-bit index, counted from the END of the bloom.
fn bloom_bits(item: &[u8]) -> [(usize, u8); 3] {
    let h = keccak256(item);
    let at = |i: usize| {
        let idx = ((usize::from(h[i]) << 8) | usize::from(h[i + 1])) & 0x7ff;
        (255 - (idx >> 3), 1u8 << (h[i + 1] & 7))
    };
    [at(0), at(2), at(4)]
}

/// Set an item's bits (tests build blocks with it).
pub fn bloom_add(bloom: &mut Bloom, item: &[u8]) {
    for (byte, bit) in bloom_bits(item) {
        bloom[byte] |= bit;
    }
}

/// May the bloom contain the item? `false` is certain; `true` may be a false positive.
pub fn bloom_contains(bloom: &Bloom, item: &[u8]) -> bool {
    bloom_bits(item).iter().all(|&(byte, bit)| bloom[byte] & bit == bit)
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn transfer_topic_is_the_keccak_of_the_event_signature() {
        let h = keccak256(b"Transfer(address,address,uint256)");
        assert_eq!(h256_hex(&h), TRANSFER_TOPIC0);
        assert_eq!(h, TRANSFER_TOPIC0_BYTES);
    }

    #[test]
    fn eip55_vectors_round_trip() {
        // the test vectors of EIP-55 (all caps, all lower, mixed)
        let vectors = [
            "0x52908400098527886E0F7030069857D2E4169EE7",
            "0x8617E340B3D01FA5F11F306F4090FD50E238070D",
            "0xde709f2102306220921060314715629080e2fb77",
            "0x27b1fdb04752bbc536007a920d24acb045561c26",
            "0x5aAeb6053F3E94C9b9A09f33669435E7Ef1BeAed",
            "0xfB6916095ca1df60bB79Ce92cE3Ea74c37c5d359",
            "0xdbF03B407c01E7cD3CBea99509d93f8DDDC8C6FB",
            "0xD1220A0cf47c7B9Be7A2E6BA89F429762e7b9aDb",
        ];
        for v in vectors {
            let a = parse_addr(v).expect(v);
            assert_eq!(to_checksum(&a), v);
            assert!(checksum_ok(v), "{v}");
            // any other spelling parses to the same bytes
            assert_eq!(parse_addr(&v.to_lowercase()), Some(a));
            assert_eq!(parse_addr(&v[2..].to_uppercase()), Some(a));
        }
    }

    #[test]
    fn the_contract_table_is_eip55() {
        for c in ["0xdAC17F958D2ee523a2206206994597C13D831ec7", "0x55d398326f99059fF775485246999027B3197955"] {
            assert_eq!(to_checksum(&parse_addr(c).unwrap()), c);
        }
    }

    #[test]
    fn a_broken_checksum_is_detected_but_still_parses() {
        let bad = "0x5aAeb6053F3E94C9b9A09f33669435E7Ef1BeAeD"; // last letter flipped
        assert!(!checksum_ok(bad));
        assert!(parse_addr(bad).is_some());
    }

    #[test]
    fn rejects_malformed_addresses() {
        assert!(parse_addr("0x1234").is_none());
        assert!(parse_addr("TR7NHqjeKQxGTCi8q8ZY4pL8otSzgjLj6t").is_none());
        assert!(parse_addr("0xZZ08400098527886E0F7030069857D2E4169EE7").is_none());
        assert!(!checksum_ok("nope"));
    }

    #[test]
    fn quantities() {
        assert_eq!(parse_quantity("0x0"), Some(0));
        assert_eq!(parse_quantity("0x1b4"), Some(436));
        assert_eq!(parse_quantity("0xffffffffffffffff"), Some(u64::MAX));
        assert_eq!(parse_quantity("0x10000000000000000"), None);
        assert_eq!(parse_quantity("0x"), None);
        assert_eq!(parse_quantity("12"), None);
    }

    #[test]
    fn uint256_amounts_above_2_64_and_2_128_are_kept_whole() {
        // 2^64
        let v = parse_u256_quantity("0x10000000000000000").unwrap();
        assert_eq!(u256_to_dec(&v), "18446744073709551616");
        // 2^128 + 1
        let v = parse_u256_quantity("0x100000000000000000000000000000001").unwrap();
        assert_eq!(u256_to_dec(&v), "340282366920938463463374607431768211457");
        // 2^256 - 1 (64 digits) fits, 65 significant digits do not
        let max = format!("0x{}", "f".repeat(64));
        assert_eq!(
            u256_to_dec(&parse_u256_quantity(&max).unwrap()),
            "115792089237316195423570985008687907853269984665640564039457584007913129639935"
        );
        assert!(parse_u256_quantity(&format!("0x1{}", "0".repeat(64))).is_none());
        // leading zeros beyond 64 digits are still a small number
        assert_eq!(u256_to_dec(&parse_u256_quantity(&format!("0x{}5", "0".repeat(70))).unwrap()), "5");
        assert!(u256_is_zero(&parse_u256_quantity("0x0").unwrap()));
        assert!(parse_u256_quantity("0x").is_none());
        assert!(parse_u256_quantity("0xg1").is_none());
        // a log data word
        let w = parse_u256_word(&format!("0x{:0>64}", "f4240")).unwrap();
        assert_eq!(u256_to_dec(&w), "1000000");
        assert!(parse_u256_word("0xf4240").is_none());
    }

    #[test]
    fn bloom_matches_go_ethereum() {
        // go-ethereum core/types/bloom9_test.go: TestBloom and TestBloomExtensively
        let mut b = [0u8; 256];
        for item in ["testtest", "test", "hallo", "other"] {
            bloom_add(&mut b, item.as_bytes());
        }
        for item in ["testtest", "test", "hallo", "other"] {
            assert!(bloom_contains(&b, item.as_bytes()), "{item}");
        }
        for item in ["tes", "lo"] {
            assert!(!bloom_contains(&b, item.as_bytes()), "{item}");
        }
        let mut b = [0u8; 256];
        for i in 0..100 {
            bloom_add(&mut b, format!("xxxxxxxxxx data {i} yyyyyyyyyyyyyy").as_bytes());
        }
        assert_eq!(h256_hex(&keccak256(&b)), "0xc8d3ca65cdb4874300a9e39475508f23ed6da09fdbc487f89a2dcf50b09eb263");
        // the hex form round-trips; anything but 256 bytes is refused
        let s = format!("0x{}", hex::encode(b));
        assert_eq!(parse_bloom(&s), Some(b));
        assert!(parse_bloom(&s[..s.len() - 2]).is_none());
        assert!(parse_bloom(&s[2..]).is_none());
        assert!(!bloom_contains(&[0u8; 256], b"anything"));
    }

    #[test]
    fn topics_decode_to_addresses_only_with_zero_padding() {
        let a = parse_addr("0x5aAeb6053F3E94C9b9A09f33669435E7Ef1BeAed").unwrap();
        let topic = format!("0x000000000000000000000000{}", hex::encode(a));
        assert_eq!(topic_to_addr(&topic), Some(a));
        let dirty = format!("0x000000000000000000000001{}", hex::encode(a));
        assert_eq!(topic_to_addr(&dirty), None);
        assert_eq!(topic_to_addr("0x1234"), None);
    }
}
