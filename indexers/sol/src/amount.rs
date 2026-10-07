//! Exact integer amounts. Every amount the indexer emits is read from the finalized
//! `getTransaction(jsonParsed)` answer: lamports as a JSON integer, SPL token amounts as a decimal
//! string of base units. Both are `u64` on chain, so anything else is rejected: a sign, a fraction,
//! an exponent, a float, more than 20 digits, or a value above `u64::MAX`. No floats, and the work
//! is bounded by the length check before any parsing.

use serde_json::Value;

/// Digits in `u64::MAX` (18446744073709551615).
pub const MAX_DIGITS: usize = 20;

/// An on-chain amount (JSON integer or decimal integer string) in base units.
pub fn base_units(v: &Value) -> Option<u64> {
    match v {
        Value::Number(n) => n.as_u64(),
        Value::String(s) => digits(s),
        _ => None,
    }
}

fn digits(s: &str) -> Option<u64> {
    if s.is_empty() || s.len() > MAX_DIGITS || !s.bytes().all(|b| b.is_ascii_digit()) {
        return None;
    }
    s.parse().ok()
}

#[cfg(test)]
mod tests {
    use super::*;
    use serde_json::json;

    #[test]
    fn accepts_integer_base_units_only() {
        assert_eq!(base_units(&json!("7000000")), Some(7_000_000));
        assert_eq!(base_units(&json!("0")), Some(0));
        assert_eq!(base_units(&json!("000012")), Some(12));
        assert_eq!(base_units(&json!("18446744073709551615")), Some(u64::MAX));
        assert_eq!(base_units(&json!(250_000_000u64)), Some(250_000_000));
        assert_eq!(base_units(&json!(u64::MAX)), Some(u64::MAX));
    }

    #[test]
    fn rejects_absurd_or_inexact_values() {
        for bad in ["", "-1", "+1", "1.5", "1e6", "1E400", " 5", "5 ", "0x10", "18446744073709551616", "999999999999999999999"] {
            assert_eq!(base_units(&json!(bad)), None, "{bad:?}");
        }
        // a huge exponent or a megabyte of digits is refused by the length check, never expanded
        assert_eq!(base_units(&json!(format!("1e{}", u32::MAX))), None);
        assert_eq!(base_units(&json!("9".repeat(1_000_000))), None);
        assert_eq!(base_units(&json!(1.5)), None);
        assert_eq!(base_units(&json!(-1)), None);
        assert_eq!(base_units(&json!(1e300)), None);
        assert_eq!(base_units(&json!(null)), None);
        assert_eq!(base_units(&json!({"amount": "1"})), None);
    }
}
