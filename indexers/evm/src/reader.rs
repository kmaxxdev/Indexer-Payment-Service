//! The balance reader of balances mode: a 51-byte contract that `eth_call` runs from a state
//! override (it is never deployed), reading the native balance of every address in its calldata at
//! one block.
//!
//! Why not Multicall3 (`aggregate3` of `getEthBalance`, deployed at 0xcA11…CA11 on both chains)?
//! Its ABI costs 256 bytes of calldata per address (a `Call3` tuple: offset, target, allowFailure,
//! bytes offset, length, 36 bytes of call data padded to 64) and a nested CALL per address
//! (≈ 5 000 gas), so a 10 000-address batch is a 2.5 MB request near the 50M gas cap. The reader
//! takes 20 bytes per address (packed, no ABI) and ≈ 2 700 gas (one cold BALANCE): 10 000
//! addresses are a 200 kB request (400 kB as hex) and ≈ 30M gas, a 320 kB answer. The state
//! override (`eth_call`'s third parameter: `{address: {code}}`) is supported by go-ethereum and its
//! BSC fork, Erigon, Nethermind, Besu, Reth and QuickNode; a node that ignores it runs an address
//! without code and answers `0x`, which the strict length check refuses (the provider then fails
//! over to the next endpoint).
//!
//! Calldata: the addresses, 20 bytes each, back to back. Answer: one 32-byte word with the block
//! number the node executed at (NUMBER), then one 32-byte balance per address, in order.
//!
//! ```text
//! 00 43        NUMBER              ; mem[0] = block number
//! 01 6000      PUSH1 0
//! 03 52        MSTORE
//! 04 6000      PUSH1 0             ; i = 0 (calldata offset)
//! 06 5b        JUMPDEST            ; loop:
//! 07 80        DUP1
//! 08 36        CALLDATASIZE
//! 09 11        GT                  ; calldatasize > i ?
//! 0a 601b      PUSH1 0x1b
//! 0c 57        JUMPI               ;   → body
//! 0d 50        POP
//! 0e 6014      PUSH1 20
//! 10 36        CALLDATASIZE
//! 11 04        DIV                 ; n = calldatasize / 20
//! 12 6020      PUSH1 32
//! 14 02        MUL
//! 15 6020      PUSH1 32
//! 17 01        ADD                 ; 32 + 32n
//! 18 6000      PUSH1 0
//! 1a f3        RETURN              ; return mem[0 .. 32 + 32n]
//! 1b 5b        JUMPDEST            ; body:
//! 1c 80        DUP1
//! 1d 35        CALLDATALOAD        ; the 32 bytes at i
//! 1e 6060      PUSH1 96
//! 20 1c        SHR                 ; → the address (top 20 bytes)
//! 21 31        BALANCE
//! 22 6014      PUSH1 20
//! 24 82        DUP3
//! 25 04        DIV                 ; i / 20
//! 26 6020      PUSH1 32
//! 28 02        MUL
//! 29 6020      PUSH1 32
//! 2b 01        ADD                 ; 32 + 32(i / 20)
//! 2c 52        MSTORE              ; mem[…] = balance
//! 2d 6014      PUSH1 20
//! 2f 01        ADD                 ; i += 20
//! 30 6006      PUSH1 0x06
//! 32 56        JUMP                ;   → loop
//! ```
//! (No PUSH0: it runs on any EVM since Constantinople.)

use serde_json::{json, Value};

use crate::evm::{self, Addr20, U256};

/// The reader's runtime code (see the listing above).
pub const READER_CODE: &str = "0x4360005260005b803611601b5750601436046020026020016000f35b803560601c316014820460200260200152601401600656";

/// Where the override puts it: an address with no code and no state on either chain.
pub const READER_ADDR: &str = "0x00000000000000000000000000000000ba1a9ce5";

/// Gas per address (a cold BALANCE and the loop) and per calldata byte, for the batch bound.
pub const GAS_PER_ADDRESS: u64 = 2_700 + 20 * 16;

/// The packed calldata: `0x` + 40 hex digits per address.
pub fn calldata(addrs: &[Addr20]) -> String {
    let mut s = String::with_capacity(2 + addrs.len() * 40);
    s.push_str("0x");
    for a in addrs {
        s.push_str(&hex::encode(a));
    }
    s
}

/// The `eth_call` parameters: the call, the block, the state override that installs the reader.
pub fn call_params(block: u64, addrs: &[Addr20]) -> Value {
    json!([
        {"to": READER_ADDR, "data": calldata(addrs)},
        format!("0x{block:x}"),
        {READER_ADDR: {"code": READER_CODE}},
    ])
}

/// Decode the reader's answer for `n` addresses read at `block`: exactly 32 + 32n bytes, and the
/// block word must be `block` (or `block + 1`: a client that executes `eth_call` in a pending
/// block on top of the asked state). Anything else is an error (a node that ignored the override
/// answers `0x`).
pub fn decode(answer: &str, n: usize, block: u64) -> anyhow::Result<Vec<U256>> {
    let h = answer.strip_prefix("0x").ok_or_else(|| anyhow::anyhow!("balance reader: the answer is not 0x-hex"))?;
    anyhow::ensure!(
        h.len() == 64 * (n + 1),
        "balance reader: {} bytes for {n} addresses, expected {} (does the node apply eth_call state overrides?)",
        h.len() / 2,
        32 * (n + 1)
    );
    let bytes = hex::decode(h).map_err(|_| anyhow::anyhow!("balance reader: the answer is not hex"))?;
    let mut word = [0u8; 32];
    word.copy_from_slice(&bytes[..32]);
    let at = word[..24].iter().all(|b| *b == 0).then(|| u64::from_be_bytes(word[24..].try_into().unwrap_or([0xff; 8])));
    anyhow::ensure!(
        at == Some(block) || at == Some(block + 1),
        "balance reader ran at block {}, asked for {block}",
        at.map_or_else(|| evm::h256_hex(&word), |b| b.to_string())
    );
    Ok(bytes[32..]
        .chunks_exact(32)
        .map(|c| {
            let mut v = [0u8; 32];
            v.copy_from_slice(c);
            v
        })
        .collect())
}

#[cfg(test)]
mod tests {
    use super::*;
    use std::collections::HashMap;

    /// A minimal EVM: exactly the opcodes the reader uses, with a balance table. Returns the
    /// output and the gas the opcodes cost (BALANCE cold: 2 600).
    fn run(code: &[u8], calldata: &[u8], number: u64, balances: &HashMap<Addr20, u128>) -> (Vec<u8>, u64) {
        let mut stack: Vec<[u8; 32]> = Vec::new();
        let mut mem: Vec<u8> = Vec::new();
        let mut pc = 0usize;
        let mut gas = 0u64;
        let word = |n: u128| {
            let mut w = [0u8; 32];
            w[16..].copy_from_slice(&n.to_be_bytes());
            w
        };
        let num = |w: &[u8; 32]| -> u128 {
            assert!(w[..16].iter().all(|b| *b == 0), "a value above 2^128 in this test");
            u128::from_be_bytes(w[16..].try_into().unwrap())
        };
        loop {
            let op = code[pc];
            pc += 1;
            match op {
                0x43 => {
                    gas += 2;
                    stack.push(word(number as u128))
                }
                0x60 => {
                    gas += 3;
                    stack.push(word(code[pc] as u128));
                    pc += 1;
                }
                0x52 => {
                    let off = num(&stack.pop().unwrap()) as usize;
                    let v = stack.pop().unwrap();
                    if mem.len() < off + 32 {
                        mem.resize(off + 32, 0);
                    }
                    mem[off..off + 32].copy_from_slice(&v);
                    gas += 3;
                }
                0x5b => gas += 1,
                0x80 => {
                    gas += 3;
                    stack.push(*stack.last().unwrap())
                }
                0x82 => {
                    gas += 3;
                    stack.push(stack[stack.len() - 3])
                }
                0x36 => {
                    gas += 2;
                    stack.push(word(calldata.len() as u128))
                }
                0x11 => {
                    let a = num(&stack.pop().unwrap());
                    let b = num(&stack.pop().unwrap());
                    gas += 3;
                    stack.push(word(u128::from(a > b)));
                }
                0x57 => {
                    let dest = num(&stack.pop().unwrap()) as usize;
                    let cond = num(&stack.pop().unwrap());
                    gas += 10;
                    if cond != 0 {
                        assert_eq!(code[dest], 0x5b, "jump to a JUMPDEST");
                        pc = dest;
                    }
                }
                0x56 => {
                    let dest = num(&stack.pop().unwrap()) as usize;
                    gas += 8;
                    assert_eq!(code[dest], 0x5b, "jump to a JUMPDEST");
                    pc = dest;
                }
                0x50 => {
                    gas += 2;
                    stack.pop();
                }
                0x04 => {
                    let a = num(&stack.pop().unwrap());
                    let b = num(&stack.pop().unwrap());
                    gas += 5;
                    stack.push(word(a / b));
                }
                0x02 => {
                    let a = num(&stack.pop().unwrap());
                    let b = num(&stack.pop().unwrap());
                    gas += 5;
                    stack.push(word(a * b));
                }
                0x01 => {
                    let a = num(&stack.pop().unwrap());
                    let b = num(&stack.pop().unwrap());
                    gas += 3;
                    stack.push(word(a + b));
                }
                0x35 => {
                    let off = num(&stack.pop().unwrap()) as usize;
                    let mut w = [0u8; 32];
                    for (k, b) in w.iter_mut().enumerate() {
                        *b = calldata.get(off + k).copied().unwrap_or(0);
                    }
                    gas += 3;
                    stack.push(w);
                }
                0x1c => {
                    let shift = num(&stack.pop().unwrap());
                    let v = stack.pop().unwrap();
                    assert_eq!(shift, 96);
                    let mut w = [0u8; 32];
                    w[12..].copy_from_slice(&v[..20]);
                    gas += 3;
                    stack.push(w);
                }
                0x31 => {
                    let v = stack.pop().unwrap();
                    let mut a = [0u8; 20];
                    a.copy_from_slice(&v[12..]);
                    gas += 2_600;
                    stack.push(word(balances.get(&a).copied().unwrap_or(0)));
                }
                0xf3 => {
                    let off = num(&stack.pop().unwrap()) as usize;
                    let len = num(&stack.pop().unwrap()) as usize;
                    if mem.len() < off + len {
                        mem.resize(off + len, 0);
                    }
                    return (mem[off..off + len].to_vec(), gas);
                }
                other => panic!("opcode {other:#x} is not in the reader"),
            }
        }
    }

    fn code() -> Vec<u8> {
        hex::decode(READER_CODE.trim_start_matches("0x")).unwrap()
    }

    #[test]
    fn the_reader_returns_the_block_and_every_balance_in_order() {
        let addrs: Vec<Addr20> = (1..=5u8).map(|n| [n; 20]).collect();
        let balances: HashMap<Addr20, u128> = [([2u8; 20], 7u128), ([5u8; 20], u128::from(u64::MAX) * 3)].into_iter().collect();
        let data = hex::decode(calldata(&addrs).trim_start_matches("0x")).unwrap();
        assert_eq!(data.len(), 100);
        let (out, gas) = run(&code(), &data, 41_000_000, &balances);
        let got = decode(&format!("0x{}", hex::encode(&out)), 5, 41_000_000).unwrap();
        let want: Vec<String> = ["0", "7", "0", "0", "55340232221128654845"].iter().map(|s| s.to_string()).collect();
        assert_eq!(got.iter().map(evm::u256_to_dec).collect::<Vec<_>>(), want);
        // about 2 700 gas an address, so 10 000 fit the 50M eth_call cap with calldata gas
        assert!(gas / 5 < 2_700 && gas / 5 > 2_600, "{gas}");
        const { assert!(10_000 * GAS_PER_ADDRESS + 21_000 < 50_000_000) };
        const { assert!(crate::config::MAX_BALANCE_BATCH as u64 * GAS_PER_ADDRESS + 21_000 < 50_000_000) };
    }

    #[test]
    fn no_addresses_is_just_the_block_word() {
        let (out, _) = run(&code(), &[], 9, &HashMap::new());
        assert_eq!(out.len(), 32);
        assert!(decode(&format!("0x{}", hex::encode(&out)), 0, 9).unwrap().is_empty());
    }

    #[test]
    fn the_code_and_the_address_are_well_formed() {
        assert_eq!(code().len(), 51);
        assert!(evm::parse_addr(READER_ADDR).is_some());
        let p = call_params(0x2a, &[[0xab; 20]]);
        assert_eq!(p[1], "0x2a");
        assert_eq!(p[0]["data"], format!("0x{}", "ab".repeat(20)));
        assert_eq!(p[2][READER_ADDR]["code"], READER_CODE);
    }

    #[test]
    fn a_wrong_answer_is_refused() {
        // a node that ignored the override: the empty answer of a code-less account
        assert!(decode("0x", 3, 1).is_err());
        let ok = |block: u64, n: usize| format!("0x{:064x}{}", block, "00".repeat(32 * n));
        assert_eq!(decode(&ok(100, 2), 2, 100).unwrap().len(), 2);
        assert!(decode(&ok(101, 2), 2, 100).is_ok(), "a client that runs eth_call in the next block");
        assert!(decode(&ok(99, 2), 2, 100).is_err(), "another block");
        assert!(decode(&ok(100, 2), 3, 100).is_err(), "too short");
        assert!(decode(&ok(100, 3), 2, 100).is_err(), "too long");
        assert!(decode(&ok(100, 1).replace("0x", ""), 1, 100).is_err());
        assert!(decode(&format!("0x{}{}", "ff".repeat(32), "00".repeat(32)), 1, 100).is_err());
    }
}
