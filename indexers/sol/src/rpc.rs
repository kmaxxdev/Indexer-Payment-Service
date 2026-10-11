//! Solana JSON-RPC: signature discovery (`getSignaturesForAddress`, paged) and the one deposit
//! decoder, `getTransaction(jsonParsed)` at `finalized` commitment parsed by [`parse_raw`]. The
//! backfill and the Helius webhook (which only names signatures, see `helius.rs`) both decode here,
//! so a deposit carries the same `log_index` whichever path saw it first.
//!
//! `log_index` is the on-chain position of the transfer instruction: `outer × 1000` for a top-level
//! instruction and `outer × 1000 + inner + 1` for the `inner`-th instruction it invoked (CPI, from
//! `meta.innerInstructions`). It depends only on the transaction, never on which other
//! instructions the parser recognises. The runtime caps a transaction at 64 instructions in total,
//! so the 1000 stride cannot overflow into the next outer instruction.

use std::collections::{HashMap, HashSet};
use std::fmt;
use std::str::FromStr;
use std::sync::atomic::{AtomicU64, Ordering};
use std::time::Duration;

use anyhow::anyhow;
use serde_json::{json, Value};
use solana_pubkey::Pubkey;

use crate::amount::base_units;
use crate::store::Deposit;

pub const SYSTEM_PROGRAM: &str = "11111111111111111111111111111111";
pub const TOKEN_PROGRAM: &str = "TokenkegQfeZyiNwAJbNbGKPFXCWuBvf9Ss623VQ5DA";
pub const ATA_PROGRAM: &str = "ATokenGPvbdGVxr1b2hvZbsiqW5xWH25efTNsLJA8knL";

pub const USDC_MINT: &str = "EPjFWdd5AufqSSqeM2qN1xzybapC8G4wEGGkZwyTDt1v";
pub const USDT_MINT: &str = "Es9vMFrzaCERmJfrF4H2FYD4KCoNkY11McCe8BenwNYB";

/// Every emitted deposit was read back with `getTransaction` at `finalized` commitment (a block
/// with a full lockout of 32 confirmations), so the stream always says 32.
pub const CONFIRMATIONS: u32 = 32;
/// `getSignaturesForAddress` page size (the RPC maximum).
pub const SIG_PAGE: usize = 1000;
/// `log_index = outer × IX_STRIDE (+ inner + 1)`.
pub const IX_STRIDE: i64 = 1000;
/// Default pacing between calls: public endpoints allow a few requests per second.
pub const PUBLIC_PACE: Duration = Duration::from_millis(250);
/// Default pacing on a Helius RPC URL (paid plans allow 50–200 req/s; one indexer task stays ≤ 40).
pub const HELIUS_PACE: Duration = Duration::from_millis(25);

const BASE58: &[u8] = b"123456789ABCDEFGHJKLMNPQRSTUVWXYZabcdefghijkmnopqrstuvwxyz";

/// The SPL allowlist (mint → symbol, decimals). Anything else is ignored.
pub fn token_by_mint(mint: &str) -> Option<(&'static str, u32)> {
    match mint {
        USDC_MINT => Some(("USDC", 6)),
        USDT_MINT => Some(("USDT", 6)),
        _ => None,
    }
}

/// Associated token account of `owner` for `mint` (PDA of [owner, token program, mint]).
pub fn derive_ata(owner: &str, mint: &str) -> Option<String> {
    let owner = Pubkey::from_str(owner).ok()?;
    let mint = Pubkey::from_str(mint).ok()?;
    let token = Pubkey::from_str(TOKEN_PROGRAM).ok()?;
    let ata_prog = Pubkey::from_str(ATA_PROGRAM).ok()?;
    let (pda, _) = Pubkey::try_find_program_address(&[owner.as_ref(), token.as_ref(), mint.as_ref()], &ata_prog)?;
    Some(pda.to_string())
}

pub fn is_valid_pubkey(s: &str) -> bool {
    Pubkey::from_str(s).is_ok()
}

/// A plausible base58 transaction signature (64 bytes ⇒ 86–88 characters). Only a sanity filter
/// for webhook input: the RPC is the real check.
pub fn is_signature(s: &str) -> bool {
    (80..=90).contains(&s.len()) && s.bytes().all(|b| BASE58.contains(&b))
}

// ── client ─────────────────────────────────────────────────────────────────────────────

pub struct Rpc {
    pub http: reqwest::Client,
    pub url: String,
    /// Sleep before every call (`SOL_INDEXER_RPC_PACE_MS`).
    pub pace: Duration,
    /// Calls made by this process (each one is 1 Helius credit).
    pub calls: Calls,
}

#[derive(Default)]
pub struct Calls {
    pub signatures: AtomicU64,
    pub transactions: AtomicU64,
}

impl Rpc {
    pub fn new(http: reqwest::Client, url: String, pace: Duration) -> Self {
        Self { http, url, pace, calls: Calls::default() }
    }

    /// `HELIUS_PACE` for a Helius endpoint, `PUBLIC_PACE` otherwise.
    pub fn default_pace(url: &str) -> Duration {
        if url.contains("helius-rpc.com") {
            HELIUS_PACE
        } else {
            PUBLIC_PACE
        }
    }
}

#[derive(Debug, Clone, PartialEq)]
pub struct SigInfo {
    pub signature: String,
    /// The transaction failed on chain (`err` set): it moved nothing and needs no decoding.
    pub failed: bool,
    /// Unix seconds; absent for very old slots.
    pub block_time: Option<i64>,
}

#[derive(Debug)]
pub enum RpcError {
    /// No usable answer (connection, HTTP status, bad JSON): says nothing about the transaction.
    Transport(anyhow::Error),
    /// The node answered with a JSON-RPC error object.
    Rpc { code: i64, message: String },
}

impl RpcError {
    /// Worth retrying without counting it against the transaction: transport failures and the
    /// "node not ready" answers (block not available -32004, node behind -32005, block status not yet
    /// available -32014, min context slot not reached -32016).
    pub fn is_transient(&self) -> bool {
        match self {
            RpcError::Transport(_) => true,
            RpcError::Rpc { code, .. } => matches!(code, -32004 | -32005 | -32014 | -32016),
        }
    }
}

impl fmt::Display for RpcError {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        match self {
            RpcError::Transport(e) => write!(f, "{e:#}"),
            RpcError::Rpc { code, message } => write!(f, "rpc error {code}: {message}"),
        }
    }
}

impl std::error::Error for RpcError {}

/// reqwest errors print the request URL, and the Helius RPC URL carries the API key.
fn scrub(e: reqwest::Error) -> anyhow::Error {
    anyhow!(e.without_url())
}

impl Rpc {
    /// JSON-RPC call, paced (`pace`, ~4 req/s on public endpoints); a 429 backs off (Retry-After or
    /// 1→2→4 s) up to three times.
    async fn call(&self, method: &str, params: Value) -> Result<Value, RpcError> {
        let body = json!({"jsonrpc": "2.0", "id": 1, "method": method, "params": params});
        let mut attempt = 0u32;
        match method {
            "getSignaturesForAddress" => self.calls.signatures.fetch_add(1, Ordering::Relaxed),
            "getTransaction" => self.calls.transactions.fetch_add(1, Ordering::Relaxed),
            _ => 0,
        };
        loop {
            tokio::time::sleep(self.pace).await;
            let resp = self.http.post(&self.url).json(&body).send().await.map_err(|e| RpcError::Transport(scrub(e).context(method.to_string())))?;
            let status = resp.status();
            if status.as_u16() == 429 && attempt < 3 {
                let wait = resp.headers().get("retry-after").and_then(|h| h.to_str().ok()).and_then(|s| s.parse::<u64>().ok()).unwrap_or(1 << attempt).min(10);
                attempt += 1;
                tokio::time::sleep(Duration::from_secs(wait)).await;
                continue;
            }
            if !status.is_success() {
                return Err(RpcError::Transport(anyhow!("{method}: http {status}")));
            }
            let v: Value = resp.json().await.map_err(|e| RpcError::Transport(scrub(e).context(format!("{method}: bad json"))))?;
            if let Some(err) = v.get("error") {
                return Err(RpcError::Rpc {
                    code: err.get("code").and_then(Value::as_i64).unwrap_or(0),
                    message: format!("{method}: {}", err.get("message").and_then(Value::as_str).unwrap_or("")),
                });
            }
            return Ok(v.get("result").cloned().unwrap_or(Value::Null));
        }
    }

    /// One newest-first page of finalized signatures touching `address`, strictly older than
    /// `before` and strictly newer than `until`.
    pub async fn signatures(&self, address: &str, before: Option<&str>, until: Option<&str>, limit: usize) -> Result<Vec<SigInfo>, RpcError> {
        let mut opts = json!({"limit": limit.clamp(1, SIG_PAGE), "commitment": "finalized"});
        if let Some(b) = before {
            opts["before"] = json!(b);
        }
        if let Some(u) = until {
            opts["until"] = json!(u);
        }
        let r = self.call("getSignaturesForAddress", json!([address, opts])).await?;
        parse_signatures(&r).map_err(|e| RpcError::Transport(anyhow!("getSignaturesForAddress: {e}")))
    }

    /// The transaction at `finalized` commitment; `None` while it is not finalized (or unknown).
    pub async fn transaction(&self, sig: &str) -> Result<Option<Value>, RpcError> {
        let r = self
            .call("getTransaction", json!([sig, {"encoding": "jsonParsed", "commitment": "finalized", "maxSupportedTransactionVersion": 0}]))
            .await?;
        Ok(if r.is_null() { None } else { Some(r) })
    }
}

/// A `getSignaturesForAddress` result. A malformed entry fails the whole page (it is retried)
/// rather than being dropped, so the walk never steps over a signature it did not see.
pub fn parse_signatures(r: &Value) -> Result<Vec<SigInfo>, String> {
    let list = r.as_array().ok_or("result is not an array")?;
    list.iter()
        .map(|s| {
            let signature = s.get("signature").and_then(Value::as_str).ok_or("entry without signature")?;
            Ok(SigInfo {
                signature: signature.to_string(),
                failed: !s.get("err").map(Value::is_null).unwrap_or(true),
                block_time: s.get("blockTime").and_then(Value::as_i64),
            })
        })
        .collect()
}

// ── decoder ────────────────────────────────────────────────────────────────────────────

/// Decode a `getTransaction(jsonParsed)` answer for `sig` into deposits to watched owners:
/// system `transfer` / `transferWithSeed` (SOL) and spl-token `transfer` / `transferChecked` whose
/// destination token account belongs to a watched owner with an allowlisted mint — owner and mint
/// read from the runtime's `meta.postTokenBalances`, never from the instruction alone.
///
/// `Err` means the answer cannot be trusted to be complete (wrong signature, missing fields, an
/// unparseable amount on a transfer to a watched owner): the caller retries it instead of treating
/// it as "no deposit". A transaction that failed on chain decodes to no deposits.
pub fn parse_raw(sig: &str, tx: &Value, watched: &dyn Fn(&str) -> bool) -> Result<Vec<Deposit>, String> {
    let meta = tx.get("meta").filter(|m| m.is_object()).ok_or("no meta")?;
    let message = tx.pointer("/transaction/message").filter(|m| m.is_object()).ok_or("no transaction.message")?;
    match tx.pointer("/transaction/signatures/0").and_then(Value::as_str) {
        Some(s) if s == sig => {}
        other => return Err(format!("answer is for signature {other:?}")),
    }
    match meta.get("err") {
        Some(Value::Null) => {}
        Some(_) => return Ok(Vec::new()),
        None => return Err("meta.err missing".into()),
    }
    let slot = tx.get("slot").and_then(Value::as_u64).ok_or("no slot")?;
    let ts_ms = tx.get("blockTime").and_then(Value::as_i64).unwrap_or(0) * 1000;
    let keys: Vec<&str> = message
        .get("accountKeys")
        .and_then(Value::as_array)
        .ok_or("no accountKeys")?
        .iter()
        .map(|k| k.get("pubkey").and_then(Value::as_str).or_else(|| k.as_str()).ok_or("bad account key"))
        .collect::<Result<_, _>>()?;

    // token account → (owner, mint), from the post-transaction state the runtime reports
    let mut token_accounts: HashMap<&str, (&str, &str)> = HashMap::new();
    for b in meta.get("postTokenBalances").and_then(Value::as_array).into_iter().flatten() {
        let (Some(i), Some(mint)) = (b.get("accountIndex").and_then(Value::as_u64), b.get("mint").and_then(Value::as_str)) else {
            return Err("bad postTokenBalances entry".into());
        };
        let Some(owner) = b.get("owner").and_then(Value::as_str) else { continue };
        let acct = keys.get(i as usize).ok_or("postTokenBalances index out of range")?;
        token_accounts.insert(acct, (owner, mint));
    }

    // every instruction with its on-chain position
    let outer = message.get("instructions").and_then(Value::as_array).ok_or("no instructions")?;
    let mut ixs: Vec<(i64, &Value)> = outer.iter().enumerate().map(|(i, ix)| (i as i64 * IX_STRIDE, ix)).collect();
    let mut groups = HashSet::new();
    for g in meta.get("innerInstructions").and_then(Value::as_array).into_iter().flatten() {
        let idx = g.get("index").and_then(Value::as_u64).ok_or("inner group without index")?;
        if idx as usize >= outer.len() || !groups.insert(idx) {
            return Err(format!("bad inner instruction group index {idx}"));
        }
        let list = g.get("instructions").and_then(Value::as_array).ok_or("inner group without instructions")?;
        if list.len() as i64 >= IX_STRIDE {
            return Err(format!("{} inner instructions under outer {idx}", list.len()));
        }
        ixs.extend(list.iter().enumerate().map(|(j, ix)| (idx as i64 * IX_STRIDE + j as i64 + 1, ix)));
    }
    ixs.sort_by_key(|(pos, _)| *pos);

    let mut out = Vec::new();
    for (log_index, ix) in ixs {
        let program = ix.get("programId").and_then(Value::as_str).unwrap_or("");
        let Some(parsed) = ix.get("parsed").filter(|p| p.is_object()) else { continue };
        let ty = parsed.get("type").and_then(Value::as_str).unwrap_or("");
        let info = parsed.get("info").unwrap_or(&Value::Null);
        let text = |k: &str| info.get(k).and_then(Value::as_str);
        let deposit = |asset: &str, contract: &str, to: &str, from: &str, amount: u64, decimals: u32| Deposit {
            asset: asset.into(),
            contract: contract.into(),
            txid: sig.to_string(),
            log_index,
            block: slot,
            to: to.into(),
            from: from.into(),
            amount_raw: amount.to_string(),
            decimals,
            confirmations: CONFIRMATIONS,
            block_ts_ms: ts_ms,
        };
        match (program, ty) {
            (SYSTEM_PROGRAM, "transfer" | "transferWithSeed") => {
                let to = text("destination").ok_or_else(|| format!("system {ty} without destination at {log_index}"))?;
                if !watched(to) {
                    continue;
                }
                let lamports = info.get("lamports").and_then(base_units).ok_or_else(|| format!("system {ty}: bad lamports at {log_index}"))?;
                if lamports > 0 {
                    out.push(deposit("SOL", "", to, text("source").unwrap_or(""), lamports, 9));
                }
            }
            (TOKEN_PROGRAM, "transfer" | "transferChecked") => {
                let dest = text("destination").ok_or_else(|| format!("spl-token {ty} without destination at {log_index}"))?;
                let Some(&(owner, mint)) = token_accounts.get(dest) else { continue };
                if !watched(owner) {
                    continue;
                }
                let Some((symbol, decimals)) = token_by_mint(mint) else { continue };
                let raw = if ty == "transfer" { info.get("amount") } else { info.pointer("/tokenAmount/amount") };
                let amount = raw.and_then(base_units).ok_or_else(|| format!("spl-token {ty}: bad amount at {log_index}"))?;
                if ty == "transferChecked" && text("mint") != Some(mint) {
                    return Err(format!("transferChecked mint differs from the destination account's at {log_index}"));
                }
                if amount > 0 {
                    let from = text("authority").or_else(|| text("multisigAuthority")).or_else(|| text("source")).unwrap_or("");
                    out.push(deposit(symbol, mint, owner, from, amount, decimals));
                }
            }
            _ => {}
        }
    }
    Ok(out)
}

#[cfg(test)]
mod tests {
    use super::*;

    const WATCHED: &str = "WatchedAddr1111111111111111111111111111111";
    const FIXTURE_SIG: &str = "5rpcFixtureSig1111111111111111111111111111111111111111111111111111111111111111111111";

    fn fixture() -> Value {
        serde_json::from_str(include_str!("../tests/fixtures/rpc_transaction.json")).unwrap()
    }

    fn watched_only(a: &str) -> bool {
        a == WATCHED
    }

    /// The canonical mainnet mints (Circle USDC, Tether USDT). A wrong mint is still a valid
    /// pubkey, so nothing else catches a typo here: every USDC deposit would be ignored.
    #[test]
    fn pins_the_canonical_mints() {
        assert_eq!(USDC_MINT, "EPjFWdd5AufqSSqeM2qN1xzybapC8G4wEGGkZwyTDt1v");
        assert_eq!(USDT_MINT, "Es9vMFrzaCERmJfrF4H2FYD4KCoNkY11McCe8BenwNYB");
        assert!(is_valid_pubkey(USDC_MINT) && is_valid_pubkey(USDT_MINT));
        assert_eq!(token_by_mint("EPjFWdd5AufqSSqeM2qN1xzybapC8G4wEGGkZwyTDt1v"), Some(("USDC", 6)));
        assert_eq!(token_by_mint("EPjFWdd5AufqSSqeM3o8ehrncRQdVppgfQAHc2sKeaiA"), None);
    }

    #[test]
    fn derives_known_usdc_ata() {
        let ata = derive_ata("9WzDXwBbmkg8ZTbNMqUxvQRAyrZzDsGYdLVL9zYtAWWM", USDC_MINT).unwrap();
        assert!(is_valid_pubkey(&ata));
        // PDA must be off-curve
        assert!(!Pubkey::from_str(&ata).unwrap().is_on_curve());
        assert_eq!(ata, derive_ata("9WzDXwBbmkg8ZTbNMqUxvQRAyrZzDsGYdLVL9zYtAWWM", USDC_MINT).unwrap());
        assert!(derive_ata("not-a-pubkey", USDC_MINT).is_none());
    }

    #[test]
    fn log_index_is_the_instruction_position() {
        let d = parse_raw(FIXTURE_SIG, &fixture(), &watched_only).unwrap();
        let got: Vec<(&str, i64, &str)> = d.iter().map(|d| (d.asset.as_str(), d.log_index, d.amount_raw.as_str())).collect();
        assert_eq!(
            got,
            vec![
                ("SOL", 2000, "250000000"), // outer 2: system transfer
                ("USDC", 4000, "7000000"),  // outer 4: transferChecked into the watched USDC ATA
                ("SOL", 5001, "10000000"),  // outer 5, inner 0: CPI system transfer
                ("USDT", 5002, "3000000"),  // outer 5, inner 1: CPI token transfer into the USDT ATA
            ]
        );
        for x in &d {
            assert_eq!(x.to, WATCHED);
            assert_eq!(x.txid, FIXTURE_SIG);
            assert_eq!(x.block, 260000000);
            assert_eq!(x.block_ts_ms, 1700100000000);
            assert_eq!(x.confirmations, 32);
        }
        assert_eq!(d[1].contract, USDC_MINT);
        assert_eq!(d[1].decimals, 6);
        assert_eq!(d[1].from, "SenderAddr111111111111111111111111111111111");
        assert_eq!(d[3].contract, USDT_MINT);
        // a fake-mint token transfer to the watched owner (outer 5, inner 2) is not a deposit
        assert!(d.iter().all(|x| x.log_index != 5003));
    }

    /// The old numbering counted recognised transfers, so a change elsewhere in the transaction
    /// (or in what the parser recognises) moved the index of a deposit and payments saw a new
    /// deposit. Positions do not move.
    #[test]
    fn log_index_ignores_other_instructions() {
        let base = parse_raw(FIXTURE_SIG, &fixture(), &watched_only).unwrap();
        let mut tx = fixture();
        // the ATA create's inner createAccount becomes a system transfer to someone else
        let inner = tx.pointer_mut("/meta/innerInstructions/0/instructions/1").unwrap();
        *inner = json!({"program": "system", "programId": SYSTEM_PROGRAM, "parsed": {"type": "transfer", "info": {"source": "SenderAddr111111111111111111111111111111111", "destination": "OtherAddr11111111111111111111111111111111111", "lamports": 2039280}}, "stackHeight": 2});
        // and the first compute-budget instruction becomes an unrelated parsed memo
        let first = tx.pointer_mut("/transaction/message/instructions/0").unwrap();
        *first = json!({"program": "spl-memo", "programId": "MemoSq4gqABAXKb96qnH8TysNcWxMyWCqXgDLGmfcHr", "parsed": "hello"});
        assert_eq!(parse_raw(FIXTURE_SIG, &tx, &watched_only).unwrap(), base);
    }

    #[test]
    fn real_mainnet_sol_transfer() {
        // 1000 lamports to 9WzD… after two ComputeBudget instructions (public mainnet tx, slot 449215505)
        let tx: Value = serde_json::from_str(include_str!("../tests/fixtures/rpc_mainnet_sol_transfer.json")).unwrap();
        let sig = "2uYh7WbRvzx5U58dqepmHZ1YCuGanxamwZeiBqzvBejWz6XcZKbAa6Y5YNcovqDXfv8FEmeoQSVGCuRCW2vsowUc";
        assert!(is_signature(sig));
        let d = parse_raw(sig, &tx, &|a| a == "9WzDXwBbmkg8ZTbNMqUxvQRAyrZzDsGYdLVL9zYtAWWM").unwrap();
        assert_eq!(d.len(), 1);
        assert_eq!((d[0].asset.as_str(), d[0].log_index, d[0].amount_raw.as_str()), ("SOL", 2000, "1000"));
        assert_eq!(d[0].from, "CRuhry31wZSyEndLAY61fRDnU7LKZB6kjGig8DNK1GmA");
        assert_eq!((d[0].block, d[0].block_ts_ms), (449215505, 1790036551000));
    }

    #[test]
    fn failed_or_foreign_or_broken_answers() {
        // failed on chain → no deposit (and not an error)
        let mut tx = fixture();
        tx["meta"]["err"] = json!({"InstructionError": [4, {"Custom": 1}]});
        assert_eq!(parse_raw(FIXTURE_SIG, &tx, &watched_only).unwrap(), vec![]);
        // the node answered for another signature
        assert!(parse_raw("5otherSig", &fixture(), &watched_only).is_err());
        // incomplete answers are errors (retried), never "no deposit"
        for ptr in ["/meta", "/meta/err", "/transaction/message/accountKeys", "/slot"] {
            let mut tx = fixture();
            let (parent, key) = ptr.rsplit_once('/').unwrap();
            let target = if parent.is_empty() { &mut tx } else { tx.pointer_mut(parent).unwrap() };
            target.as_object_mut().unwrap().remove(key);
            assert!(parse_raw(FIXTURE_SIG, &tx, &watched_only).is_err(), "{ptr}");
        }
        // an unparseable amount on a transfer to a watched owner is an error, not a skip
        let mut tx = fixture();
        tx["transaction"]["message"]["instructions"][4]["parsed"]["info"]["tokenAmount"]["amount"] = json!("7e6");
        assert!(parse_raw(FIXTURE_SIG, &tx, &watched_only).is_err());
        // nobody watched → nothing, and the same answer is fine
        assert_eq!(parse_raw(FIXTURE_SIG, &fixture(), &|_| false).unwrap(), vec![]);
    }

    #[test]
    fn signature_pages() {
        let page = json!([
            {"signature": "sigA", "err": null, "blockTime": 1700000000, "confirmationStatus": "finalized"},
            {"signature": "sigB", "err": {"InstructionError": [0, "Custom"]}, "blockTime": null},
        ]);
        assert_eq!(
            parse_signatures(&page).unwrap(),
            vec![
                SigInfo { signature: "sigA".into(), failed: false, block_time: Some(1700000000) },
                SigInfo { signature: "sigB".into(), failed: true, block_time: None },
            ]
        );
        assert!(parse_signatures(&json!([{"err": null}])).is_err());
        assert!(parse_signatures(&json!({"value": []})).is_err());
        assert!(!is_signature("5fixtureSig0000"));
        assert!(!is_signature(&"1".repeat(200)));
    }
}
