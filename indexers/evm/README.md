# evm-indexer

Deposit indexer for EVM chains (Rust). One binary, one instance per chain; `EVM_CHAIN` picks the
port and the stream `<chain>:deposits:<tenant>`:

| `EVM_CHAIN` | chain id | port | native | default tokens | native mode | poll | window | range |
|---|---|---|---|---|---|---|---|---|
| `ethereum` | 1 | 21043 | ETH | USDT | blocks | 12 s | 600 (2 h) | 50 |
| `bsc` | 56 | 21044 | BNB | USDT (18 dec.) | balances | 3 s | 8 000 (1 h) | 100 |
| `polygon` | 137 | 21045 | POL | USDT | balances | 4 s | 1 800 (1 h) | 100 |
| `base` | 8453 | 21046 | ETH | USDT (bridged) | balances | 12 s | 1 800 (1 h) | 200 |
| `arbitrum` | 42161 | 21047 | ETH | USDT | balances | 12 s | 14 400 (1 h) | 500 |
| `optimism` | 10 | 21048 | ETH | USDT (bridged) | balances | 12 s | 1 800 (1 h) | 200 |

A copy of `services/tron-indexer` with the TRON specifics replaced: the multi-tenant matcher, the
HTTP registry API and the stream message are the same, so payments (`internal/app/indexer.go`) and
the api (`src/engine/indexer.client.ts`) talk to it exactly as to the TRON indexer. Detection
only: it never holds keys, never credits.

## How it works

- **Head.** Each poll (`EVM_POLL_MS`) asks for one header: the `finalized` block (default), the
  `safe` block, or `latest` minus N (`EVM_FINALITY=N`). Everything below it is final.
- **Ranges.** The follower reads `[cursor+1, min(head, cursor+EVM_MAX_RANGE)]`:
  - tokens: ONE `eth_getLogs` for all `EVM_TOKENS` contracts with topic0 = `Transfer(address,address,uint256)`
    (a range the node refuses as too large is halved until served; a refused single block fails
    over to the next endpoint). The answer is **proved complete** before it is used: a node behind
    the range's end (a lagging member of a load-balanced pool, or the failover endpoint) answers
    with the logs it has and no error. An answer is complete up to the last block it returned a log
    for; each block after that is settled by its header's `logsBloom` (no bit for our contract and
    the Transfer topic → no such log) or, when the bloom cannot rule it out, by `eth_getLogs` with
    that `blockHash` (EIP-234), which a node without the block refuses instead of answering empty.
    Every returned log must also be in its block's bloom. USDT moves in every block on both chains
    (300 of 300 BSC and 100 of 100 Ethereum blocks, 2026-09-30), so this costs no extra call;
  - native in blocks mode (`EVM_NATIVE_MODE=blocks`, the Ethereum default):
    `eth_getBlockByNumber(n, true)` for every block, fetched `EVM_FETCH_CONCURRENCY` at a time and
    handled strictly in block order. A candidate is any transaction (any type) with a recipient and
    a value above zero. In balances mode (every other chain's default) the follower reads no block
    for native (headers only where the logs' completeness proof or a token match needs one): see below.
- **Match.** Recipients are looked up in the in-memory watched set (all tenants, owner bitmask).
  A matched native transfer needs `eth_getTransactionReceipt` with status `0x1` (a reverted
  transaction moves nothing); token logs only exist for successful transactions. Zero-value
  Transfers are ignored (address poisoning).
- **Deliver.** Deposits go to each owning tenant's stream in block order; the cursor
  (`evm:<chain>:cursor` in Dragonfly) is saved only after every emit of the range succeeded. A
  failed emit or cursor save keeps the range already read and retries it on the next poll — never
  dropped, never re-read.
- **Consistency checks.** The blocks of a range must link by `parentHash` (and to the previous
  range), every log's block hash must be the block's, every receipt must be in the block the
  transaction was read in. A mismatch (two nodes on different forks) fails the read; it is retried
  after the poll interval doubled per consecutive failure (at most 5 min), so a range that keeps
  failing does not re-fetch up to `EVM_MAX_RANGE` blocks every poll.
- **Reorg below the followed head** (possible with `EVM_FINALITY=safe` or N, or after a node served
  a minority fork): when a range's first block does not build on the last block delivered and the
  node no longer has that block, the follower finds the newest block it read that the node still
  has (binary search over the hashes the window keeps), goes back to it, forgets the window above
  it, saves the cursor there and reads on. Deposits already emitted from the orphaned blocks cannot
  be taken back: an ERROR line names the block range for the ledger to be checked, and one ERROR
  line per transfer to a watched address read from them. A back-filled transfer of an orphaned
  block is dropped. If the node still has our block, the range came from a node on another fork:
  nothing is rewound, the read is retried.
- **A transfer back under another log index.** When the chain includes an orphaned transaction
  again, its USDT Transfer can get another log index, so the rewind (or a boot rewind over blocks
  that changed while the process was down) emits it under a new stream identity. Payments holds an
  EVM transfer with the txid, recipient and amount of one it has but another log index as a twin
  (IGNORED + alert), never a second credit; the REORG line says so. The indexer remembers the
  transfers to watched addresses of the blocks a reorg rewind forgot (for as long as the window
  reaches back to them) and logs an ERROR for each one it emits again under another log index
  (`re-emitting transfer …`, naming both indexes); back under the same one it is an info line (the
  consumer dedupes it). A boot rewind cannot tell: the previous run's reads died with it.
  `EVM_FINALITY=finalized` (the default) never reorgs.
- **First boot** starts at the final head (`EVM_START_BLOCK` overrides when there is no saved
  cursor). A **restart** cold-loads every tenant's addresses (and service wallets, with
  `TENANT_<id>_SERVICE_SQL`), then resumes `EVM_BOOT_REWIND` blocks
  (default: the window) before the saved cursor: the previous run's window died with it, and with
  it the transfers it had read to addresses that were not watched yet (an address that both the
  api ping and the payments push missed reaches the indexer only with the next reload). Read
  again, they match; the consumer dedupes the deposits emitted twice. The saved cursor never drops
  below the one the process booted from, so a restart during that catch-up does not rewind further.
  A follower restarted inside the process (a panic) keeps the window and resumes after the lower of
  the saved cursor and the last block it delivered: during the boot rewind (or a reorg rewind below
  the boot cursor) the saved cursor lies above the blocks still to be read again, and none of them
  is skipped. Its first range must build on that block as the window has it, so a reorg while it
  was down is found and rewound.

### Native deposits from balances (`EVM_NATIVE_MODE=balances`, the default but on Ethereum)

BSC makes a block every 0.45 s: reading each one for native BNB was ≈ 192 000 calls a day, the
bulk of the bill. Balances mode reads the watched deposit addresses instead (`src/balances.rs`):

- **Round.** Every `EVM_BALANCE_SCAN_SECS` (30 s) the native balance of every deposit address
  (the deposits group of every tenant; service wallets are left out, payments ignores transfers
  to them) is read at the followed head B (`finalized`, the follower's own head poll, no extra
  call): one `eth_call` per `EVM_BALANCE_BATCH` (10 000) addresses, all at block number B, run
  `EVM_FETCH_CONCURRENCY` at a time. The call runs a 51-byte **balance reader** installed by a
  `stateOverride` (never deployed; `src/reader.rs`): the calldata is the addresses packed 20 bytes
  each, the answer the block number it ran at and one 32-byte balance per address. Multicall3
  (`aggregate3` of `getEthBalance`) would cost 256 bytes of calldata and ≈ 5 000 gas per address,
  so a 10 000-batch would be a 2.5 MB request at the 50M `eth_call` gas cap; the reader is 20
  bytes and ≈ 2 700 gas (a cold BALANCE) per address: 200 kB and ≈ 30M gas for 10 000. Every
  answer is checked (length, block): a node that ignores the override answers `0x` and the call
  fails over. A batch a node refuses (out of gas under a lower cap, request or answer too big) is
  halved, and the smaller size kept.
- **Baseline.** Each address keeps (balance, block) up to which its deposits are accounted. Where
  the balance at B differs, the block(s) of the change are found by bisecting
  `eth_getBalance(addr, n)` over (A, B] (≈ log2 of the blocks since the last round: 7 calls at
  30 s); each such block is read with its transactions and every successful top-level
  transaction to the address with a value is a deposit, emitted exactly as in blocks mode (txid,
  `log_index` -1, block, `block_ts_ms`), so payments dedups it the same way. Two deposits, a
  deposit and a sweep in one interval: every block where the balance moved is found and read.
  The address's own transactions in those blocks (a sweep, the fee of a USDT sweep) are
  accounted from their receipts (value + gasUsed × effectiveGasPrice, + `l1Fee` on Base and
  Optimism). A gas top-up from the gas wallet is a top-level transfer and is emitted as before
  (payments ignores a deposit from our own address).
- **Internal transfers.** An increase that the block's top-level transactions do not explain
  (BNB sent by a contract) is **not emitted**: an ERROR line `BALANCE ALERT … credit by hand`
  with the address, the amount and the block, the minute line's `bal_alerts`, and `/status` →
  `balances.alerts` (the last 50) / `alerts_total`. The operator checks the address on an
  explorer and credits by hand.
- **Exactly once, safely.** Only final blocks (B is the followed head). A baseline moves to B
  only after every deposit found below it was emitted: an RPC error while locating, a failed
  emit or a spent round budget (3 000 calls) leaves it where it was, and the next round looks
  again over the longer interval (payments dedups a re-emit). A round whose balance read fails
  changes nothing and is retried after the interval doubled per failure (at most 5 min).
- **No state.** When the node no longer keeps the state of a block inside the interval
  (`missing trie node`, publicnode's "Archive requests require a personal token"), the other
  endpoints are asked first; if none has it, the interval's blocks are read whole (at most 1 000
  blocks, shared by every address in the round); a longer interval is an alert (`not_located`).
  publicnode serves the finalized head but no older state (2026-10-07), so there every changed
  address costs its interval's blocks: production needs an endpoint that keeps recent state
  (QuickNode; check with `LIVE_BSC_RPC=<url> cargo test --test live_rpc live_bsc_balances -- --ignored --nocapture`).
- **Newly watched addresses** (`/watch`, a reload, a cold load) are read in the next round; a
  first read of zero is the baseline. A first read above zero is searched back from
  B − `EVM_RECENT_BLOCKS` (8 000 blocks ≈ 1 h), so a deposit made before the address was watched
  is still emitted; a balance already there at the window's start is the baseline (dust, an old
  deposit), as blocks mode does not search before its window either. Without state there, it is
  searched back 100 blocks only (or not at all on a node without any history).
- **Restart.** The baselines persist in the indexer's Dragonfly: `evm:<chain>:bal:block` (the
  last round) and the hash `evm:<chain>:bal`, holding only the addresses whose balance is not
  zero (`<hex wei>`) or whose baseline lags the round (`<hex wei>@<block>`); each round writes
  what it changed with the round block in one MULTI/EXEC. A restart neither re-emits nor
  re-alerts. An address not stored (zero then, or not watched then) is searched back from the
  saved round or the window, whichever is older, so a deposit made while the indexer was down
  is emitted; when that block has no state any more, it is an alert.
- **What it cannot see:** a deposit exactly cancelled within one round by an outgoing transfer of
  the same address (deposit addresses only send sweeps of deposits already credited, later).
- **Health.** `/health` turns 503 when no balance round succeeded for 5 × `EVM_BALANCE_SCAN_SECS`
  (at least 60 s). A BNB deposit is seen up to one interval after finality (blocks mode: one poll).

### Polygon, Base, Arbitrum, Optimism

- **Native mode: balances.** 43 200 blocks a day on Polygon, Base and Optimism and 345 600 on
  Arbitrum make every-block reads the bill, as on BSC, and their blocks are large; balances cost
  one `eth_call` per 10 000 addresses per round. It is also the more robust mode on a rollup: ETH
  bridged from L1 usually reaches the address from a contract (an internal transfer), which
  blocks mode never sees and balances mode raises as a `BALANCE ALERT`. It needs `eth_call` with a
  state override (Bor, op-geth and Nitro have it) and recent state for the bisection; check an
  endpoint with the live test before production. `EVM_NATIVE_MODE=blocks` switches back.
- **Fees.** On Base and Optimism the sender also pays an L1 data fee: the receipt's `l1Fee` is
  accounted with the gas. Arbitrum counts its L1 cost in `gasUsed`.
- **Finality.** `finalized` stays the default everywhere. On the rollups it follows L1: an L2
  block is final once the L1 block holding its batch is, ≈ 15–20 min behind the tip, and the head
  jumps once per L1 epoch (6.4 min; ≈ 190 blocks on Base / Optimism, ≈ 1 500 on Arbitrum), hence
  the 12 s poll and the 1 200 s `EVM_HEALTH_STALE_SECS` default, as on Ethereum. `EVM_FINALITY=N`
  (latest − N) trades that for the sequencer's word: a block can then be reorged if the sequencer
  fails before posting it (the reorg rewind covers it as on the other chains). Polygon's
  `finalized` follows its milestones, seconds behind the tip.
- **Tokens.** The defaults track USDT, as on Ethereum (addresses in Environment): on Polygon and
  Arbitrum the Tether token now upgraded to USDT0 at the same address; on Base and Optimism the L1
  USDT through the standard bridge, not issued by Tether (Optimism also has USDT0 at
  `0x01bFF41798a0BcF287b996046Ca68b395DbC1071`, not tracked by default). USDC (Circle's native
  one, not USDC.e) is in the contract table for every chain but BSC: add it with
  `EVM_TOKENS=USDT:…:6,USDC:<address>:6`. Checked against Circle's list, the USDT0 deployments
  and the explorers (2026-10-09).
- **Log proof.** A block after the range's last returned log costs a header (see Ranges). USDT on
  Base and Optimism does not move in every block, so a quiet range costs up to `EVM_MAX_RANGE`
  headers; tracking USDC too, which moves in nearly every block, makes the tail short again.
- **Public RPC.** Without `EVM_RPC_URLS` the instance uses publicnode, then the chain's own public
  endpoint (polygon-rpc.com, mainnet.base.org, arb1.arbitrum.io, mainnet.optimism.io): rate
  limited, for a dev box only.

### Recent window instead of rescans

The follower keeps every candidate transfer (native value transactions and token Transfer logs)
of the last `EVM_RECENT_BLOCKS` blocks it read in memory. An address that becomes watched later —
a `/watch` or `/watch/bulk` push, a reload that finds it, a tenant whose database was down at boot
— is matched against this window and its deposits emitted (receipt check for native ones), with
no RPC rescan. The follower inserts a range and matches it under the same lock the back-fill
scans with, so nothing slips between the two.

A back-filled transfer is retried (1 s … 60 s) until it is delivered; meanwhile the saved cursor
is held below its block, so a crash re-reads that block after the restart instead of losing it.
While a tenant has not loaded its addresses (its database was down at boot; it is retried every
5 … 60 s), the saved cursor stays at the boot cursor and the follower reads on from where it
resumed at boot (the boot rewind's first block) only as far as the window reaches back, so the
tenant's first load still finds everything this process read, the boot rewind included, in the
window. With the default `EVM_BOOT_REWIND` (= the window) that means it holds at the boot cursor
until every tenant has loaded; `/health` says why once that hold outlasts `EVM_HEALTH_STALE_SECS`.
Memory is bounded: the oldest blocks are dropped (BSC ≈ 25 native candidates + the USDT logs per
block). In balances mode the window holds the token transfers only; a newly watched address's
native deposits are found by its first balance round (look-back above).

The reload (`INDEXER_RELOAD_INTERVAL_MS`) is the last backstop for an address the api ping and the
payments push both missed, and it back-fills from the window: it runs at least twice per window
span, whatever is configured. BSC: 8000 blocks × 0.45 s = 1 h, so it reloads every 30 min;
Ethereum: 600 × 12 s = 2 h, hourly. Once the window is full and both its oldest and its newest
block have a timestamp, its span is measured from them, so faster blocks shorten the reload with it
(`/status` → `window.span_secs`, `reload_every_secs`); otherwise (`EVM_NATIVE=false` stamps only
some blocks) the nominal span is used. Each reload runs every tenant's query against its database,
so it never runs more often than every 5 min, whatever the window measures or the interval says (a
shorter `INDEXER_RELOAD_INTERVAL_MS` is raised to it, with a warning at boot, as is a window
shorter than twice that).

### RPC endpoints

`EVM_RPC_URLS` is a preference list. A transport error, a timeout, a 5xx, a 429 (`Retry-After`
honoured) or a JSON-RPC rate-limit error cools the endpoint down (2 s, doubling per failure, at
most 2 min) and the call moves to the next one; once the cooldown is over the preferred endpoint is
used again. Every endpoint must answer `eth_chainId` with the chain's id before it is used; one
that serves another chain refuses the start (or, found later, is never used). The URLs carry the
QuickNode key in the path: only `scheme://host` is ever logged or shown in `/status`.
`bsc-dataseed.bnbchain.org` refuses every `eth_getLogs` ("limit exceeded", even for one block);
do not list it here.

## Cost (QuickNode bills per call: 20 credits, `eth_getLogs` 80)

Per poll one head call; per non-empty range one `eth_getLogs`; in blocks mode per block one
`eth_getBlockByNumber` and per native match one receipt. In balances mode per round one
`eth_call` per `EVM_BALANCE_BATCH` addresses, and per changed address ≈ log2(blocks per round)
`eth_getBalance` + one block + its receipts. A line at info once a minute gives blocks, logs,
matches, emitted, calls per method (`balance_calls` = `eth_call`, `bisect_calls` =
`eth_getBalance`, `rounds`, `bal_alerts`), an estimate of the credits and the lag.

| per day, defaults | head polls | `eth_getLogs` | native | ≈ credits |
|---|---|---|---|---|
| ethereum, blocks mode (12 s blocks, finalized moves per 32-block epoch, poll 12 s) | 7 200 × 20 | ≈ 225 × 80 | 7 200 blocks × 20 | ≈ 0.31 M |
| bsc, blocks mode (0.45 s blocks as measured 2026-09-30, poll 3 s) | 28 800 × 20 | 28 800 × 80 | 192 000 blocks × 20 | ≈ 6.7 M (200 M a month) |
| bsc, balances mode, 200 000 addresses, 30 s rounds, poll 3 s | 28 800 × 20 | 28 800 × 80 | 2 880 rounds × 20 `eth_call` × 20 | ≈ 4.0 M (121 M a month) |
| the same with `EVM_POLL_MS=15000` | 5 760 × 20 | 5 760 × 80 | 2 880 × 20 × 20 | ≈ 1.7 M (52 M a month) |

The native part alone, per month (30 days):

| | calls a round | ≈ credits a month |
|---|---|---|
| blocks mode (every block) | — | 115 M |
| balances, 200 000 addresses, 30 s | 20 | 35 M |
| balances, 200 000 addresses, 60 s | 20 | 17 M |
| balances, 100 000 addresses, 30 s | 10 | 17 M |
| + each deposit (≈ 7 `eth_getBalance`, one block, one receipt) | | ≈ 200 credits |
| + each USDT sweep of a deposit address (gas top-up and fee: two blocks) | | ≈ 300 credits |

The first round after switching to balances mode reads every address with a balance (dust) back
over the window once: one `eth_getBalance` each, spread over rounds by the 3 000-call budget. A
10 000-address `eth_call` took 4–5 s on publicnode (2026-10-07), so 20 run 8 at a time take
≈ 15 s of the 30 s round.

A restart reads the window again (`EVM_BOOT_REWIND`): BSC 8000 blocks ≈ 0.17 M credits and a
minute or two of catch-up, Ethereum 600 blocks ≈ 13 k. The completeness proof of `eth_getLogs`
costs one `eth_getLogs` by block hash only for a block after the last returned log whose bloom
cannot rule out a Transfer (none with the default USDT tables in practice). A range that keeps
failing is retried at most every 5 min.

In balances mode the follower's head poll and `eth_getLogs` (tokens) are what is left on BSC: a
longer `EVM_POLL_MS` (e.g. 15000) cuts them five-fold, at the price of USDT deposits seen up to
15 s later. `EVM_NATIVE=false` drops native detection altogether.

## Environment

| variable | default | |
|---|---|---|
| `EVM_CHAIN` | — (required) | `ethereum`, `bsc`, `polygon`, `base`, `arbitrum` or `optimism`: the stream `network`, the default SQL, stream, port, tokens (table at the top) |
| `EVM_RPC_URLS` | public nodes | comma list, first preferred |
| `EVM_RPS` | unset | request rate cap across endpoints |
| `EVM_TOKENS` | USDT: ethereum `USDT:0xdAC17F958D2ee523a2206206994597C13D831ec7:6`, bsc `USDT:0x55d398326f99059fF775485246999027B3197955:18`, polygon `USDT:0xc2132D05D31c914a87C6611C10748AEb04B58e8F:6`, base `USDT:0xfde4C96c8593536E31F229EA8f37b2ADa2699bb2:6`, arbitrum `USDT:0xFd086bC7CD5C481DCC9C85ebE478A1C0b69FCbb9:6`, optimism `USDT:0x94b008aA00579c1307B0EF2c499aD98a8ce58e58:6` | `SYMBOL:0xCONTRACT:DECIMALS` list; a known contract (USDT, USDC per chain) with another symbol or decimals refuses to start |
| `EVM_FINALITY` | `finalized` | `finalized`, `safe` or N ≥ 1 (latest − N) |
| `EVM_NATIVE` | `true` | index ETH / BNB / POL transfers |
| `EVM_NATIVE_MODE` | ethereum `blocks`, every other chain `balances` | `blocks`: every block with its transactions; `balances`: the deposit addresses' balances each round, bisection where one changed |
| `EVM_BALANCE_SCAN_SECS` | 30 | balances mode: one round per interval (1..=3600) |
| `EVM_BALANCE_BATCH` | 10000 | balances mode: addresses per `eth_call` (1..=15000; ≈ 2 700 gas each under the node's 50M `eth_call` cap; a refused batch is halved) |
| `EVM_POLL_MS` | per chain (table at the top) | |
| `EVM_MAX_RANGE` | per chain | blocks per range (one `eth_getLogs`) |
| `EVM_FETCH_CONCURRENCY` | 8 | blocks fetched at once |
| `EVM_RECENT_BLOCKS` | per chain | back-fill window |
| `EVM_BOOT_REWIND` | = `EVM_RECENT_BLOCKS` | blocks read again before the saved cursor after a process restart; 0 disables |
| `EVM_START_BLOCK` | the final head | first boot only (no saved cursor) |
| `EVM_HEALTH_STALE_SECS` | 1200 (ethereum, base, arbitrum, optimism with a tag), else 180 | |
| `EVM_INDEXER_PORT` | 21043 … 21048 (table at the top) | |
| `DRAGONFLY_URL` (`EVM_DRAGONFLY_URL` wins) | `redis://127.0.0.1:21011` | the indexer's own: cursor, balance baselines, streams |
| `INDEXER_ADMIN_TOKEN` (`EVM_INDEXER_ADMIN_TOKEN` wins) | unset | registry guard, every route and tenant; unset = loopback only (and project tokens) |
| `INDEXER_RELOAD_INTERVAL_MS` (`EVM_RELOAD_INTERVAL_MS` wins) | 3600000 | tenant SQL re-run, at most half the window span (bsc: 30 min), never below 5 min; 0 disables |
| `TENANT_IDS`, `TENANT_<id>_NAME` / `_DATABASE_URL` / `_SQL` / `_STREAM` | — | as the TRON indexer; `EVM_TENANT_*` wins. SQL default `SELECT address FROM deposit_address WHERE network='<chain>' AND status='ACTIVE'`, stream default `<chain>:deposits:<name>`; a stream named after another network refuses to start |
| `TENANT_<id>_SERVICE_SQL` (`EVM_` form wins) | unset = none | the project's service wallets, read from the tenant's database at boot (right after the deposits SQL; when that fails, with its retry a few seconds later) and at every reload (periodic and `/reload`). Rows `(type text, address text)`: type `treasury` / `hotwallet` / `gaswallet` in any case, the address in any case as `/watch` takes it; other types and unparsable addresses are skipped and counted in one log line. Merged (never removed) into the tenant's service groups exactly as a `POST /watch` push of them: the same back-fill from the window, `/watch/count` counts them, balances mode leaves them out as before. A failure is a warning and changes nothing else (the deposit load, `loaded`, the cursor). The hub sets `SELECT "type", address FROM service_wallet WHERE network='<chain>'` |
| `TENANT_<id>_TOKEN_SHA256` (`EVM_` form wins) | unset | sha256 of the project's token, 64 lower-case hex digits (anything else, or two tenants with one hash, refuses to start): that token may use the `/watch` routes of this tenant only (Registry API) |
| `HUB_DEPOSITS_STREAM` (`EVM_` form wins) | unset = off | every deposit is also written there (e.g. `hub:deposits`), same fields, same MULTI/EXEC as the tenant's stream; may not be a tenant's stream |
| `HUB_DEPOSITS_MAXLEN` (`EVM_` form wins) | 1000000 | `XADD … MAXLEN ~ n` on the hub stream (the tenant streams are never trimmed) |
| `RUST_LOG` | `info,evm_indexer=debug` | |

Locally `.env` and `../../.env` are loaded without overriding the process environment and without
the TRON indexer's `TENANT_IDS` / `TENANT_<n>_SQL` / `TENANT_<n>_SERVICE_SQL` / `TENANT_<n>_STREAM` /
`TENANT_<n>_TOKEN_SHA256` (use `EVM_TENANT_*` there).
`.env.example` lists the block.

## Stream message

The tron-indexer fields: `tenant, network, asset, contract ("" for native, else EIP-55), txid (0x +
64 lower-case hex), log_index (-1 for native, else the log's index in its block), block, to, from
(EIP-55), amount_raw (decimal uint256 string, may exceed 2^64), decimals (18 native; token as
configured), confirmations (depth below the followed head + N; 0 at the head with a tag),
block_ts_ms`. At-least-once: the consumer dedupes on (network, txid, log_index, to).

With `HUB_DEPOSITS_STREAM` set, each message is written to the tenant's stream and to the hub
stream (`XADD <hub> MAXLEN ~ <HUB_DEPOSITS_MAXLEN> *`, the same fields, `tenant` and `network`
included) in one MULTI/EXEC. A failure of either fails the emit, which is retried as before, so a
retry may write either copy twice: the consumers dedupe.

## Registry API

`/health`, `/status`, `POST /watch`, `POST /watch/bulk`, `GET /watch/count`,
`DELETE /watch/:address`, `POST /reload`, `?name=<tenant>` (alias `?tenant=`), `X-Indexer-Token`
— the TRON indexer's shapes. Addresses parse in any letter case.

`X-Indexer-Token` is the admin token (`INDEXER_ADMIN_TOKEN`: every route, any tenant, unchanged)
or a project token, one whose sha256 is a tenant's `TENANT_<id>_TOKEN_SHA256`. A project token may
use `POST /watch`, `POST /watch/bulk`, `GET /watch/count` and `DELETE /watch/:address` only, and
they act on its own tenant: `?name=` / `?tenant=` may name it (any case) or be left out; naming
any other tenant is 403, as is every other route (`/status`, `/health`, `/reload`) with that
token. The hash is compared in constant time against every tenant's, without an early exit. A
wrong token is 401 as before; `/health` and `/status` without a token stay open.

`/status` adds `chain_id`, `saved_cursor` (above `last_block` right after a restart, while the boot
rewind is read again), `paused`, `finality`, `native`, `native_mode`, `balances` (balances mode: `round_block`,
`last_ok_age_secs`, `tracked`, `nonzero`, `held`, `batch`, the last round's `changed` / `deposits`
/ `deferred` / `failed` and duration, `alerts_total`, `alerts`), `window` (with `span_secs` once
full), `boot_rewind`, `reload_every_secs`, `rpc` (endpoint hosts and their state), `rpc_calls`,
and `loaded` per tenant, `hub_stream` (null when off).

## Tests

`cargo test`: codecs (EIP-55 vectors, uint256 above 2^64 / 2^128, topics, quantities, the log
bloom against go-ethereum's vectors), decoding (Transfer logs, native transactions of every type,
value 0 skipped, receipts, `logsBloom` required), config (finality, chain defaults, token table,
fail-closed tenants, the reload capped by the window span and floored at 5 min,
`EVM_BOOT_REWIND`, every chain preset, USDC per chain, the token hashes, the hub stream), the
caller classification (admin, project token, loopback), the window (forgetting orphaned blocks
and remembering their transfers, its span only from stamped ends), range splitting, the read
backoff, the health verdict, the supervisor; `tests/mock_rpc.rs` runs follower steps against a mock JSON-RPC node into a fake
emitter (one step end to end, a `/watch` back-fill with a reverted receipt, emit retry without
re-reading, splitting, a short `eth_getLogs` answer completed by block hash, a bloom false
positive, a tail that cannot be proved (backoff), the reorg rewind and a back-fill in flight
during it, a transfer the reorg brings back under another log index (its log lines), a range from
a node on another fork, the boot rewind, the in-process restart (at the head, in the middle of the
boot rewind, across a reorg), tokens-only mode, the tenant-load hold (at boot, and after a restart
with the boot rewind still in the window), failover and return, the chain-id refusal, the registry
API and its project tokens: own tenant ok, another tenant / `/status` / `/health` / `/reload` 403,
the admin token unchanged); `tests/balances_rpc.rs` runs balance rounds against the mock node
(which answers `eth_getBalance` and the state-override `eth_call` from its blocks, with gas fees, internal
transfers and a pruned-state mode): a deposit found by bisection and emitted once, not again after
a restart (nor after one longer than the window), two deposits and a sweep in one interval, an
internal transfer (alert, nothing emitted), the block-by-block fallback without state and the
alert past its bound, failover to an endpoint that has the state, a node without any history, the
look-back of a newly watched address, a failed emit holding the baseline, a refused batch halved,
a node that ignores the override, the follower reading no full block, `/health`; the unit tests
run the reader's bytecode in a minimal EVM and cover bisection, the accounting of a block and the
baseline codec, and the OP-stack `l1Fee`. `tests/db.rs` uses `appzenith_evm_ix_test` and Redis db
13 (`EVM_TEST_REDIS_URL` points it at another server, e.g. a throwaway
`docker.dragonflydb.io/dragonflydb/dragonfly`, `EVM_TEST_PG_URL` at a throwaway Postgres, where
the default-query test skips for want of the schema; skipped when unreachable), including a reload
whose query fails after its first batch, the service-wallet query (case-insensitive types, the rest
counted, merge-only, `/watch/count`, a `/reload` back-filling a treasury, a failing one leaving the
tenant's first load alone), the baseline store (12 000 entries through one MULTI)
and the hub copy (same fields, MAXLEN, a failed hub write fails the emit). `tests/live_rpc.rs`
reads publicnode / bsc-dataseed and is
`#[ignore]`d (it also checks the bloom codec against a real header and the block-hash
`eth_getLogs`, and on BSC the balance reader for ~100 real addresses against `eth_getBalance`, a
10 000-address batch and how far back the node keeps state):
`cargo test --test live_rpc -- --ignored --nocapture --test-threads=1`.
