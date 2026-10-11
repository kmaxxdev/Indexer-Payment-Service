# ton-indexer

TON deposit indexer (Rust, :21042). Speaks the **same registry HTTP API and emits the same
stream message shape** as `services/tron-indexer`, so `services/payments` consumes
`ton:deposits:<tenant>` unchanged. Detection only: never holds keys, never credits.

**Multi-tenant, like tron-indexer:** one instance (with its own Dragonfly) serves several projects
("tenants"). Each tenant cold-loads its deposit addresses from its own Postgres and consumes its own
stream from this indexer's Dragonfly. tonapi is shared: one webhook, one subscription set (the union
of every tenant's addresses), one `TONAPI_RPS` limiter and one backfill budget. See
[Shared multi-tenant deployment](#shared-multi-tenant-deployment).

Addresses are normalized to raw lowercase `0:<64 hex>` everywhere (input may be raw or the
user-friendly `EQ…`/`UQ…` base64/base64url form — crc16 verified; `deposit_address` stores `UQ…`).
Emitted `to`/`from`/`contract` are raw.

## Detection

**One walk** (`detect.rs`), per account: `GET {TONAPI_BASE}/v2/accounts/{account}/events`
(100 a page, newest first, `before_lt` = the oldest lt handled so far) down to the account's cursor
`ton:bf:cursor:<addr>` (every event with lt ≤ it is processed; no TTL). Each complete event is
parsed and its deposits published before the walk moves past it; progress
(`ton:bf:walk:<addr>` {top, before, hold}) is saved after every page and a walk stops after 10 pages
(1000 events), resuming there next time. A new address is walked to its first event, whatever its
age (`INDEXER_BACKFILL_SINCE_MS` sets a floor). Events still `in_progress` are not handled and hold
the cursor below their lt, so they are read again once complete; one still in progress an hour
after its timestamp is recorded and passed. An event that cannot be handled (a transfer to a
watched owner with a missing amount or jetton wallet, no answer from the USDT master) or whose
deposit cannot be published stops the walk just above it; transport errors are not counted, and
after 12 counted failures the event is given up: logged at error level, recorded in
`ton:bf:skipped` / `ton:bf:skipped:why`, `/status` shows the count. The webhook worker and the
backfill never walk one account at the same time.

**Two triggers.**

1. **tonapi realtime webhook** (`rt.tonapi.io`, account-tx subscriptions), only when
   `TONAPI_WEBHOOK_SECRET` is set (otherwise the route answers 404). The secret is the last path
   segment: `POST /ton/tonapi/:secret` with `{account_id, lt, tx_hash}`. The payload only names an
   account; it is acknowledged with 200 at once and that account is walked from its cursor (again
   after 3 s … 96 s while an event is in progress or the walk was cut short). Only owner addresses
   are subscribed, so a USDT transfer with `forward_ton_amount = 0` (no transaction at the owner)
   raises no webhook; the backfill finds it through the jetton wallet pre-check below — within one
   pass for a hot address, within a sweep round otherwise.
2. **Backfill** every `INDEXER_BACKFILL_INTERVAL_MS` (5 min), spending at most
   `TONAPI_RPS × interval × INDEXER_BACKFILL_RPS_SHARE` requests (150 at 1 rps, 1,500 at 10 rps):
   - **hot** first: the addresses issued / shown / credited in the last
     `INDEXER_BACKFILL_RECENT_HOURS` (24 h; ZSET `ton:recent`), then the ones tonapi is not yet
     confirmed to watch (round-robin), at most `INDEXER_BACKFILL_MAX_ADDRESSES` (5,000);
   - then the **sweep**: the rest of the watched set round-robin (position in `ton:bf:sweep`), as many
     as the budget left allows (`INDEXER_BACKFILL_SWEEP_ADDRESSES`, default `auto`; a number caps it,
     `0` turns it off).

   Both are **pre-checked 100 at a time**: `POST /v2/blockchain/accounts/_bulk` returns the
   `last_transaction_lt` of each address **and of its canonical USDT jetton wallet** (up to two calls
   per 100 addresses). The jetton wallet matters because a USDT transfer sent with
   `forward_ton_amount = 0` leaves no transaction at the owner at all — only the jetton wallet moves
   (the first such transfer deploys it) — and tonapi sends no webhook for the owner either. The
   deposit is still read from the **owner's** events (same `txid`/`log_index` as always, so payments
   dedupes it as before). A jetton wallet not cached yet (`ton:jw:<owner>`) is resolved with the
   master's `get_wallet_address` (one request): every hot address within the pass budget, the sweep
   at most a quarter of the budget per pass; an address not resolved yet is pre-checked on its own
   lt only. An account is walked when the pre-check sees something its last complete backfill walk
   did not: after that walk the stamp (owner lt, jetton wallet lt) is stored in
   `ton:bf:seen:<addr>` (30 d), and a second complete walk at least 2 min later with the same stamp
   confirms it (tonapi's event index can lag the raw account a little); from then on the account is
   skipped until either lt moves. A walk stopped half-way, an account missing from the answer, or a
   failed pre-check always walk. An address that never received anything costs 1/100 of a request
   per visit (2/100 once its jetton wallet is resolved), plus one request once to resolve it.

**Rate limit.** Every tonapi call (walks, pre-checks, get-methods, subscriptions, webhook
management) takes a token from one bucket of `TONAPI_RPS` a second (burst: one second's worth). A
webhook walk goes first: while one waits, backfill and subscription calls stand back. A 429 stops
every caller for Retry-After (1→2→4 s, at most 10 s). Without `TONAPI_KEY` the rate is capped at
0.25 (tonapi allows 1 request per 4 s unauthenticated).

**Emission.** Skip if `ton:seen:<event_id>:<action_index>` exists; XADD; then set the marker (7 d).
A failed XADD leaves no marker and keeps the walk behind the event. A failed marker write only risks
a duplicate stream entry; payments dedupes on (network, txid, log_index, address).

Assets: `TON` (9, `contract` "") and `USDT` (6) — **only** the jetton master
`EQCxE6mUtQJKFnGfaROTKOt1lZbDiiX1kCixRv7Nw2Id_sDs` = raw
`0:b113a994b5024a16719f69139328eb759596c38a25f59028b146fecdc3621dfe` (decoded and checked at boot,
both forms logged), **and only when the event's `recipients_wallet` is the recipient's canonical
USDT jetton wallet**, i.e. what the master itself answers to `get_wallet_address(owner)`
(`GET /v2/blockchain/accounts/{master}/methods/get_wallet_address?args={owner}`; cached in memory
and in `ton:jw:<owner>` for 30 d). A transfer through any other jetton wallet (a contract that
merely claims the USDT master) is logged and ignored. Any other jetton — including look-alike
"USDT" — is ignored; actions with `status != "ok"` are ignored. Amounts are exact integers (at most
20 digits, ≤ `u64::MAX`). `txid` = tonapi `event_id`, `log_index` = action index in the event,
`block` = event `lt`, `confirmations` = `1`.

The cursor key changed on 2026-09-22 (`ton:lt:<addr>` is no longer read), so the first walk of
every watched address goes through its whole history once; deposit keys are unchanged and payments
dedupes what it already recorded.

## Env (repo-root `.env`; the service loads `./.env` then `../../.env`)

A `TON_`-prefixed key overrides the generic one (also `TON_TENANT_IDS`, `TON_TENANT_<id>_*`). The
repo-root `.env` is shared with the TRON indexer in dev, so its `TENANT_IDS`, `TENANT_<n>_SQL`,
`TENANT_<n>_SERVICE_SQL`, `TENANT_<n>_STREAM` and `TENANT_<n>_TOKEN_SHA256` (TRON's) are **not loaded from that file** — use the `TON_` forms there. The
process env (Coolify, compose) is read as is. Tenant keys: see
[Shared multi-tenant deployment](#shared-multi-tenant-deployment); the rows below are the
single-tenant setup (`TENANT_IDS` unset).

| Key | Default | Meaning |
|---|---|---|
| `TON_INDEXER_PORT` | `21042` | HTTP port |
| `TONAPI_KEY` | — | tonapi Bearer key. Empty ⇒ webhook management/subscriptions disabled; REST calls unauthenticated at ≤ 0.25 req/s |
| `TONAPI_RPS` | `1` | Requests per second of the tonconsole plan (Free 1, Lite 10). Shared by every caller; capped at 0.25 without a key |
| `TONAPI_SUBSCRIBE_MIN_INTERVAL_MS` | `300000` | New addresses are subscribed in one flush at most this often |
| `TONAPI_SUBSCRIBE_BATCH` | `1000` | Accounts per subscribe request (tonapi documents no maximum; halved automatically on a 400/413) |
| `TONAPI_BASE` | `https://tonapi.io` | REST base for events and the get-method |
| `TONAPI_WEBHOOK_URL` | — | Our public receiver base, e.g. `https://dev-hooks.app-zenith.example/ton/tonapi` (the secret is appended) |
| `TONAPI_WEBHOOK_SECRET` | — | Last path segment of the receiver; empty ⇒ receiver and provider sync off |
| `TON_TENANT_0_NAME` / `TENANT_0_NAME` | `appzenith` | Tenant name (single-tenant setup) |
| `TON_TENANT_0_SQL` | `SELECT address FROM deposit_address WHERE network='ton' AND status='ACTIVE'` | Cold-load query (any TON form; normalized; single-tenant setup: prefixed-only) |
| `TON_TENANT_0_SERVICE_SQL` | — (no service load) | Service-wallet query, see `TENANT_<id>_SERVICE_SQL` below (single-tenant setup: prefixed-only) |
| `TON_TENANT_0_STREAM` | `ton:deposits:appzenith` | Output stream (single-tenant setup: prefixed-only) |
| `TON_TENANT_0_DATABASE_URL` / `TENANT_0_DATABASE_URL` / `DATABASE_URL` | — | Read-only Postgres (single-tenant setup). None of them and no `TENANT_IDS` ⇒ zero tenants: boots, serves `/health`, emits nothing |
| `DRAGONFLY_URL` | `redis://127.0.0.1:21011` | The indexer's own state + every tenant's output stream |
| `TON_INDEXER_ADMIN_TOKEN` / `INDEXER_ADMIN_TOKEN` | — | One token for the whole indexer: registry routes require `X-Indexer-Token`. Unset ⇒ loopback callers only |
| `TON_INDEXER_RELOAD_INTERVAL_MS` / `INDEXER_RELOAD_INTERVAL_MS` | `3600000` | Re-run the SQL and merge (streamed; at 1M rows keep it hourly — payments pushes new addresses to /watch anyway) |
| `TON_INDEXER_BACKFILL_INTERVAL_MS` / `INDEXER_BACKFILL_INTERVAL_MS` | `300000` | Backfill pass interval (0 = off) |
| `TON_INDEXER_BACKFILL_MAX_ADDRESSES` / `INDEXER_BACKFILL_MAX_ADDRESSES` | `5000` | Hot addresses per pass (recent window, then not yet subscribed) |
| `TON_INDEXER_BACKFILL_SWEEP_ADDRESSES` / `INDEXER_BACKFILL_SWEEP_ADDRESSES` | `auto` | Other watched addresses per pass, round-robin: `auto` = what the budget allows, a number caps it, `0` = hot only |
| `TON_INDEXER_BACKFILL_RECENT_HOURS` / `INDEXER_BACKFILL_RECENT_HOURS` | `24` | Hot window: issued (/watch), shown (the api's single-address ping) or credited this recently |
| `TON_INDEXER_BACKFILL_RPS_SHARE` / `INDEXER_BACKFILL_RPS_SHARE` | `0.5` | Share of `TONAPI_RPS` × interval one pass may spend (the rest stays for webhooks and subscriptions) |
| `TON_INDEXER_BACKFILL_SINCE_MS` / `INDEXER_BACKFILL_SINCE_MS` | `0` | Ignore events older than this unix ms (0 = whole history) |

**tonapi cost.** A walk: one events call when nothing is new, one more per 100 new events, plus one
`get_wallet_address` per owner the first time a USDT transfer to it is seen. A pre-check: up to two
calls per 100 addresses (owners + their resolved jetton wallets), plus one `get_wallet_address` per
address whose jetton wallet is not cached (the sweep spends at most a quarter of a pass's budget on
those). An account with new activity is walked twice (the second walk confirms the stamp), then
skipped until something moves again. A subscription flush: one call per `TONAPI_SUBSCRIBE_BATCH` new addresses.
Load and sweep times at 10k / 100k / 1M addresses: [docs/payments.md](../../docs/payments.md#ton-at-scale-batched-tonapi-subscriptions-2026-09-29).

**Public URL:** tonapi must reach the receiver. In dev run `pnpm tunnel:up` (`infra/cloudflared.yml`
routes `dev-hooks.app-zenith.example/ton/*` → :21042; `pnpm tunnel:dns` once for the hostname). In prod
point `TONAPI_WEBHOOK_URL` at the production hostname; the path is always `/ton/tonapi/<secret>`.

## HTTP

`?name=<tenant>` (alias `?tenant=`, case-insensitive) picks the tenant; absent ⇒ the default tenant
(id 0, else the first listed; the only one in the single-tenant setup). Unknown name, or no tenants
⇒ 400. Registry routes need `X-Indexer-Token` (`INDEXER_ADMIN_TOKEN`, one token for every tenant;
unset ⇒ loopback callers only); max 10 000 addresses per request.

- `GET /health` — `ok`.
- `GET /status[?name=]` — global tonapi / rate / backfill state, `watched` (distinct addresses, all
  tenants), `collisions`, `tenants: [{id, name, stream, default, loaded, counts}]`, and `tenant`,
  `stream`, `counts` of the selected tenant.
- `POST /watch?name=` `{address?, deposits:[…], treasury:[…], hotwallet:[…], gaswallet:[…], label?}`
  → `{tenant, added:{deposits,treasury,hotwallet,gaswallet}, rejected:{…}, invalid, counts:{…}}`.
  A deposit address belongs to **one** tenant: one another tenant owns is refused (`rejected.deposits`).
  Service wallets are recorded per tenant and may be shared; they are counted, **not watched** (a
  TON service wallet's traffic would only spend tonapi requests; payments ignores a deposit to an
  address without a `deposit_address` row).
- `POST /watch/bulk?name=` `{addresses:[…]}` (deposits), `GET /watch/count?name=` (per-group counts of
  the tenant), `DELETE /watch/:address?name=` (drops that tenant's ownership; the address stays
  watched while another tenant owns it).
- `POST /reload[?name=]` — re-run that tenant's SQL, or every tenant's when absent; `{rows, new,
  watched, tenants:[{tenant, rows, new, deposits} | {tenant, error}]}`, 503 when a query failed.
  With a service SQL each entry also has `services: {rows, added:{treasury,hotwallet,gaswallet},
  other_type, invalid} | {error}` (a failed service SQL never makes it a 503).
- `POST /provider/resync` (admin), `POST /ton/tonapi/:secret` (the tonapi receiver, one for all tenants).

### Project tokens and the hub deposit copy (v2)

- `TENANT_<id>_TOKEN_SHA256` (`TON_TENANT_<id>_TOKEN_SHA256` wins; the single-tenant setup reads `TENANT_0_TOKEN_SHA256` too; a repo-root `.env` never supplies the generic form, it is TRON's) (optional): the lowercase hex sha256 of a project token
  (exactly 64 `[0-9a-f]`, else the config fails; two tenants may not share one). A request whose
  `X-Indexer-Token` hashes to it may only call `POST /watch`, `POST /watch/bulk`, `GET /watch/count`
  and `DELETE /watch/:address`, and always acts on THAT tenant (no `?name=` needed). A `?name=` /
  `?tenant=` naming any other tenant → 403; every other route (`/status`, `/health`, `/reload`, `/provider/resync`)
  → 403. Matching hashes the token once and compares it in constant time with every tenant's hash.
  `INDEXER_ADMIN_TOKEN` keeps its full access; without project tokens nothing changes.
- `HUB_DEPOSITS_STREAM` (unset or empty = off) and `HUB_DEPOSITS_MAXLEN` (default 1000000, a positive
  integer): every entry XADDed to a tenant stream is also XADDed, with the same fields, to
  `<HUB_DEPOSITS_STREAM> MAXLEN ~ <n> *`, both in one MULTI/EXEC. A failure fails the emit exactly
  like the tenant write alone (so the existing retry covers both; the panel dedupes the hub copy).
  The hub stream may not be one of the tenant streams. Off ⇒ the single plain XADD of before.
- Tests: `cargo test` covers both offline; the dual write against a real store is `#[ignore]`d:
  `docker run --rm -d -p 127.0.0.1:16379:6379 docker.dragonflydb.io/dragonflydb/dragonfly:v1.34.2`, then
  `HUB_TEST_DRAGONFLY_URL=redis://127.0.0.1:16379 cargo test -- --ignored hub_copy`.
  A deposit owned by two tenants (overlapping SQL) is copied once per tenant entry. A project token
  may push service wallets too: they are recorded under its own tenant only (other tenants sharing
  the wallet keep theirs; `DELETE` drops only its own ownership). The tonapi receiver keeps its
  secret path check.

## Shared multi-tenant deployment

**Model.** The watched set is one packed map (`registry.rs`): address (normalized raw `wc:<hex>`) →
bitmask of owning tenants (bit k = the k-th tenant in `TENANT_IDS` order, at most 64) + the
subscription flag. A walk (webhook or backfill) is per address and shared; a deposit to an address
is XADDed to the stream of **every** owning tenant (normally one — two only when two tenants' SQL
list the same address, which is logged as a collision and counted in `/status`), with the usual
message shape and `tenant=<name>`. The per-account cursors, the seen markers, `ton:recent`, the
jetton-wallet cache and the tonapi subscription SET stay per address in the indexer's Dragonfly,
shared by all tenants. The USDT check (master + the owner's canonical jetton wallet) is unchanged.

**Env** (`TENANT_IDS` set):

| Key | Default | Meaning |
|---|---|---|
| `TENANT_IDS` | — | Comma list of numeric ids, e.g. `0,1`. Set but empty / not numbers ⇒ boot fails |
| `TENANT_<id>_NAME` | required | The name: `?name=`, the stream suffix, the `tenant` stream field. Unique (case-insensitive) |
| `TENANT_<id>_DATABASE_URL` | required | The tenant's own Postgres, read-only |
| `TENANT_<id>_SQL` | `SELECT address FROM deposit_address WHERE network='ton' AND status='ACTIVE'` | First column = address in any TON form |
| `TENANT_<id>_SERVICE_SQL` | — (no service load) | Service wallets, see below |
| `TENANT_<id>_STREAM` | `ton:deposits:<name>` | Unique per tenant |

Each key may be given `TON_`-prefixed (it wins). Duplicate ids, names or streams, a missing
required key, or more than 64 tenants ⇒ boot fails. Everything else (`DRAGONFLY_URL`,
`INDEXER_ADMIN_TOKEN`, `TONAPI_*`, `INDEXER_*`) is global.

**Service wallets from SQL** (`TENANT_<id>_SERVICE_SQL`, optional; unset or empty ⇒ the groups come
from `POST /watch` only, as before). Without it the treasury / hotwallet / gaswallet groups live only
in memory and are empty after every restart until payments pushes them again (up to its 10 min
cycle). The query returns rows `(type text, address text)`: column 1 the type, `treasury`,
`hotwallet` or `gaswallet` (case-insensitive), column 2 the address in any TON form. Rows of another
type, NULLs and undecodable addresses are skipped and counted in the run's one log line. It runs at
the tenant's cold-load and at every reload (periodic and `POST /reload`), right after the deposit
SQL, and merges into the groups through the same code path as `POST /watch` (recorded and counted in
`/watch/count`, not watched or subscribed; merge-only: a row removed from the table stays until
`DELETE /watch/:address` or a restart). A failure is logged as a warning and never touches the
deposit load or the tenant's `loaded` state. For the projects' `service_wallet` table:

```env
TENANT_1_SERVICE_SQL=SELECT "type", address FROM service_wallet WHERE network='ton'
```

Example — app-zenith (`zenith`) plus another project on one indexer:

```env
TON_INDEXER_PORT=21042
DRAGONFLY_URL=redis://ton-indexer-dragonfly:6379       # the indexer's own Dragonfly
INDEXER_ADMIN_TOKEN=<one long random token>             # every project calls with it
TENANT_IDS=0,1
TENANT_0_NAME=zenith
TENANT_0_DATABASE_URL=postgresql://indexer_ro:…@zenith-db:5432/appzenith_db
TENANT_0_STREAM=ton:deposits:zenith                     # the default for this name anyway
TENANT_1_NAME=acme
TENANT_1_DATABASE_URL=postgresql://indexer_ro:…@acme-db:5432/acme
# TENANT_1_SQL=SELECT address FROM wallets WHERE chain='ton' AND active   # only if the schema differs
TONAPI_KEY=…
TONAPI_RPS=10                                           # the plan; shared by every tenant
TONAPI_WEBHOOK_URL=https://hooks.example.com/ton/tonapi
TONAPI_WEBHOOK_SECRET=…
TONAPI_SUBSCRIBE_MIN_INTERVAL_MS=300000
TON_INDEXER_RELOAD_INTERVAL_MS=3600000
INDEXER_BACKFILL_INTERVAL_MS=300000
```

**Plugging a project in:**

1. Give the indexer read access to the project's Postgres (a `deposit_address` table with
   `network='ton'`, or any table + `TENANT_<id>_SQL`).
2. Add its id to `TENANT_IDS` and set `TENANT_<id>_NAME` / `TENANT_<id>_DATABASE_URL` (optionally
   `_SQL`, `_STREAM`); restart the indexer. Its addresses are cold-loaded, subscribed at tonapi in
   the next flush and swept by the backfill. Append new ids at the end: the order is the owner bit.
3. The project's payments reads `ton:deposits:<name>` from **this indexer's Dragonfly**
   (`DRAGONFLY_URL` above, not the project's own Redis), and pushes new deposit addresses and its
   service wallets to `POST /watch?name=<name>` with `X-Indexer-Token: <INDEXER_ADMIN_TOKEN>`
   (reconciling with `GET /watch/count?name=<name>`).

**Single-tenant setup** (`TENANT_IDS` unset — today's production and dev env): one tenant from
`DATABASE_URL` / `TENANT_0_NAME` / `TON_TENANT_0_STREAM` / `TON_TENANT_0_SQL`, exactly as before
(stream default `ton:deposits:appzenith`). Moving it to `TENANT_IDS=0` with the same name and
stream keeps every Dragonfly key: cursors, markers and subscriptions are per address.

## Provider sync

Needs `TONAPI_KEY`, `TONAPI_WEBHOOK_URL` and `TONAPI_WEBHOOK_SECRET`. Every 10 min the webhook is
looked up by `endpoint` (`GET rt.tonapi.io/webhooks`) or created (`POST /webhooks {endpoint}`); if
tonapi reports it `offline` or `suspended` the indexer calls `POST /webhooks/{id}/back-online`
(suspended = the tonconsole balance ran out: top it up).

New addresses (from /watch or the SQL reload) wait in the registry as **pending** and are pushed in
**one flush at most every `TONAPI_SUBSCRIBE_MIN_INTERVAL_MS`** (5 min): all pending addresses,
`POST /webhooks/{id}/account-tx/subscribe` with `TONAPI_SUBSCRIBE_BATCH` (1,000) accounts a request.
Each confirmed batch is added to `ton:provider:subscribed` and flagged in the registry; the time of
the last flush is kept in `ton:provider:last_subscribe_at`, so a restart keeps the spacing. Until an
address is confirmed the backfill treats it as hot, so a deposit between two flushes is found
within one pass.

Restart safety: the registry is re-flagged from `ton:provider:subscribed` (SMISMEMBER) and only the
rest is pushed again. The SET belongs to the webhook in `ton:provider:webhook_id`: a new webhook id
(deleted and recreated) voids it and everything is subscribed again; if tonapi reports fewer
`subscribed_accounts` than the SET holds, the SET is rebuilt from tonapi's own list
(`GET …/account-tx/subscriptions`, 1,000 a page). `POST /provider/resync` (admin token) forces that
rebuild. Unwatched addresses stay subscribed (a notification for one is ignored).

`/status` → `provider`: `webhook_id`, `webhook_status`, `provider_subscribed_accounts` (tonapi's
count), `subscribed` (our SET), `subscribed_watched`, `pending` (the next flush), `last_subscribe_at`,
`next_subscribe_at`, `last_flush`, `last_error`; `rate`: `rps_limit`, `rps_used_1m` (total and per
class hook / subscribe / backfill), `requests_total`, `throttled_429`; `backfill`: `budget_per_pass`,
`last_pass` (hot, swept, checked, walked, jw_resolved, jw_unresolved, requests), `sweep.rounds`, `sweep.last_round_s`,
`sweep.idle_round_s`.

**Memory** at 1M watched addresses: the registry packs an address into 33 bytes in a `BTreeMap`
with a 9-byte slot (owner bitmask + subscription flag, unaligned, no padding); 52 MB RSS measured
before the owner mask, which adds 8 bytes an address (~8 MB at 1M, estimated). The former
`HashSet<String>` took 126 MB and was cloned for every pass and every sync. The cold load streams the SQL rows; a flush holds the pending
list (33 bytes an address).

## Run / test

`pnpm dev:ton-indexer` (or `cargo run` here), `cargo test` (offline: fixtures and fakes; tenant
parsing, owner masks, cross-tenant claims, per-tenant loads, `?name=` routing, fan-out to every
owner). Smoke:
`curl :21042/status`,
`curl -X POST :21042/watch -H 'content-type: application/json' -d '{"deposits":["UQ…"]}'`,
`docker exec appzenith_dragonfly redis-cli XRANGE ton:deposits:appzenith - +`.
