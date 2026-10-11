# sol-indexer

Solana deposit indexer (Rust, :21041). A **shared, multi-tenant** service like
`services/tron-indexer`: one instance (with its own Dragonfly) serves several projects, with the
same tenant env scheme (`TENANT_IDS`, `TENANT_<id>_*`), the **same registry HTTP API**
(`?name=<tenant>`) and the **same stream message shape**, so each project's `services/payments`
consumes its own `solana:deposits:<tenant>` unchanged. Detection only: never holds keys, never
credits. App Zenith is tenant `zenith` (prod) / `appzenith` (dev).

## Detection

**One decoder.** Every deposit is read from `getTransaction(jsonParsed)` at **finalized**
commitment and parsed by `rpc::parse_raw`: system `transfer` / `transferWithSeed` (SOL) and
spl-token `transfer` / `transferChecked` into a token account whose owner (from the runtime's
`meta.postTokenBalances`) is watched and whose mint is USDC or USDT. `log_index` is the transfer's
**instruction position**: `outer × 1000` for a top-level instruction, `outer × 1000 + inner + 1`
for the `inner`-th instruction it invoked. It depends only on the transaction, so both triggers
(and any later parser change) give a deposit the same `(txid, log_index)`. Amounts are exact
integers (lamports / base units, at most 20 digits, ≤ `u64::MAX`; no floats, no exponents).

**Two triggers.**

1. **Helius enhanced webhook** (`POST /sol/helius`), only when `HELIUS_API_KEY`, `HELIUS_WEBHOOK_URL`
   and a non-empty `HELIUS_WEBHOOK_SECRET` are set (and an RPC endpoint exists); otherwise the route
   answers 404. `Authorization` must equal the secret (constant-time). The payload is a
   notification: only the signatures are read, queued, and each is re-fetched at finalized
   commitment (retries 5 s … 2 min while it finalizes; after that the backfill finds it). The
   webhook subscribes to every transaction type (`ANY`).
2. **RPC backfill** every `INDEXER_BACKFILL_INTERVAL_MS`: the recent addresses (added or active in the
   last `INDEXER_BACKFILL_RECENT_HOURS`, default 24 h, ZSET `solana:recent`, at most `INDEXER_BACKFILL_MAX_ADDRESSES`) plus the next
   `INDEXER_BACKFILL_SWEEP_ADDRESSES` of the rest of the watched set, round-robin (position in
   `solana:bf:sweep`), so every watched address is re-walked on a bounded schedule. Each owner is
   walked together with its USDC and USDT associated token accounts (a transfer into an existing
   ATA does not list the owner).

**The walk** (`detect.rs`), per target: `getSignaturesForAddress` (finalized, 1000 a page)
newest-first with `before`, `until` = the target's cursor (`solana:bf:cursor:<target>`, the newest
signature of the last completed walk; no TTL). Every signature that did not fail on chain is decoded
and its deposits published before the walk moves past it; progress (`solana:bf:walk:<target>`
{top, before}) is saved after every page. Per pass and target: 5 pages and 200 `getTransaction`
calls, then the walk resumes next pass exactly where it stopped. A new address is walked to the
start of its history (`INDEXER_BACKFILL_SINCE_MS` sets a floor). A signature that cannot be
decoded (not found at finalized, an incomplete answer, a JSON-RPC error about it) or whose deposit
cannot be published stops the walk just above it and is retried next pass; transport errors and
"node not ready" answers are not counted. Only after 12 counted failures is a signature given up:
logged at error level and recorded in `solana:bf:skipped` (ZSET) / `solana:bf:skipped:why`,
`/status` shows the count.

**Emission.** A deposit goes to the stream of **every tenant that watches its recipient** (one
owner normally; several only for a shared service wallet or overlapping tenant SQL). Per owner:
skip if that tenant's marker exists; XADD to its stream; then set the marker (7 d). Markers:
`solana:seen:<txid>:<log_index>` for tenant id 0 (the pre-tenant key, so the single-tenant
deployment re-emits nothing), `solana:seen:<tenant name>:<txid>:<log_index>` for the others. A
failed XADD leaves no marker for that tenant and keeps the walk behind the transaction (the other
owners are still served; the retry only fills the gap). A failed marker write only risks a
duplicate stream entry; payments dedupes on (network, txid, log_index, address).

Assets: `SOL` (9), `USDC` `EPjFWdd5AufqSSqeM2qN1xzybapC8G4wEGGkZwyTDt1v` (6),
`USDT` `Es9vMFrzaCERmJfrF4H2FYD4KCoNkY11McCe8BenwNYB` (6). Everything else is ignored.
`confirmations` is always `32`: every signature comes from `getSignaturesForAddress` at finalized
commitment and every transaction from `getTransaction` at finalized commitment.

## Env (repo-root `.env`; the service loads `./.env` then `../../.env`)

A `SOL_`-prefixed key overrides the generic one. The repo's `.env` files are shared with the TRON
indexer, whose `TENANT_IDS` / `TENANT_<n>_SQL` / `TENANT_<n>_SERVICE_SQL` / `TENANT_<n>_STREAM`
hold TRON queries and a TRON stream: the loader never imports those from a `.env` file (only from
the real process environment — Docker / Coolify, where each service has its own). In a `.env` use
`SOL_TENANT_IDS` / `SOL_TENANT_<n>_*`. Tenants: see [Shared multi-tenant deployment](#shared-multi-tenant-deployment);
without `TENANT_IDS` the single-tenant keys below apply (today's deployments).

| Key | Default | Meaning |
|---|---|---|
| `SOL_INDEXER_PORT` | `21041` | HTTP port |
| `HELIUS_API_KEY` | — | Helius key. Empty ⇒ no webhook receiver, no provider sync; the backfill runs if an RPC URL is set |
| `HELIUS_WEBHOOK_URL` | — | Our public receiver, e.g. `https://dev-hooks.app-zenith.example/sol/helius` |
| `HELIUS_WEBHOOK_SECRET` | — | Sent back by Helius as the `Authorization` header; empty ⇒ receiver and provider sync off |
| `HELIUS_RPC_URL` | `https://mainnet.helius-rpc.com/?api-key=<key>` | JSON-RPC endpoint (backfill + webhook re-fetch) |
| `TENANT_IDS` | — | Multi-tenant mode: comma list of tenant ids (see below). Unset ⇒ the single-tenant keys of the next four rows |
| `SOL_TENANT_0_NAME` / `TENANT_0_NAME` | `appzenith` | Single tenant: name (`?name=` and the `tenant` stream field) |
| `SOL_TENANT_0_SQL` | `SELECT address FROM deposit_address WHERE network='solana' AND status='ACTIVE'` | Single tenant: cold-load query (first column = base58 pubkey) |
| `SOL_TENANT_0_SERVICE_SQL` | — | Single tenant: service-wallet query, see [Service wallets from SQL](#service-wallets-from-sql) (unset = none) |
| `SOL_TENANT_0_STREAM` | `solana:deposits:appzenith` | Single tenant: output stream (not derived from the name) |
| `SOL_TENANT_0_DATABASE_URL` / `TENANT_0_DATABASE_URL` / `DATABASE_URL` | — | Single tenant: read-only Postgres. None of these four rows set ⇒ zero tenants |
| `DRAGONFLY_URL` | `redis://127.0.0.1:21011` | The indexer's OWN Dragonfly: state + every tenant's stream |
| `SOL_INDEXER_ADMIN_TOKEN` / `INDEXER_ADMIN_TOKEN` | — | One token for the whole indexer: registry routes require it in `X-Indexer-Token`. Unset ⇒ loopback callers only |
| `SOL_INDEXER_RELOAD_INTERVAL_MS` / `INDEXER_RELOAD_INTERVAL_MS` | `3600000` | Re-run the SQL and merge |
| `SOL_INDEXER_BACKFILL_INTERVAL_MS` / `INDEXER_BACKFILL_INTERVAL_MS` | `300000` | Backfill pass interval (0 = off) |
| `SOL_INDEXER_BACKFILL_MAX_ADDRESSES` / `INDEXER_BACKFILL_MAX_ADDRESSES` | `500` | Recent addresses per pass |
| `SOL_INDEXER_BACKFILL_SWEEP_ADDRESSES` / `INDEXER_BACKFILL_SWEEP_ADDRESSES` | `100` | Other watched addresses per pass, round-robin (0 = recent only) |
| `SOL_INDEXER_BACKFILL_RECENT_HOURS` / `INDEXER_BACKFILL_RECENT_HOURS` | `24` | An address added or active this recently is walked every pass |
| `SOL_INDEXER_BACKFILL_SINCE_MS` / `INDEXER_BACKFILL_SINCE_MS` | `0` | Ignore transactions older than this unix ms (0 = whole history) |

**RPC cost.** A pass costs at least 3 `getSignaturesForAddress` calls per scanned owner (owner + 2
ATAs) and one `getTransaction` per new signature (a signature seen by both the owner and an ATA
is fetched once), paced at ~4 req/s. The webhook re-fetch adds one `getTransaction` per notified
signature (more while it finalizes).

**Public URL:** Helius must reach the receiver. In dev run `pnpm tunnel:up` (`infra/cloudflared.yml`
routes `dev-hooks.app-zenith.example/sol/*` → :21041; run `pnpm tunnel:dns` once for the hostname).
In prod point `HELIUS_WEBHOOK_URL` at the production hostname; the receiver path is always `/sol/helius`.

## HTTP

Same shape as tron-indexer. `?name=<tenant>` (case-insensitive; `?tenant=` is an alias) selects
the tenant; absent ⇒ the default tenant (id 0, else the first listed). Unknown name → 404, no
tenants configured → 400. Registry routes need `X-Indexer-Token` = `INDEXER_ADMIN_TOKEN`
(constant-time; without a token only loopback callers). Max 10 000 addresses per request.

- `GET /health` → `ok` (also with zero tenants).
- `GET /status[?name=]` (not gated): `tenant` / `stream` / `counts` of the selected tenant,
  `tenants` = every tenant `{id, name, stream, loaded, default, deposits, treasury, hotwallet,
  gaswallet}`, `watched` (distinct addresses over all tenants), `collisions`, and the global
  provider / backfill / credits figures.
- `POST /watch?name=` `{address?, deposits:[…], treasury:[…], hotwallet:[…], gaswallet:[…], label?}`
  → `{tenant, added:{deposits,treasury,hotwallet,gaswallet}, rejected:{…}, invalid, counts:{…}}`.
  A **deposits** address belongs to ONE tenant: a claim on an address another tenant owns is
  counted in `rejected` and not applied. The service groups may be shared (one gas wallet for
  several projects).
- `POST /watch/bulk?name=` `{addresses:[…]}` (deposits) → `{tenant, added, rejected, invalid, watched}`.
- `GET /watch/count?name=` → `{network, tenant, deposits, treasury, hotwallet, gaswallet}`.
- `DELETE /watch/:address?name=` → that tenant stops watching it (every group); other owners keep it.
- `POST /reload[?name=]` → re-runs that tenant's SQL on its own DB (503 if it fails), or every
  tenant's without `?name=` (503 only if all fail) → `{rows, new, watched, tenants:[{tenant, rows, new} | {tenant, error}]}`.
- `POST /sol/helius[/<shard>]` — the receiver (not tenant-specific).

### Project tokens and the hub deposit copy (v2)

- `TENANT_<id>_TOKEN_SHA256` (`SOL_TENANT_<id>_TOKEN_SHA256` wins; the single-tenant setup reads `TENANT_0_TOKEN_SHA256` too; a repo-root `.env` never supplies the generic form, it is TRON's) (optional): the lowercase hex sha256 of a project token
  (exactly 64 `[0-9a-f]`, else the config fails; two tenants may not share one). A request whose
  `X-Indexer-Token` hashes to it may only call `POST /watch`, `POST /watch/bulk`, `GET /watch/count`
  and `DELETE /watch/:address`, and always acts on THAT tenant (no `?name=` needed). A `?name=` /
  `?tenant=` naming any other tenant → 403; every other route (`/status`, `/health`, `/reload`)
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

  The Helius receiver keeps its own `Authorization` secret check.

## Shared multi-tenant deployment

One sol-indexer (its own Dragonfly, one Helius account, one webhook set, one RPC budget) serves
several projects. Each project ("tenant") keeps its deposit addresses in its own Postgres; the
indexer reads them read-only and writes each tenant's deposits to that tenant's stream in the
**indexer's** Dragonfly.

**Design.** One watched set for all tenants: `pubkey → owner bitmask` (bit k ↔ the k-th listed
tenant; at most 64 tenants). The Helius webhook shards cover the union of all tenants' addresses
(the shard assignment, batching and credit accounting are global, as before), and the backfill
has one global budget that walks the union. A webhook signature or a walked signature is decoded
once; each deposit in it goes to every owner of its recipient. Per-address Dragonfly keys
(`solana:recent`, `solana:bf:*`, `solana:provider:*`) are global; streams and emitted markers are
per tenant. A tenant that starts watching an address another tenant already watches (possible
only for a shared service wallet) gets its deposits from then on: the walk cursors are per address.

**Env** (tenant keys also accepted as `SOL_TENANT_…`, which wins):

| Key | Default | Meaning |
|---|---|---|
| `TENANT_IDS` | — | `0,1,…` — the tenants. Set but empty of ids (`,`) ⇒ boot fails |
| `TENANT_<id>_NAME` | required | Routing key (`?name=`), the `tenant` stream field, marker namespace. Unique (case-insensitive) |
| `TENANT_<id>_DATABASE_URL` | required | The project's Postgres (read-only; one small pool per tenant) |
| `TENANT_<id>_SQL` | `SELECT address FROM deposit_address WHERE network='solana' AND status='ACTIVE'` | First column = base58 pubkey |
| `TENANT_<id>_SERVICE_SQL` | — (unset or empty = no service load) | Service wallets: column 1 type, column 2 base58 pubkey. See below |
| `TENANT_<id>_STREAM` | `solana:deposits:<name>` | Must be unique |

Boot fails on a non-numeric id, a missing name / database URL, a duplicate id / name / stream, or
more than 64 tenants. A tenant whose DB is down at boot loads 0 addresses and catches up on the
next reload (`INDEXER_RELOAD_INTERVAL_MS`) or `POST /reload?name=`; the others are unaffected.
Everything else (Helius, backfill, port, `INDEXER_ADMIN_TOKEN`) is global, as in the table above.

### Service wallets from SQL

`TENANT_<id>_SERVICE_SQL` (`SOL_TENANT_<id>_SERVICE_SQL` wins; the single-tenant setup reads
`SOL_TENANT_0_SERVICE_SQL` only) loads the tenant's treasury / hotwallet / gaswallet groups from
its own Postgres, so they are watched right after a restart instead of only once payments
re-pushes them with `POST /watch`. The hub sets it for the projects' `service_wallet(network,
"type", address, …)` table:

```sql
SELECT "type", address FROM service_wallet WHERE network='solana'
```

- Rows are (type text, address text). The type is `treasury`, `hotwallet` or `gaswallet`
  (case-insensitive, trimmed); a row of any other type (`deposits` included: deposit addresses
  come from `TENANT_<id>_SQL` only), a NULL / non-text column, or an address that is not a base58
  pubkey is skipped. One log line per load gives the rows, the new addresses per group and the
  skipped counts (warn level when something was skipped).
- It runs at the tenant's cold-load and at every reload (periodic and `POST /reload`), right after
  the deposits SQL (even if that failed), on the same pool. The rows go through the same code path
  as a `POST /watch` of them: shareable service groups, every address marked recent for the
  backfill, new ones queued for the Helius webhooks. `GET /watch/count` and `/status` count them.
- Merge-only, like the deposits load: a wallet removed from the table stays watched until
  `DELETE /watch/:address` or a restart.
- A failure (SQL error, or no answer within 30 s) is a warning: the service groups stay as they
  are and neither the deposit load, its `/reload` result nor the tenant's `loaded` flag changes.
- Tests: `cargo test` covers the parsing, the merge and a failing database offline; the query
  against a real Postgres is `#[ignore]`d:
  `docker run --rm -d -p 127.0.0.1:15432:5432 -e POSTGRES_PASSWORD=t postgres:18-alpine`, then
  `HUB_TEST_POSTGRES_URL=postgresql://postgres:t@127.0.0.1:15432/postgres cargo test -- --ignored service_sql`.

Example — App Zenith (`zenith`) and another project (`acme`) on one indexer:

```env
SOL_INDEXER_PORT=21041
DRAGONFLY_URL=redis://sol-indexer-dragonfly:6379
INDEXER_ADMIN_TOKEN=<one long random token for this indexer>

TENANT_IDS=0,1
TENANT_0_NAME=zenith
TENANT_0_DATABASE_URL=postgresql://indexer_ro:***@zenith-db:5432/appzenith_db
TENANT_0_STREAM=solana:deposits:zenith
TENANT_1_NAME=acme
TENANT_1_DATABASE_URL=postgresql://indexer_ro:***@acme-db:5432/acme
TENANT_1_SQL=SELECT pubkey FROM wallets WHERE chain='SOL' AND active
TENANT_1_SERVICE_SQL=SELECT "type", address FROM service_wallet WHERE network='solana'
# TENANT_1_STREAM defaults to solana:deposits:acme

HELIUS_API_KEY=<key>
HELIUS_RPC_URL=
HELIUS_WEBHOOK_URL=https://hooks.example.com/sol/helius
HELIUS_WEBHOOK_SECRET=<secret>
HELIUS_WEBHOOK_MIN_INTERVAL_MS=300000
HELIUS_WEBHOOK_MAX=45
HELIUS_WEBHOOK_SHARD_SIZE=95000
INDEXER_RELOAD_INTERVAL_MS=600000
INDEXER_BACKFILL_INTERVAL_MS=300000
SOL_INDEXER_BACKFILL_RECENT_HOURS=24
SOL_INDEXER_BACKFILL_MAX_ADDRESSES=500
SOL_INDEXER_BACKFILL_SWEEP_ADDRESSES=100
RUST_LOG=info
```

**Moving the current single-tenant deployment** (`DATABASE_URL` + `TENANT_0_NAME=zenith` +
`SOL_TENANT_0_STREAM=solana:deposits:zenith`) to this form: give App Zenith **id 0** and the same
stream, as above. Tenant 0 keeps the unprefixed emitted markers, so nothing is emitted twice; the
walk cursors, webhook shards and recent set are unchanged.

**Plugging a project in:**

1. Give the indexer read access to the project's Postgres (a read-only role is enough) and make
   sure the table the SQL reads exists (`deposit_address` with `network='solana'` by default).
2. Add `TENANT_<id>_NAME`, `TENANT_<id>_DATABASE_URL` (and `_SQL` / `_STREAM` if the defaults do
   not fit), append the id to `TENANT_IDS`, and **restart** the indexer. `GET /status` lists the
   tenant with `loaded: true` and its counts once its SQL ran.
3. Point the project's `services/payments` at this indexer: it reads **its tenant stream**
   (`solana:deposits:<name>`) from **this indexer's Dragonfly** (a consumer group of its own), and
   calls `POST /watch?name=<name>` / `GET /watch/count?name=<name>` with `X-Indexer-Token:
   <INDEXER_ADMIN_TOKEN of this indexer>` whenever it issues addresses. The indexer's Dragonfly
   must be reachable from the project; the registry port must NOT be public.
4. Nothing to do at Helius: the new addresses join the shared webhooks in the next edit batch
   (walked by the backfill meanwhile).

## Provider sync

One set of Helius enhanced webhooks for the whole indexer, covering the union of every tenant's
addresses (`shards.rs`). The set is sharded over up to `HELIUS_WEBHOOK_MAX` webhooks of at most
`HELIUS_WEBHOOK_SHARD_SIZE` addresses (Helius caps one at 100 000): shard 0 is
`HELIUS_WEBHOOK_URL`, shard n ≥ 1 is `HELIUS_WEBHOOK_URL/<n>`, all with the same secret. An
address's shard is stable (`solana:provider:shard:<n>`); new addresses fill the lowest shard with
room. Every create / edit costs 100 credits whatever it changes, so new addresses go out in one
batch per `HELIUS_WEBHOOK_MIN_INTERVAL_MS`, one PUT per touched shard; until then they are
"unconfirmed" and walked by the backfill every pass. Addresses no tenant watches any more stay on
their shard's list (harmless: dropped at emit time). The sync runs every 60 s and after every
`/watch` / reload that added something; a PUT answered 404 re-lists and recreates that shard.

## Run / test

`pnpm dev:sol-indexer` (or `cargo run` here), `cargo test` (offline: fixtures, fakes and a local
mock of the Helius API; tenant parsing — multi, legacy, zero, fail-closed —, cross-tenant
uniqueness, emission to every owner, per-tenant SQL loads into the shared registry, `?name=`
routing, the loopback / token guard). `cargo clippy --all-targets -- -D warnings`. Smoke: `curl :21041/status`,
`curl -X POST ':21041/watch?name=appzenith' -H "x-indexer-token: $INDEXER_ADMIN_TOKEN" -H 'content-type: application/json' -d '{"deposits":["<pubkey>"]}'`,
`docker exec appzenith_dragonfly redis-cli XRANGE solana:deposits:appzenith - +`.
