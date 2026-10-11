# tron-indexer

Standalone, project-agnostic, multi-tenant TRON deposit indexer (Rust). Copied from
`../meridian-monorepo` / `../polaris-monorepo` (`services/tron-indexer`, identical in both);
app-zenith is just tenant `appzenith`. This copy carries the reliability fixes listed below
(2026-09 review) — port them upstream rather than letting the copies drift further.

It follows finalized blocks (`head - TRON_CONFIRMATIONS`), matches every TRX / TRC-20 transfer
against an in-memory watched-address set cold-loaded from each tenant's Postgres
(`TENANT_<n>_SQL`, read-only) and pushed live via `POST /watch?tenant=…`, and emits deposits to a
durable Redis Stream per tenant (`tron:deposits:appzenith`). Detection only: it never holds keys,
never credits.

- Env block: `.env.example` (the service reads the repo-root `.env`).
- Run: `pnpm dev:indexer` (`cargo run` in this directory), health on `GET :21040/health`, `GET /status`.
- Consumer: `services/payments` (Go) — see `docs/payments.md` for the full topology.

## Liveness

- The follower runs under a supervisor (`src/supervise.rs`): if it ever ends (an error, a panic) it
  is restarted with backoff (1 s … 60 s); resolving the cursor at start (Dragonfly `GET`, the head
  poll, the first `SET`) retries with backoff forever instead of ending it.
- `GET /health` → `200 {"status":"ok",…}` only while the follower is following; `503
  {"status":"unhealthy","reason":…}` while it is starting or being restarted, and before the first
  head poll. Once running it is ok while the cursor advanced within `INDEXER_HEALTH_STALE_SECS`
  (default 180; a long catch-up counts as progress). When the cursor has not moved for that long it
  is 503 with the cause: no successful head poll, a head that stopped moving (node out of sync), or
  a cursor stuck behind the finalized tip (a block that keeps failing to emit). It is also 503
  while the cursor advances but falls behind: its lag grew by more than 20 blocks over the last
  window and it is still more than 20 behind. Docker's healthcheck and Coolify see it.
- `GET /status` adds `follower` (stopped | starting | following), `follower_restarts`,
  `head_age_secs`, `healthy`, `unhealthy_reason`; `lag` is `null` until the head has been polled.

## Reading a block

Each block's body (`getblockbynum`) and receipts (`gettransactioninfobyblocknum`) are read from the
SAME endpoint and checked against each other: one receipt per transaction, every receipt for this
block number. A lagging node answers `[]` for receipts of a block it has not reached; mixed with a
body from another node (or a load balancer's other backend) that `[]` would have passed as "no
TRC-20 transfers" and lost the block's token deposits. Any mismatch retries the pair on the next
endpoint; a block that never checks out stalls the cursor (and `/health` goes 503) rather than being
skipped.

## Backfill

Backfills (fresh addresses from a `/watch` push or a reload, a tenant whose DB was down at boot)
are queued and run by ONE worker, which merges everything queued meanwhile into one scan per tenant
and mode, so a burst of new deposit addresses costs one pass over the window, not one per address.
Backfill requests pass their own throttle (half of `TRON_MAX_QPS`) before the shared one, so the
live follower always keeps at least the other half of the budget.

A backfill does not skip a block it cannot fetch: those blocks are retried 4 times (5 s, 10 s,
20 s, 40 s). If some still fail, or a deposit cannot be emitted, the work is queued again (30 s,
1 min, 2 min … every 15 min, until it is done) from the first failed block (a failed gap recovery
from its gap start), capped at the lite window, 60 000 blocks. The addresses stay watched by the
live follower throughout. `/status` → `backfill` shows the addresses queued, running and waiting
for a retry. A TronGrid 403 (the keyless / over-quota suspension) is retried with backoff like a
429 (1 s, 2 s, 4 s, or `Retry-After` ≤ 30 s); a 403 from an own node (wrong `TRON_NODE_TOKEN`) is
still final.

## Tenants

`TENANT_IDS` lists the tenants (`TENANT_<n>_NAME`, `TENANT_<n>_DATABASE_URL`, optional
`TENANT_<n>_SQL` / `TENANT_<n>_STREAM` / `TENANT_<n>_SERVICE_SQL`). Unset or empty = no tenants:
the follower scans and emits nothing (the hub panel writes `TENANT_IDS=` for a chain no project
uses, and its wrapper turns that `''` into `unset`; both boot normally). A value that is set but
lists no id (`,`) still fails the config.
The old single-tenant fallback (`DATABASE_URL` + `WATCHED_QUERY`, stream `tron:deposits`) and the
unused `TRON_BLOOM_CAPACITY` are gone. Defaults: `INDEXER_PORT=21040`,
`DRAGONFLY_URL=redis://127.0.0.1:21011`.

## Service wallets from SQL

`TENANT_<n>_SERVICE_SQL` (optional; unset or empty = off, the service groups then only come from
`POST /watch` as before). Without it a tenant's treasury / hotwallet / gaswallet groups live only in
memory and are missing after a restart until the project's payments pushes them again (up to
10 min). The query returns `(type text, address text)`: column 1 the type, `treasury`,
`hotwallet` or `gaswallet` in any case, column 2 the base58 address; further columns are ignored.
The hub's default for the projects' `service_wallet(network, "type", address, …)` table:

    SELECT "type", address FROM service_wallet WHERE network='tron'

It runs right after the deposit query, at the boot cold-load and on every reload (periodic and
`POST /reload`), with a 15 s timeout, and is merge-only: rows go through the same code as a
`/watch` push of those groups (the detection bit, shared across tenants, never rejected as a
deposit would be; `/watch/count` counts them), and a reload queues the same recent-window backfill
`/watch` queues for freshly watched addresses (at boot nothing is backfilled: the follower resumes
from its cursor with them already watched). Other types and NULL / undecodable addresses are
skipped and counted in the one log line of the load. A failing or slow query only logs a warning:
the deposit load, the tenant's loaded state and the gap recovery never depend on it.

## Registry API

`/watch`, `/watch/bulk`, `/watch/count`, `DELETE /watch/:address`, `/reload`: with
`INDEXER_ADMIN_TOKEN` set, only with a matching `X-Indexer-Token` (constant-time compare); without
it (the dev stack) only loopback callers, with a warning at boot and on each refused call.

## Project tokens and the hub deposit copy (v2)

- `TENANT_<id>_TOKEN_SHA256` (optional): the lowercase hex sha256 of a project token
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

## Tests

`cargo test` (offline): the supervisor restarts a task that errors, returns or panics; startup
retries until the step works (paused clock); the `/health` verdict (including falling behind); the
backfill start for each mode, the retry plan, the queue merge and the delayed retry; a block and its
receipts from one endpoint and their cross-check (against a local fake node); the TronGrid 403
classification and backoff; the registry guard; the tenant list (empty / unset = zero tenants) and
the service wallets (config, grouping, the `/watch` merge). `tests/hub_overlay.rs` runs the real
`hub/with-config.sh` (busybox when present) against a fake panel answering `unset TENANT_IDS`, and
checks the indexer's config boots with zero tenants. `tests/live_*.rs` hit TronGrid and are
`#[ignore]`d; so is `tests/service_pg.rs` (the service query against a throwaway Postgres:
`docker run --rm -d -e POSTGRES_PASSWORD=t -p 127.0.0.1:15432:5432 postgres:16-alpine`, then
`HUB_TEST_PG_URL=postgresql://postgres:t@127.0.0.1:15432/postgres cargo test --test service_pg -- --ignored`).
