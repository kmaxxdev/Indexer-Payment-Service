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
  a cursor stuck behind the finalized tip (a block that keeps failing to emit). Docker's
  healthcheck and Coolify see it.
- `GET /status` adds `follower` (stopped | starting | following), `follower_restarts`,
  `head_age_secs`, `healthy`, `unhealthy_reason`; `lag` is `null` until the head has been polled.

## Backfill

A backfill (new or re-armed addresses, or a tenant whose DB was down at boot) no longer skips a
block it cannot fetch: those blocks are retried 4 times (5 s, 10 s, 20 s, 40 s). If some still
fail, or a deposit cannot be emitted, the affected addresses are re-armed (their watch bit cleared
so the next reload or `/watch` push re-discovers them) and the first failed block is remembered per
address, so that re-backfill reaches back to it even when it has left the recent window (capped at
the lite window, 60 000 blocks; a failed gap recovery remembers its gap start the same way). A TronGrid 403 (the keyless / over-quota suspension) is retried
with backoff like a 429 (1 s, 2 s, 4 s, or `Retry-After` ≤ 30 s); a 403 from an own node (wrong
`TRON_NODE_TOKEN`) is still final.

## Registry API

`/watch`, `/watch/bulk`, `/watch/count`, `DELETE /watch/:address`, `/reload`: with
`INDEXER_ADMIN_TOKEN` set, only with a matching `X-Indexer-Token` (constant-time compare); without
it (the dev stack) only loopback callers, with a warning at boot and on each refused call.

## Tests

`cargo test` (offline): the supervisor restarts a task that errors, returns or panics; startup
retries until the step works (paused clock); the `/health` verdict; the backfill start for each
mode; the TronGrid 403 classification and backoff; the registry guard. `tests/live_*.rs` hit
TronGrid and are `#[ignore]`d.
