# panel

The indexer-hub control panel: one Node 24 process (Hono + `node:sqlite`) that

- serves the web UI (`panel/web/dist`, SPA fallback) and the JSON API under `/api` on `HUB_PORT` (8080);
- serves the component env overlays to `hub/with-config.sh` on `HUB_INTERNAL_PORT` (8081);
- polls container state, health, stats, disk, and the components' own status endpoints;
- starts / stops / restarts / execs into the containers of **its own compose project only**
  (Docker socket), and only for the ids in `src/server/components.ts`;
- builds the edge (Caddy) config (two servers: public :8080 with the panel, private :8081) from the
  routes plus generated system routes and pushes it over `/run/edge/admin.sock` (see "Edge" below);
- keeps the **projects** (tenants): generates every indexer's `TENANT_*` keys, one Dragonfly ACL
  user per project, read-only queries against each project's Postgres (wallets, stats, test);
- records every deposit from `hub:deposits` into SQLite (group `hub-recorder`);
- ships the `hub` CLI for users, projects and the Dragonfly key import (no sign-up in the UI).

The contract is `docs/PLAN.md`; the API shapes are `src/shared/types.ts`.

## Run

```sh
pnpm install
pnpm test          # node --test, TypeScript run directly by Node 24
pnpm typecheck
pnpm build         # tsc → dist/
HUB_MASTER_KEY=$(openssl rand -hex 32) HUB_INTERNAL_TOKEN=$(openssl rand -hex 24) \
HUB_DB_PATH=./hub.db HUB_INSECURE_COOKIE=1 HUB_PROJECT=<compose project> pnpm start
node dist/cli.js user add admin   # same HUB_DB_PATH
```

Image (build context = repo root): `docker build -f panel/Dockerfile .`; inside the container
`hub user add <login>` prints a generated password once.

The image runs as root: the Docker socket is root-equivalent on the host anyway, and Caddy creates
the admin socket as root with mode 0755. Mount `/var/run/docker.sock`, the `edge_admin` volume at
`/run/edge` and a volume at `/data`.

## Env

| key | default | |
|---|---|---|
| `HUB_MASTER_KEY` | required | 64 hex chars; encrypts every stored secret (AES-256-GCM). Never change it. |
| `HUB_INTERNAL_TOKEN` | required | `X-Hub-Token` the wrappers send to `/internal/env/:id` (≥ 16 chars) |
| `HUB_DB_PATH` | `/data/hub.db` | SQLite file |
| `HUB_PORT` / `HUB_INTERNAL_PORT` | 8080 / 8081 | UI + `/api` / `/internal/env/:id` + `/internal/health` |
| `HUB_LISTEN_HOST` | `0.0.0.0` | bind address of both servers |
| `HUB_WEB_DIR` | `<app>/web/dist` | built web UI |
| `HUB_INSECURE_COOKIE` | off | `1` drops `Secure` from the session cookie (local http only) |
| `HUB_PROJECT` | from own labels | compose project; default: the `com.docker.compose.project` label of the panel's own container (`docker inspect $(hostname)`). Unknown → a warning and no container is touched. |
| `DOCKER_SOCKET` | `/var/run/docker.sock` | |
| `HUB_EDGE_ADMIN_SOCKET` | `/run/edge/admin.sock` | where the panel reaches Caddy's admin API |
| `HUB_EDGE_ADMIN_LISTEN` | `unix//run/edge/admin.sock` | admin listen written into the pushed config (must equal `edge/base.json`) |
| `HUB_NODE_HOST`, `HUB_HOOKS_HOST` | | default routes seeded on the first boot |
| `NODE_TOKEN`, `HUB_TOKEN_<NAME>` | | env tokens (read-only in the UI; ids `env:NODE_TOKEN`, `env:HUB_TOKEN_<NAME>`) |
| `HUB_TRUSTED_PROXIES` | RFC 1918 + loopback + ULA | comma CIDRs whose `X-Forwarded-For` is believed, by the panel (client IP) and by the edge (`trusted_proxies`) |
| `HUB_DRAGONFLY_URL` | `redis://default:<HUB_DRAGONFLY_PASSWORD>@dragonfly:6379` | the shared Dragonfly as `default`: ACL users, recorder, `hub dragonfly import` target |
| `HUB_DRAGONFLY_PASSWORD` | | used for the default `HUB_DRAGONFLY_URL` (URL-encoded) |
| `HUB_DEPOSITS_STREAM` | `hub:deposits` | the stream the recorder consumes |
| `HUB_PUBLIC_HOST` | | e.g. `hub.example.com`: the public connect snippet (`https://<host>/v1/<chain>`, `https://<host>/node/tron`) |
| `HUB_PRIVATE_ADDR` | `10.0.5.1` | the address in the private connect snippet |
| `EDGE_PRIVATE_PUBLISH_PORT` | 21000 | the edge's private port in the private snippet (`http://<HUB_PRIVATE_ADDR>:<port>/node/tron`) |
| `HUB_PANEL_MASK` | | the admin mask: one path segment, 8-64 `A-Z a-z 0-9 _ -` (`openssl rand -hex 12`), not `v1`/`hooks`/`node`/`healthz`; anything else refuses to start. Set = the panel only at `https://<host>/<mask>/` |
| `HUB_MASK_DECOY` | 503 | with a mask, what "no route" answers: `503` `no available server` or `404` `404 page not found` (Traefik's own answers) |
| `<NAME>_INDEXER_PUBLISH_PORT` | tron 20040, others 21041-21048 | host ports in the private snippet (`TRON_`, `SOL_`, `TON_`, `ETHEREUM_`, `BSC_`, `POLYGON_`, `BASE_`, `ARBITRUM_`, `OPTIMISM_`) |
| `DRAGONFLY_PUBLISH_PORT` | 21640 | Dragonfly host port in the private snippet |
| `HUB_PANEL_UPSTREAM` | `panel:8080` | the panel's upstream on the public edge server |

## Edge

Order on the public server (`:8080`, the one Coolify domain):
1. `/healthz`, only to loopback (the edge's own HEALTHCHECK; Caddy `remote_ip`, the immediate peer);
2. user routes bound to a host;
3. system routes (both servers):
   - `/v1/<chain>/watch…` → the chain's indexer, `/v1/<chain>` stripped (the indexer checks the token);
   - `/hooks/solana/…` → `sol-indexer:21041` `/sol/…` (Helius: `https://<host>/hooks/solana/helius`);
   - `/hooks/ton/…` → `ton-indexer:21042` `/ton/…` (TonAPI: `https://<host>/hooks/ton/tonapi`);
   - `/node/tron/wallet/…` → `tron-node:8090`, `/node/tron/walletsolidity/…` → `tron-node:8091`, `/node/tron`
     stripped; header `X-Node-Token` only (`NODE_TOKEN` + panel tokens named `node-*`), dropped before
     proxying, 401 without;
4. anything else under `/v1/`, `/hooks/`, `/node/`: "no route";
5. with `HUB_PANEL_MASK`: `/<mask>` → 308 `/<mask>/`, `/<mask>/…` → the panel with `/<mask>` stripped
   (matched case-sensitively);
6. user routes for any host;
7. without a mask: the panel as the catch-all;
8. "no route": with a mask the decoy (`HUB_MASK_DECOY`, `text/plain`, `nosniff`, no `Server` header), so a
   bare visit looks like an empty Traefik; without a mask 404 `not found`.

The private server (`:8081`, published on `HUB_BIND_IP:21000`) has 1 (for anyone), 2-4, 6 and 404
`not found`: no panel, no mask, no decoy.

Under a mask the panel works at runtime, with no rebuild: it writes `<base href="/<mask>/">` into
`index.html`, the build references its assets relatively (vite `base: './'`), and the web app takes its
router base and API base from that tag (`web/src/base.ts`). Without a mask everything is at `/` (tests,
`pnpm dev`, the mock server).

## Security behaviour

- **Login**: the attempt is counted before the password is checked (refunded on success). Hard
  limits: 10 per client address (IPv6 by /64) and 10 per login from one address per 15 min (a
  stranger cannot lock the owner out); soft: past 50 per login from everywhere every attempt waits
  2 s. At most 2 password checks (scrypt) run at once with 8 queued, beyond that 429 `busy`.
  Logins that are not valid names share one bucket.
- **Session cookie** `__Host-hub_session` (Secure, Path=/, no Domain); under the admin mask
  `__Secure-hub_session` with Path=/<mask>/ (never sent to `/v1/`, `/hooks/`, `/node/` or the user
  routes on the same domain); `hub_session` without Secure only with `HUB_INSECURE_COOKIE=1`.
- **Master key**: a check value is encrypted on the first boot; a later boot with another
  `HUB_MASTER_KEY` refuses to start. A single stored value that cannot be decrypted is skipped
  (its key name is logged, never the value) instead of failing the overlay or the edge push.
- **/internal/env/:id** answers only when the caller's source address is an address of that
  component's container (own project; cached 30 s, re-resolved on a miss), plus `X-Hub-Token`:
  401 wrong token, 403 wrong container, 404 unknown id.
- **Overrides** never touch `HUB_*`, `LD_*`, `BASH_ENV`, `ENV`, `PATH`, `IFS`, `PS4`, `SHELLOPTS`,
  `BASHOPTS`, `PROMPT_COMMAND`, `HOME`, `TMPDIR`, `JAVA_TOOL_OPTIONS`, `_JAVA_OPTIONS`,
  `JDK_JAVA_OPTIONS`, `NODE_OPTIONS`, `GODEBUG` (400 `reserved_key`). tron-node `PRUNE_AT_GB`,
  `PRUNE_MIN_FREE_GB`, `PRUNE_SYNC_TIMEOUT_S` must be non-negative integers, `PRUNE_HOUR` 0-23,
  `PRUNE_HEAP` like `8g`.
- **Prune guard**: stop/restart/switch-off of tron-node and env/mode saves with `?apply=restart`
  answer 409 `prune_in_progress` while a prune is requested/running/pending/rolling back;
  `?force=1` (or `"force": true` in the body) overrides.
- **Routes**: custom upstreams `panel`, `edge`, `localhost`, loopback, link-local and unspecified
  addresses are refused (400 `upstream_not_allowed`); host and path prefix are unique case-insensitively.
- **Audit** keeps 180 days and the newest 1000 `login.failed` rows (pruned at boot and daily).

## Projects (docs/PLAN.md, "v2 contract")

- **Overlay**: precedence compose < mode < tenants < overrides. An indexer gets `TENANT_IDS` and
  `TENANT_<id>_NAME|DATABASE_URL|SQL|SERVICE_SQL|STREAM|TOKEN_SHA256` for every enabled chain of every
  enabled project (`SERVICE_SQL` is unset when the project switched it off), and `unset` for every other `TENANT_<n>_*` (n 0..63) plus the crate's prefixed variants
  (`SOL_`/`TON_`/`EVM_TENANT_*`, which would win). Manual overrides of these keys are refused
  (400 `managed_key`); dropping a stale one is allowed, and stale ones are inert on an indexer.
- **Pending apply**: a project change that alters an indexer's tenants layer is recorded per
  component and project; it stays pending until the container starts again (docker `StartedAt`) or
  `POST /api/apply` restarted it. Panel-only edits (name, wallets SQL) are not pending.
- **Credentials**: the project token (`randomToken(32)`) is stored as sha256 + last 4; the Dragonfly
  password is never stored. Both are returned once (create, rotate).
- **Dragonfly ACL** (pinned by `test/dragonfly.int.test.ts` on v1.34.2):
  `ACL SETUSER <slug> on|off resetpass >pw resetkeys ~*:deposits:<slug> resetchannels -@all +@stream
  +xgroup +ping +hello +auth +info +quit`, then `ACL SAVE`. No `reset` (Dragonfly rejects it), no
  `@connection` (contains ACL in Dragonfly), no `CLIENT` (CLIENT KILL/PAUSE of everyone; clients
  ignore the NOPERM on CLIENT SETINFO), no `XINFO` (no key check in Dragonfly). Re-setting a rule
  closes that user's connections: rotation and switching off do (on purpose), switching on and the
  reconcile on every start do not touch a pinned user. Deleting a project while Dragonfly is down
  leaves a tombstone the next start drops; `default` and unknown users are never touched.
- **Postgres**: a pool per project chain (max 2), `statement_timeout` 5 s, `BEGIN READ ONLY`, the
  extended protocol only (one statement); errors are returned as text without the URL or password.
- **SQL input** (`sql`, `walletsSql`, `serviceSql`): folded to one line, trailing `;` dropped, must
  start with SELECT/WITH and contain no `;`, at most 8000 characters. For `sql` and `walletsSql`, `''`
  = the default (stored as null) and `null` = keep.
- **Service wallets SQL** (`serviceSql`, migration 4 `project_chains.service_sql`): the indexer's
  `TENANT_<id>_SERVICE_SQL`, rows `(type, address)` with type `treasury|hotwallet|gaswallet`, loaded on
  every indexer start and reload so the service groups survive restarts (without it only the payments'
  `POST /watch` fills them). Default `SELECT "type", address FROM service_wallet WHERE network='<chain>'`.
  Three states: stored NULL = the default (input `null`, or the default text), stored `''` = off (input
  `''` or blanks; the key is unset), anything else = custom. An absent field keeps the saved value. A
  change marks the indexer pending. `hub project import` passes no SQL: new rows get the defaults. `stream` must end with
  `:deposits:<slug>` (the only keys the project's Dragonfly user can read).

## Background work

| every | what |
|---|---|
| 15 s | container list + inspect, status calls (indexer `/status` with `X-Indexer-Token`, node `getnodeinfo` + `getnowblock` vs TronGrid, observer `/health` [+ `/internal/health-stats` when `HEALTH_INTERNAL_TOKEN`/`OBSERVER_API_KEY` is set]), TRON prune flags |
| 30 s | one-shot `docker stats` of running containers |
| 5 min | `df -Pk /snapshot` in tron-node |
| 30 min | `du -sk` of the data paths (tron-node database, Dragonfly `/data`); also after a prune finishes and on `POST /api/nodes/tron/measure` |
| 6 h | java-tron releases from GitHub (cached in the DB; retried after 10 min on errors) |
| always | deposit recorder: `XREADGROUP COUNT 500 BLOCK 5000` on `hub:deposits` → `INSERT OR IGNORE` → `XACK`; own pending entries re-read first after every (re)connect; backoff 1-30 s |
| start | ACL reconcile (retried with backoff until Dragonfly answers) |

## API notes (beyond docs/PLAN.md)

- Errors are `{error: code, message}`; codes: `unauthorized`, `csrf`, `invalid_credentials`, `rate_limited`
  (429 + `Retry-After`), `bad_json`, `bad_request`, `bad_key`, `reserved_key`, `bad_value`, `bad_field`,
  `missing_field`, `unknown_mode`, `unknown_component`, `no_project`, `no_container`, `not_running`,
  `disabled`, `prune_busy`, `prune_in_progress`, `busy`, `bad_route`, `upstream_not_allowed`, `exists`, `in_use`,
  `read_only`, `not_found`, `docker_error`, `internal`.
- Every non-GET `/api` call (login included) needs `X-Requested-With: hub`.
- `ComponentDetail` adds `statusError`, `statusAt`; `env[]` rows add `description`; `modes[]` add
  `default?`, `env` (the templates) and fields add `required`, `placeholder?`; `container` adds `id`, `name`.
- `PUT …/mode` fields: absent or the masked form (`••••last4`) = keep the saved value, `''` = clear.
  `?apply=restart` restarts a running, enabled component after saving; the answer is `{ok, restarted}`.
- `PUT …/env`: `{set: {KEY: "value" | "" | null}}` — `""` = unset the variable in the component,
  `null` = drop the override. `HUB_*` wrapper keys are refused; values must be one line.
- `POST …/reveal`: `{key}` (an env key, effective value) or `{field}` (a field of the active mode).
- `POST …/start|restart` on a wrapped component that is switched off answers 409 `disabled`.
- On/off: without a panel decision the compose `HUB_DISABLED` applies (registry default when the
  container cannot be inspected: the observer off, the rest on). Only `PUT …/enabled` makes the
  overlay carry `HUB_DISABLED`; saving a mode or overrides does not.
- `GET /api/routes` → `{routes, system, upstreams, lastApply: {ok, at, error, dirty} | null, warnings}`
  (`system`: the generated routes as read-only `Route` rows with ids `sys:…`, `updated_at` `''`; what
  they strip is in `note`); route
  create/update/delete apply to the edge at once and return `apply: {ok, at, error}` (create/update also
  `warnings`: host-less routes that take requests away from a host route) next to the result;
  `POST /api/routes/apply` → `{ok, at, error}` (502 when Caddy refused or is unreachable).
- `GET /api/tokens` → `{tokens: [{id, name, source, createdAt, last4, usedBy}]}`; `POST` `{name, value?}`
  → `{token, value}` (value shown once; generated when omitted); env tokens and tokens in use cannot be deleted.
- `GET /api/users` → `{users: [{login, createdAt, lastLoginAt, disabled, sessions}]}`;
  `POST /api/users/:login/revoke` → `{ok, revoked}`.
- `GET /api/audit` → `{entries: [{id, at, user, ip, action, target, detail}]}` (newest first; no secret values).
- `GET /api/nodes/tron` → `TronNode` in `src/shared/types.ts`.
- Projects: shapes in `src/shared/types.ts`. Error codes: `bad_slug`, `bad_name`, `exists` (409),
  `unknown_chain`, `database_url_required`, `bad_database_url`, `bad_tenant_id`, `tenant_id_fixed`,
  `tenant_id_taken` (409), `no_free_tenant_id` (409), `bad_sql`, `bad_stream`, `managed_key`,
  `dragonfly_error` (502; a failed create stores nothing). `databaseUrl` sent back in its masked form
  keeps the saved URL.
- `POST /api/apply` → `{restarted, failed: [{component, error}]}`; a container that is not running is
  reported in `failed` (it picks the change up when it starts) and stays pending.
- `ChainTest.watched` = rows of the indexer's `sql`, `wallets` = rows of `walletsSql` (both counted in
  the project's Postgres). `service` = rows of `serviceSql` (null when off or failed) and `serviceError`
  = its error, or a warning about rows without an address or with another type; it never sets `ok` or
  `error`. The count references `type` and `address`, so a query without either column fails here. `ProjectStats.recorder.lastAt` = the last successful read of `hub:deposits`.
- Health (`src/server/health.ts`; shapes `Health`, `Delivery`, `SearchResult`, `DepositTrace` in
  `src/shared/types.ts`):
  - `GET /api/health` → `Health` (cached 10 s). Verdict `at_risk` with any risk problem, `degraded` with
    any delay, else `ok`. Problems: indexer on but not running (risk), project reader stalled (risk:
    oldest pending idle > 5 min, or unread entries while every consumer is idle > 5 min), deposits not
    CREDITED > 10 min after detection (risk), indexer > 120 s behind or reporting unhealthy (delay), a
    busy chain (≥ 24/day) quiet for 2 h (delay), a project chain with deposits and no consumer group
    (delay), disk/memory capacity (warn → delay, risk → risk), a project chain whose indexer is off (info).
    `behindSec` comes from the indexer's `/status` (`lag` blocks × block time; null for solana/ton).
  - `GET /api/projects/:slug/delivery` → `Delivery` (cached 30 s per project). Readers from XINFO
    GROUPS/CONSUMERS + XPENDING on `<chain>:deposits:<slug>`; credits from the project's
    `deposit_event` (network, txid, log_index, address, status, created_at), read-only, txids in batches
    of 500, matched on txid + address (any case), the same log index preferred. `creditCheck`: `off` (no
    database URL), `no_table`, `error` (`creditError`), `ok`. `watched` = `/watch/count` `deposits`,
    `inDb` = rows of the chain's `sql`.
  - `GET /api/search?q=` → `SearchResult`: deposits by txid and wallets by receiving address (exact, any
    case; prefix from 8 characters; at least 6), projects by slug or name. Hrefs: `/deposits/:chain/:txid`,
    `/projects/:slug?chain=&q=<address>`, `/projects/:slug`.
  - `GET /api/deposits/:chain/:txid[?logIndex=&to=]` → `DepositTrace` (404 `not_found` when the
    recorder never saw it). Stages block → detected → published → read (the group's last delivered id
    vs the entry's time, or a `deposit_event` row) → credited.
  - Telegram (`src/server/alerts.ts`): with `HUB_TELEGRAM_BOT_TOKEN` and `HUB_TELEGRAM_CHAT_ID` set, the
    risk/delay problems are checked every 60 s; one message when a problem appears and when it clears
    (dedup by problem id, kept across restarts), with links to `https://HUB_PUBLIC_HOST/<mask>/`.
