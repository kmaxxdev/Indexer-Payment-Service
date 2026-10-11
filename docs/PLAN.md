# indexer-hub: plan, contracts, log

One repo, one Docker Compose stack (one Coolify resource on `prod-host`) with every chain indexer
we run, the TRON node, the pump.fun trades observer, an edge router and a control panel.
Read this file first when resuming.

## Standing rules
- The owner reads Russian; code, comments and docs are English. Panel UI strings: English + Russian.
- Commits: title, blank, 1–2 sentences, blank, bullets; no prefixes, no co-author/model trailers;
  `git -c user.name="Krasnikov Maksim" -c user.email=krasnikov10.10@mail.ru`.
- Never start anything here with production env: the indexers would emit into prod streams. Local
  tests use stubs or throwaway containers only.
- Never generate production secrets; `.env.example` holds placeholders.
- Agents own disjoint directories and never commit; the orchestrator commits.

## Layout
| path | what | origin |
|---|---|---|
| `indexers/{tron,ton,sol,evm}` | Rust deposit indexers (axum, Dragonfly streams, tenants) | app-zenith `services/*-indexer` @ 4c8292f |
| `nodes/tron` | java-tron Lite FullNode image + self-pruning entrypoint | app-zenith `services/tron-indexer/node` @ 4c8292f |
| `observers/pumpfun` | Go pump.fun / PumpSwap trades observer (`cmd/observer-dex`) | falcon-monorepo-v2 `services/observer` @ cd12078 |
| `edge` | Caddy: every public domain/path, configured by the panel over a unix socket | new |
| `stores/dragonfly` | the one Dragonfly: stock image + start.sh that keeps the saved ACL `default` user in step with `HUB_DRAGONFLY_PASSWORD` | new (v2) |
| `hub/with-config.sh` | wrapper every component starts through: pulls its env overlay from the panel | new |
| `panel` | control panel: Node 24 + Hono + `node:sqlite` server, SolidJS SPA, `hub` CLI | new |
| `compose.yaml`, `.env.example` | the stack | new |

## How the pieces talk

```
            Coolify/Traefik ──► panel:8080 (UI + /api, login)          hub.<domain>
            Coolify/Traefik ──► edge:8080 (routes from the panel)      node.<domain>, hooks.<domain>, …
panel ──docker.sock──► start/stop/restart/exec/logs/stats of containers of ITS OWN compose project
panel ──unix socket /run/edge/admin.sock──► Caddy admin API (POST /load)
component start: with-config.sh ──GET http://panel:8081/internal/env/<id>──► env overlay ──► exec binary
```

### Config precedence
compose env (from `.env` / Coolify env = the defaults) < the active **mode** of the component <
**manual overrides** saved in the panel. The panel never edits compose env; it stores overlays in
its SQLite DB (secrets AES-256-GCM encrypted with `HUB_MASTER_KEY`). A change applies on the
component's next start (the panel restarts it after saving when asked).

### Wrapper protocol (`hub/with-config.sh`)
- Env in every component: `HUB_COMPONENT=<id>`, `HUB_PANEL_URL` (default `http://panel:8081`),
  `HUB_INTERNAL_TOKEN`.
- `GET $HUB_PANEL_URL/internal/env/$HUB_COMPONENT`, header `X-Hub-Token: $HUB_INTERNAL_TOKEN`.
  200 → `text/plain`, one line per variable: `export KEY='value'` (KEY matches
  `^[A-Z_][A-Z0-9_]*$`; every `'` in a value is written as `'\''`; no other lines except `#`
  comments). An empty value means "unset this variable" → the line is `unset KEY`.
  The special variable `HUB_DISABLED='1'` means the component is switched off.
  404 → unknown component (wrapper continues on compose env). 401 → wrong token (same).
- Panel unreachable: retry every 5 s for 30 s, then start on compose env and say so in the log.
- Disabled: log once, re-fetch every 30 s, exec the binary when enabled again.
- Overlay lines are sourced by `sh` (busybox in the indexer images, bash in the node image).
- Default on/off comes from compose: each wrapped component has `HUB_DISABLED` in its env
  (`<NAME>_DISABLED`, the observer defaults to 1). For a component without a state row the panel
  shows enabled = !(container env HUB_DISABLED == "1") and emits nothing; once someone has switched
  it on or off in the panel it always emits `export HUB_DISABLED='1'` or `unset HUB_DISABLED`.
- `/internal/env/:id` answers only the container of that component (source IP check, 403
  otherwise) with the right token; the wrapper treats 401/403/404 like no answer. Dragonflies and the edge are not
  wrapped: stopping them in the panel lasts until the next deploy.
- The panel runs as root (docker socket; Caddy creates its admin socket as root).

### Components registry (panel `src/server/components.ts`)
Container lookup: label `com.docker.compose.project` == the panel's own project (read from the
panel's own container labels; the container id is the hostname) and
`com.docker.compose.service` == `service`. The panel only ever acts on these containers.

| id | label | kind | service | internal URL | status | data paths (du via exec) |
|---|---|---|---|---|---|---|
| `tron-node` | TRON node (java-tron Lite) | node | `tron-node` | `http://tron-node:8090` | POST `/wallet/getnodeinfo` | `/snapshot/output-directory/database` |
| `tron-indexer` | TRON indexer | indexer | `tron-indexer` | `http://tron-indexer:21040` | GET `/status` | — |
| `ton-indexer` | TON indexer | indexer | `ton-indexer` | `http://ton-indexer:21042` | GET `/status` | — |
| `sol-indexer` | Solana indexer | indexer | `sol-indexer` | `http://sol-indexer:21041` | GET `/status` | — |
| `ethereum-indexer` | Ethereum indexer | indexer | `ethereum-indexer` | `http://ethereum-indexer:21043` | GET `/status` | — |
| `bsc-indexer` | BNB Chain indexer | indexer | `bsc-indexer` | `http://bsc-indexer:21044` | GET `/status` | — |
| `pumpfun-observer` | pump.fun trades observer | observer | `pumpfun-observer` | `http://pumpfun-observer:9090` | GET `/health` | — |
| `tron-dragonfly` … `bsc-dragonfly` | Dragonfly (per indexer) | store | same | — | — | `/data` |
| `edge` | Edge router | edge | `edge` | — | — | — |

Indexer `/status` needs `X-Indexer-Token: <INDEXER_ADMIN_TOKEN>`; the panel reads that token from
the effective env (overlay, else the container's env from `docker inspect`).

Modes (fields are stored encrypted when `secret`; templates fill env keys, `{public}` lists are
constants in the registry):

| component | mode | fields | env |
|---|---|---|---|
| tron-indexer | `own` (default) | — | `TRON_HTTP_ENDPOINTS=http://tron-node:8090`, `TRON_API_KEY=`, `TRON_NODE_TOKEN=` |
| | `trongrid` | `api_key`* | `TRON_HTTP_ENDPOINTS=https://api.trongrid.io`, `TRON_API_KEY={api_key}` |
| | `custom` | `endpoints`, `api_key`*, `node_token`* | `TRON_HTTP_ENDPOINTS={endpoints}`, `TRON_API_KEY`, `TRON_NODE_TOKEN` |
| ethereum-indexer / bsc-indexer | `quicknode` | `url`* | `EVM_RPC_URLS={url},{public}` |
| | `own` | `url` | `EVM_RPC_URLS={url}` |
| | `public` | — | `EVM_RPC_URLS={public}` |
| sol-indexer | `helius` | `api_key`*, `rpc_url` | `HELIUS_API_KEY`, `HELIUS_RPC_URL` |
| ton-indexer | `tonapi` | `api_key`*, `base` | `TONAPI_KEY`, `TONAPI_BASE` |
| pumpfun-observer | `helius` | `api_key`* | `HELIUS_API_KEY={api_key}`, `HELIUS_WS_URL=wss://mainnet.helius-rpc.com/?api-key=` |
| | `custom` | `ws_url`*, `api_key`* | `HELIUS_WS_URL`, `HELIUS_API_KEY` |

(* = secret.) No mode chosen = compose env only.

### TRON node maintenance contract (`nodes/tron/node-entrypoint.sh`)
- Request a prune: `touch /snapshot/.prune-requested` (panel: docker exec in `tron-node`).
- State files in `/snapshot`: `.prune-requested`, `.prune-running`, `.prune-pending`
  (`head=`, `old=`, `attempts=`), `.prune-rollback`.
- History: `/snapshot/.prune-history.jsonl`, one JSON object per line:
  `{"at":"2026-10-07T03:00:00Z","event":"requested|skipped|split_failed|swapped|proved|restored","db_gb":381,"free_gb":1100,"detail":"…"}`.
- The panel shows: database size (du, cached, re-measured on demand and after a prune), free/total
  of `/snapshot` (df), state from the flag files, history, PRUNE_* settings (overlay keys), running
  java-tron version (`getnodeinfo.configNodeInfo.codeVersion`), latest release from GitHub
  (`tronprotocol/java-tron`, cached 6 h, flag "Mandatory" from the release body), head block and
  lag against TronGrid's `getnowblock`.

### Edge (Caddy) contract
- `edge` runs `caddy run --resume --config /etc/caddy/base.json`; admin API only on
  `unix//run/edge/admin.sock` (volume shared with the panel). `--resume` keeps the last pushed
  config across restarts; the panel re-pushes on its start and when routes change.
- Panel route model: `host`, `path_prefix` (`/` = all), `strip_prefix` (bool), `upstream`
  (`component:port` from a list, or a custom `http://host:port`), `auth` = none | token
  (`auth_header`, default `X-Hub-Token`; allowed token ids), `allow_ips` (CIDR list, empty = any),
  `enabled`, `note`. Order: longest path prefix first. Unknown host/path → 404. `GET /healthz` → 200.
- Caddy trusts `X-Forwarded-For` from private ranges (Traefik in front).
- Default routes seeded on first boot when the table is empty and the env is set:
  `HUB_NODE_HOST` → `/wallet/` → tron-node:8090 and `/walletsolidity/` → tron-node:8091 with header
  `X-Node-Token` and the env token `NODE_TOKEN`; `HUB_HOOKS_HOST` → `/sol/` → sol-indexer:21041,
  `/ton/` → ton-indexer:21042 (no auth: the indexers check their own webhook secrets).
- Tokens: name, value (encrypted, shown once on create; or pasted), source `panel` | `env`
  (env tokens come from `NODE_TOKEN` / `HUB_TOKEN_<NAME>` env and are read-only in the UI).

### Panel HTTP API (`/api`, JSON)
Auth: cookie `hub_session` (random 32 bytes, stored hashed, HttpOnly, Secure unless
`HUB_INSECURE_COOKIE=1`, SameSite=Strict, 24 h). Mutations also require the header
`X-Requested-With: hub`. Login rate limit: 10 failures / 15 min per IP and per login.

| method + path | body / query | answer |
|---|---|---|
| POST `/api/login` | `{login,password}` | `{user:{login}}` / 401 |
| POST `/api/logout` | | 204 |
| GET `/api/me` | | `{login}` / 401 |
| GET `/api/overview` | | `{components:[ComponentSummary], disk:{…}, versions:{…}}` |
| GET `/api/components/:id` | | `ComponentDetail` |
| POST `/api/components/:id/{start,stop,restart}` | | `{ok}` |
| PUT `/api/components/:id/enabled` | `{enabled}` | `{ok}` (also starts/stops) |
| PUT `/api/components/:id/mode` | `{mode:null|id, fields:{…}}` | `{ok}` |
| PUT `/api/components/:id/env` | `{set:{KEY:"v"|null}}` (null = drop override) | `{ok}` |
| POST `/api/components/:id/reveal` | `{key}` | `{value}` (audited) |
| GET `/api/components/:id/logs` | `?tail=300` | `{lines:[…]}` |
| GET `/api/nodes/tron` | | `TronNode` |
| POST `/api/nodes/tron/prune` | | `{ok}` |
| POST `/api/nodes/tron/measure` | | `{ok}` |
| GET/POST `/api/routes`, PUT/DELETE `/api/routes/:id`, POST `/api/routes/apply` | | |
| GET/POST `/api/tokens`, DELETE `/api/tokens/:id` | create returns the value once | |
| GET `/api/users`, POST `/api/users/:login/revoke` | | |
| GET `/api/audit` | `?limit=200` | |

Mutating calls take `?apply=restart` where it makes sense (env, mode) to restart the component
after saving. Shapes:

```ts
type ComponentSummary = {
  id: string; label: string; kind: 'node'|'indexer'|'observer'|'store'|'edge';
  enabled: boolean; mode: string|null;
  container: null | { state: string; health: string|null; startedAt: string; image: string;
                      restartCount: number; version: string|null };
  stats: null | { cpuPct: number; memBytes: number; memLimit: number };
  disk: null | { bytes: number; measuredAt: string };
  health: null | { ok: boolean; summary: string };   // from the status call
}
type ComponentDetail = ComponentSummary & {
  modes: { id: string; label: string; fields: { name: string; label: string; secret: boolean }[] }[];
  modeFields: Record<string, string>;          // secrets masked as "••••last4"
  env: { key: string; default: string|null; override: string|null; effective: string|null;
         secret: boolean; source: 'compose'|'mode'|'override' }[];
  status: unknown;                             // raw /status JSON (secrets never in it)
}
```

Masking rule: a key is secret if it matches `/(KEY|TOKEN|SECRET|PASSWORD|PASS)$/` or is one of
`EVM_RPC_URLS, HELIUS_RPC_URL, HELIUS_WS_URL, DATABASE_URL, DRAGONFLY_URL, *_DATABASE_URL,
*_DRAGONFLY_URL, CLICKHOUSE_URL, RABBIT_URL`; masked as `••••` + last 4 characters.

### CLI (`hub`, inside the panel container: `docker exec -it <panel> hub …`)
`hub user add <login>` (prints a generated 24-char password once), `hub user reset <login>`,
`hub user list`, `hub user disable <login>`, `hub user enable <login>`, `hub user delete <login>`,
`hub sessions revoke <login>`. Passwords: scrypt (N=2^15, r=8, p=1), never stored or logged in
clear. There is no sign-up or password change in the web UI.

## v2 contract: projects as tenants, one Dragonfly, nine chains, one domain
This section wins over the older text above where they differ.

### Chains and components
| chain (= `network` field, `deposit_address.network`) | component / compose service | internal port | published on `HUB_BIND_IP` |
|---|---|---|---|
| `tron` | `tron-indexer` | 21040 | 20040 |
| `solana` | `sol-indexer` | 21041 | 21041 |
| `ton` | `ton-indexer` | 21042 | 21042 |
| `ethereum` | `ethereum-indexer` | 21043 | 21043 |
| `bsc` | `bsc-indexer` | 21044 | 21044 |
| `polygon` | `polygon-indexer` | 21045 | 21045 |
| `base` | `base-indexer` | 21046 | 21046 |
| `arbitrum` | `arbitrum-indexer` | 21047 | 21047 |
| `optimism` | `optimism-indexer` | 21048 | 21048 |

The six EVM services run the same `indexers/evm` image with `EVM_CHAIN=<chain>`.

### One Dragonfly
- Service `dragonfly` (image `stores/dragonfly`), published on `${HUB_BIND_IP}:21640`, volume `dragonfly`.
- `ACL SAVE` also writes `default`, and the saved entry beats `--requirepass` on boot: a changed password
  would lock everyone out. An aclfile with other users but no `default` lets ANY password in (both checked
  on v1.34.2). `start.sh` therefore rewrites the `default` line from `DRAGONFLY_PASSWORD` before every start.
- Flags: `--aclfile=/data/users.acl`, `--maxmemory=${HUB_DRAGONFLY_MAXMEMORY:-4gb}`, snapshots every 5 min.
- Every indexer uses `DRAGONFLY_URL=redis://default:${HUB_DRAGONFLY_PASSWORD}@dragonfly:6379`. Keys are
  already prefixed per chain, so the chains never collide.
- One ACL user per project, named after the project slug, managed by the panel (`panel/src/server/dragonfly.ts`).
  The rule is pinned by an integration test against Dragonfly v1.34.2:
  `ACL SETUSER <slug> on|off resetpass >pw resetkeys ~*:deposits:<slug> resetchannels -@all +@stream
  +xgroup +ping +hello +auth +info +quit`, then `ACL SAVE` (aclfile `/data/users.acl`). What it leaves out:
  - `reset`: Dragonfly rejects it.
  - `XGROUP`: not in `@stream`, so it is granted by name.
  - `@connection`: it includes ACL.
  - `CLIENT`: it would allow KILL and PAUSE, and SETINFO alone cannot be granted. Clients ignore the
    NOPERM on SETINFO. Checked with go-redis v9.20.1, the payments' client: the whole consumer cycle
    works and other streams and commands get NOPERM.
  - `XINFO`: Dragonfly skips the key check on `XINFO STREAM`.
  
  Re-setting a user's rule closes its live connections, so password rotation and disabling cut the
  project's consumers on purpose. The reconcile at start leaves correct users alone.

### Indexer env added in v2 (all four crates)
- `TENANT_<id>_TOKEN_SHA256`: lowercase hex sha256 of the project token (optional).
  - A request whose `X-Indexer-Token` hashes to it may only use `POST /watch`, `POST /watch/bulk`,
    `GET /watch/count` and `DELETE /watch/:address`, and is routed to THAT tenant.
  - A `?name=`/`?tenant=` naming a different tenant gets 403. Any other route gets 403.
  - `INDEXER_ADMIN_TOKEN` keeps its full access, unchanged.
  - Matching is constant-time over every tenant hash (no early exit on the first mismatch).
- `HUB_DEPOSITS_STREAM` (unset or empty = off) and `HUB_DEPOSITS_MAXLEN` (default 1000000).
  - When it is set, every deposit entry written to `<chain>:deposits:<tenant>` is also written, with the
    same fields (which include `tenant` and `network`), to `XADD <HUB_DEPOSITS_STREAM> MAXLEN ~ <n> *`.
  - Both XADDs go in the same atomic pipeline (MULTI/EXEC) as the existing write.
  - A failure fails the emit exactly like the existing write does, so the existing retry covers both.
    Duplicates in the hub stream are fine: the panel dedupes.
- `TENANT_<id>_SERVICE_SQL` (optional; unset or empty = off): rows `(type, address)`, type
  treasury|hotwallet|gaswallet (case-insensitive), loaded into the tenant's service groups at the boot
  cold-load and every reload, right after the deposits SQL.
  - It goes through the same path as `POST /watch` for those groups, merge-only, so the groups survive an
    indexer restart instead of waiting up to 10 min for the project's payments to push them again.
  - Other types and invalid addresses are skipped and counted in one log line.
  - A failure only logs a warning: the deposit load, the tenant's loaded state and gap recovery are unaffected.
- Tenants keep coming from `TENANT_IDS` and `TENANT_<id>_NAME|DATABASE_URL|SQL|STREAM`, and the indexer
  still cold-loads addresses from the project's Postgres. In v2 the panel generates these keys (overlay) from
  its projects table; compose no longer sets them.

### Panel: projects
- **SQLite migration 3:**
  - `projects(id INTEGER PK, slug UNIQUE, name, enabled, token_hash, token_last4, created_at, created_by)`;
  - `project_chains(project_id, chain, enabled, tenant_id, database_url_enc, sql, wallets_sql, stream,
    updated_at, UNIQUE(project_id, chain), UNIQUE(chain, tenant_id))`;
  - migration 4 adds `project_chains.service_sql` (NULL = default, `''` = off);
  - `deposits(...)` (see the types), `UNIQUE(chain, tenant, txid, log_index, to_addr)`.
- **Slug:** `^[a-z][a-z0-9]{1,31}$`. It is the tenant name (`TENANT_<id>_NAME`), the default stream suffix
  and the Dragonfly ACL user. The projects moving in are `polaris` and `zenith` (meridian is switched off).
- **`tenant_id`:**
  - Unique per chain and never changed once set: SOL `seen` keys depend on `id == 0`.
  - A new chain gets the lowest free id for that chain. The import CLI sets ids explicitly.
  - An id freed by a deleted project can be reused. The SOL `seen` markers of an old tenant 0 expire
    after 7 days, so wait that long before giving id 0 on solana to a new project.
  - Ids at the move: polaris=0 on every chain, zenith=1 (tron, solana, ton, ethereum, bsc). The old indexers
    had tron meridian=0, polaris=1, zenith=2 and solana/ton zenith=0. Only Solana keys depend on the id
    (`solana:seen:<sig>:<i>` for id 0, `solana:seen:<name>:<sig>:<i>` otherwise), so the import renames
    zenith's markers (`hub dragonfly import --rename 'solana:seen:=solana:seen:zenith:'`).
- **Defaults per chain:**
  - `sql`: `SELECT address FROM deposit_address WHERE network='<chain>' AND status='ACTIVE'`.
  - `wallets_sql`: `SELECT address, "createdAt" AS created_at, label, status FROM deposit_address WHERE
    network='<chain>'`. The panel wraps it as a subquery for search, the since filter, ordering and paging.
  - `stream`: `<chain>:deposits:<slug>`.
  - `service_sql`: `SELECT "type", address FROM service_wallet WHERE network='<chain>'` (the schema all three
    projects share).
- **Credentials:**
  - Project token: `randomToken(32)`, shown once, stored as sha256.
  - Dragonfly ACL password: shown once, never stored, set through ACL SETUSER. Rotating either one shows
    the new value once.
- **Overlay:** for an indexer component, the panel emits
  - `TENANT_IDS` plus `TENANT_<id>_NAME|DATABASE_URL|SQL|SERVICE_SQL|STREAM|TOKEN_SHA256` for every enabled chain row
    of every enabled project of that chain;
  - `unset` for every `TENANT_<n>_*` key (n in 0..63) that is not emitted.
  
  The order of precedence is compose < mode < tenants < manual overrides. Changes take effect on the
  indexer's restart: project edits mark the affected components "pending apply", and "Apply" restarts them.
- **Deposit recorder:** a consumer in the panel process, on the shared Dragonfly as `default`.
  - Group `hub-recorder` on `hub:deposits`, created at `$` with MKSTREAM.
  - Reads with XREADGROUP COUNT 500 BLOCK 5000, inserts into SQLite with `INSERT OR IGNORE`, then XACKs.
  - Reconnects with backoff.
- **Project Postgres reads:**
  - Done by the panel for the wallets and stats views and for "test connection".
  - A pool per project chain, max 2 connections, `statement_timeout` 5 s, read-only transaction.
  - The URL never leaves the server unmasked.

### Panel API additions (shapes in `panel/src/shared/types.ts`)
| method + path | body / query | answer |
|---|---|---|
| GET `/api/projects` | | `ProjectSummary[]` |
| POST `/api/projects` | `{slug,name}` | `ProjectCreated` |
| GET `/api/projects/:slug` | | `ProjectDetail` |
| PUT `/api/projects/:slug` | `{name?,enabled?}` | `ProjectDetail` |
| DELETE `/api/projects/:slug` | | `{ok}` (drops ACL user and chain rows; recorded deposits stay) |
| PUT `/api/projects/:slug/chains/:chain` | `ProjectChainInput` | `ProjectDetail` |
| POST `/api/projects/:slug/chains/:chain/test` | | `ChainTest` |
| POST `/api/projects/:slug/rotate` | `{what:'token'|'dragonfly'}` | `{value}` (once) |
| GET `/api/projects/:slug/connect` | | `ConnectInfo` |
| GET `/api/projects/:slug/wallets` | `?chain&q&since(ISO)&limit(≤200)&offset` | `WalletPage` |
| GET `/api/projects/:slug/deposits` | `?chain&since(ISO)&before(id)&limit(≤200)` | `DepositPage` |
| GET `/api/projects/:slug/stats` | | `ProjectStats` |
| GET `/api/apply` | | `{pending:string[]}` (component ids) |
| POST `/api/apply` | `{components?:string[]}` | `{restarted:string[]}` |

### Edge v2
The panel builds two Caddy servers:
- `public` on `:8080`, which is the only Coolify domain, `https://hub.example.net:8080`.
- `private` on `:8081`, published on `${HUB_BIND_IP}:21000`.

System routes are generated, never stored, and listed read-only in GET /api/routes as `system`. Their ids
are `sys:v1-<chain>`, `sys:hooks-*`, `sys:node-tron-*` and `sys:panel`. Order on each server:
1. `/healthz` (public: loopback only, for the edge's own healthcheck);
2. user routes bound to a host;
3. system routes;
4. the rest of `/v1/*`, `/hooks/*`, `/node/*`: 404 (public with a mask: the decoy);
5. public with a mask: `/<mask>` → 308 to `/<mask>/`, then `/<mask>/*` → the panel (prefix stripped; matched
   case-sensitively, before the any-host user routes so none can hide it);
6. user routes for any host;
7. public without a mask: the panel as the catch-all;
8. 404 (public with a mask: the decoy; the public server also drops the `Server` header then).

| path | upstream | notes |
|---|---|---|
| `/v1/<chain>/watch*` | `<component>:<port>`, strip `/v1/<chain>` | the indexer checks the token (project or admin) |
| `/hooks/solana/*` | `sol-indexer:21041`, `/hooks/solana/` → `/sol/` | Helius → `/sol/helius[/n]` |
| `/hooks/ton/*` | `ton-indexer:21042`, `/hooks/ton/` → `/ton/` | tonapi → `/ton/tonapi/<secret>` |
| `/node/tron/walletsolidity/*` | `tron-node:8091`, strip `/node/tron` | header `X-Node-Token`, tokens: `NODE_TOKEN` env + panel tokens named `node-*` |
| `/node/tron/wallet/*` | `tron-node:8090`, strip `/node/tron` | same |
| `/<HUB_PANEL_MASK>/*` (public server only) | `panel:8080`, strip `/<mask>` | the panel UI and `/api`; the panel rewrites `<base href>` in index.html at runtime, the session cookie is `__Secure-hub_session` with `Path=/<mask>/` |

**Admin mask.** `HUB_PANEL_MASK` (one segment, `^[A-Za-z0-9_-]{8,64}$`, not `v1`/`hooks`/`node`/`healthz`)
puts the panel under a secret path, as the app-zenith and Falcon admins do. With it set, anything on the
public server that is no route answers the way an empty Traefik would: 503 `no available server`, or
404 `404 page not found` with `HUB_MASK_DECOY=404`. A bare `https://hub.example.net/` reveals nothing.
Empty mask: the panel at `/` and plain 404s (development, tests).

Env:
`HUB_PUBLIC_HOST` (`hub.example.net`) and `HUB_PRIVATE_ADDR` (default `10.0.5.1`), used for the
connect snippets; `HUB_PANEL_MASK`, `HUB_MASK_DECOY`.

### CLI additions
- `hub project add <slug> [--name N]` prints the token and the Dragonfly password once.
- `hub project import <slug> --chain tron:2 --chain solana:0 … [--db-url-env VAR]` creates the rows with
  fixed tenant ids. The DB URL is taken from the named env var so it never appears in shell history.
- `hub dragonfly import --from <redis-url> [--match 'tron:*' …] [--rename <from>=<to> …] [--dry-run]` copies
  keys with SCAN + DUMP + RESTORE (REPLACE off by default; existing keys are skipped and reported). A key
  starting with `<from>` is restored under `<to>` + the rest of its name.

## Plan
1. ✅ Skeleton: copy code, PLAN (this file)
2. ✅ Wrapper (tested under bash and busybox), Dockerfiles from the repo root, node history file, edge image
3. ✅ Panel server + CLI (agent), security review + fixes
4. ✅ Panel web UI (agent)
5. ✅ compose.yaml + .env.example + README (Coolify, migration from the current resources)
6. ✅ Build every image, test the panel against stub containers, review, commit
7. ✅ v2 (one Dragonfly, projects as tenants with their own tokens and ACL users, nine chains, deposit
   history, edge with system routes on one domain + the private listener), see "v2 contract"
8. ⏳ Migration on prod-host (README "Moving from the separate resources")

## Log
- 2026-10-07: repo created; code copied (app-zenith 4c8292f, falcon cd12078).
- Images build from the repo root (7 components + panel); busybox applets are shipped as symlinks
  (`busybox --install` silently did nothing in distroless).
- Integration run in a throwaway project (panel, edge, real tron-indexer and observer images): CLI
  user, login/401/CSRF 403, mode switch with restart, observer off by default → switched on and off
  from the panel, edge seeded routes (401 without the node token, 404 unknown host), internal port
  refuses without the token.
- Security review (14 findings): wrapper keeps no env from overlays read while waiting; PRUNE_*
  numbers validated in the entrypoint (a bad value no longer disables the free-space guard); prune
  marked running before the request file goes; panel fixes (limiter, per-component internal auth,
  dangerous keys, master-key check, proxies, routes, upstream deny list, cookie) by the server agent.
- 2026-10-09: v2.
  - Indexers: project tokens (`TENANT_<id>_TOKEN_SHA256`) and the `hub:deposits` copy in all four crates.
    EVM presets for polygon, base, arbitrum and optimism, USDT by default and USDC opt-in through
    `EVM_TOKENS`, balances mode for native coins, OP-stack `l1Fee` in the balances accounting.
  - Panel: projects, ACL users, the recorder, project Postgres reads, the tenants overlay layer (TENANT_*
    overrides are refused), edge v2, CLI `project`/`dragonfly import`, and the UI pages.
  - Wrapper: `HUB_REQUIRE_PANEL=1` on the indexers, which never start without their tenants.
  - Compose: one Dragonfly, six EVM services, limits and stop grace periods everywhere, node heap 32g.
  - Open items:
    - the deposits table is never pruned;
    - `+info` lets project users read server INFO;
    - (resolved) a changed `HUB_DRAGONFLY_PASSWORD` vs the saved aclfile is handled by `stores/dragonfly/start.sh`.
  - Edge: anything else under /v1/, /hooks/ or /node/ is a 404 (never the panel).
  - End-to-end run in a throwaway compose project (panel, edge, dragonfly, ethereum-indexer on publicnode, a
    Postgres stub), with no production env:
    - project created via the API; the overlay gave the indexer its tenant and it cold-loaded 3 addresses;
    - 144 real USDT/ETH deposits went to the tenant stream, `hub:deposits`, the recorder and the UI;
    - the project token worked on public, private and direct, a foreign tenant or `/status` got 403;
    - node routes without the token got 401, and the ACL user was limited to its stream (go-redis v9.20.1
      consumer cycle verified);
    - the UI was checked in a browser against the real server.
- 2026-10-11: app-zenith fixes and service wallets.
  - The indexers were copied from app-zenith 4c8292f, which lacked d733bba (merged later through cc9fd67).
    Ported: the canonical Solana USDC mint `EPjF…TDt1v` (the old one never matched a deposit), TRON
    block + receipts from one endpoint and cross-checked, the TRON backfill worker on half of
    `TRON_MAX_QPS`, `/health` 503 on growing lag, the TON no-forward USDT pre-check (`ton:jw:*`,
    `ton:bf:seen:*`). The TRON legacy single-tenant fallback (`DATABASE_URL`/`WATCHED_QUERY`) is gone;
    `TENANT_IDS` unset or empty means zero tenants.
  - `TENANT_<id>_SERVICE_SQL` in all four crates and the panel (migration 4, default on): treasury,
    hot and gas wallets survive indexer restarts, which "Apply" now causes for every tenant of a chain.
  - The projects (meridian, polaris, app-zenith) were read for the move: only payments consumes the
    streams; `DRAGONFLY_URL` must stay on each project's own Dragonfly; README runbook corrected (the TRON
    cursor must be imported or `TRON_START_BLOCK` set, the old README claim of a 1500-block re-read was wrong).
- 2026-10-11 UX v3: a panel that answers "is everything delivered?" and makes onboarding a few clicks.
  - Server: `GET /api/health` (verdict, problems, pipeline, project readers, capacity),
    `/api/projects/:slug/delivery` (stream readers via XINFO/XPENDING, credit check against the project's
    `deposit_event`), `/api/search?q=` (txid, receiving address, project), `/api/deposits/:chain/:txid`
    (five-stage trace); migration 5 (deposit indexes); optional Telegram alerts
    (`HUB_TELEGRAM_BOT_TOKEN`/`HUB_TELEGRAM_CHAT_ID`). CSP allows Google Fonts.
  - Nodes: `eth-node` (Erigon 3 + Caplin) and `bsc-node` (bnb-chain geth fast node) in compose, off by
    default; EVM provider modes `public` (default), `quicknode`, `own` (custom URLs), and `hub-node` for
    ethereum/bsc.
  - UI: dark theme, top bar with search and the globe language menu (English/Русский), Home, Chains /
    Chain, Nodes, System, Search + deposit trace, a five-step New project wizard ending in the .env for
    payments, a Delivery tab on the project page. The mock server answers all new endpoints.
  - Stubbed / rough: `behindSec` is block lag × approximate block time (null for solana/ton); search
    does not look into the projects' Postgres wallets; node disk/sync figures in the UI are estimates;
    leaving the wizard after step 1 leaves a draft project; server-provided component and mode labels
    are English only; nothing was checked in a browser against the real server yet.
